"""Flask maintenance page for detaching the sealed patrol-log month.

Runs behind **two Gunicorn workers**.  Process memory only keeps the socket
handle of the long-read connection / the detach worker thread that this
particular process happens to host; all unique-in-flight state (the reader
backend, the detach backend, the lease rows and their mutual-exclusion locks)
lives in PostgreSQL, so any worker can observe the real sessions and start or
end either operation.  See ``db.py`` for the coordination design.
"""
from __future__ import annotations

import datetime as dt
import os
import secrets
import socket
import threading
import time

from flask import (
    Flask, abort, flash, jsonify, redirect, render_template, request, url_for,
)
from psycopg import sql

import db

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "patrol-maintenance-dev")

# ---------------------------------------------------------------------------
# Per-process handles.  These only keep sockets/threads alive inside the worker
# that opened them; they are never the source of truth for cross-process state.
# ---------------------------------------------------------------------------
LOCAL_READER = {"conn": None, "pid": None, "token": None, "started": None}
# token -> {"conn", "pid", "token", "started", "thread"} for detach jobs hosted here
LOCAL_DETACH: dict[str, dict] = {}

_init_lock = threading.Lock()
_initialized = False


class ActionError(Exception):
    """A user-facing maintenance conflict / rule violation."""

    def __init__(self, message: str, status: int = 409):
        super().__init__(message)
        self.message = message
        self.status = status


def ensure_initialized() -> None:
    global _initialized
    if _initialized:
        return
    with _init_lock:
        if not _initialized:
            db.initialize()
            _initialized = True


@app.before_request
def _before_request():
    ensure_initialized()


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def _month_bounds(month: dt.date) -> tuple[dt.date, dt.date]:
    nxt = (month.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    return month, nxt


def _iso(value) -> str | None:
    return value.isoformat() if isinstance(value, (dt.datetime, dt.date)) else value


def _epoch(value) -> float | None:
    if isinstance(value, dt.datetime):
        return value.timestamp()
    return None


def _worker_info() -> dict:
    return {"worker_pid": os.getpid(), "worker_host": socket.gethostname()}


def _drop_local_reader(close: bool = True) -> None:
    conn = LOCAL_READER.get("conn")
    if close and conn is not None:
        try:
            conn.close()
        except Exception:  # noqa: BLE001 - best-effort cleanup
            pass
    LOCAL_READER.update({"conn": None, "pid": None, "token": None, "started": None})


def _reconcile_local_reader(live_reader_pids: list[int]) -> None:
    """Drop this worker's reader socket if its backend is gone.

    The authoritative reader set is ``pg_stat_activity``; this only reclaims
    the process-local psycopg handle so a later start replaces it cleanly.
    """
    conn = LOCAL_READER.get("conn")
    if conn is None:
        return
    dead = False
    try:
        dead = bool(getattr(conn, "closed", False) or getattr(conn, "broken", False))
    except Exception:  # noqa: BLE001
        dead = True
    if not dead and LOCAL_READER.get("pid") is not None and LOCAL_READER["pid"] not in live_reader_pids:
        dead = True
    if dead:
        _drop_local_reader()


def _lookup_month(conn, month_str: str) -> tuple | None:
    return conn.execute(
        """
        SELECT month, partition_name, role, sealed, expected_rows
        FROM archive_months WHERE to_char(month, 'YYYY-MM') = %s
        """,
        (month_str,),
    ).fetchone()


def _fetch_month_rows(conn, month_str: str, partition_name: str, state: str) -> list[dict]:
    month = (
        dt.date.fromisoformat(month_str + "-01")
        if len(month_str) == 7
        else dt.date.fromisoformat(month_str)
    )
    start, end = _month_bounds(month)
    if state in ("pending", "detached"):
        # While a concurrent detach is pending, the parent no longer returns the
        # old partition's rows; the rows remain readable directly from the
        # partition, which is the "left in place for reference" requirement.
        cur = conn.execute(
            sql.SQL(
                "SELECT id, log_month, duty, shift, note, created_at "
                "FROM {} ORDER BY log_month, id"
            ).format(sql.Identifier(partition_name))
        )
    else:
        cur = conn.execute(
            """
            SELECT id, log_month, duty, shift, note, created_at
            FROM patrol_log
            WHERE log_month >= %s AND log_month < %s
            ORDER BY log_month, id
            """,
            (start, end),
        )
    rows = cur.fetchall()
    return [
        {
            "id": r[0],
            "log_month": r[1].isoformat(),
            "duty": r[2],
            "shift": r[3],
            "note": r[4],
            "created_at": r[5].isoformat(),
        }
        for r in rows
    ]


def _months_view(conn) -> dict:
    months = db.get_months(conn)
    out = {}
    for role, info in months.items():
        status = db.partition_status(conn, info["partition_name"])
        count = None
        if status["exists"]:
            count = conn.execute(
                sql.SQL("SELECT count(*) FROM {}").format(
                    sql.Identifier(info["partition_name"])
                )
            ).fetchone()[0]
        out[role] = {**info, **status, "row_count": count}
    return out


def _status_payload(conn) -> dict:
    # Heal any lease rows left stale by a killed worker before rendering.
    db.reconcile_state(conn)

    months = _months_view(conn)
    old = months.get("old")

    reader_sessions = db.activity_sessions(conn, db.READER_APP_NAME)
    reader_state = db.get_state(conn, "reader")
    reader_pids = [s["pid"] for s in reader_sessions]
    _reconcile_local_reader(reader_pids)
    reader_pid = reader_pids[0] if reader_pids else (
        reader_state["backend_pid"]
        if reader_state and reader_state["phase"] == "active"
        else None
    )
    reader_started = reader_state["started_at"] if reader_state else None
    reader_held = (
        round(time.time() - reader_started.timestamp(), 1)
        if reader_state and reader_state["phase"] == "active" and reader_started is not None
        else 0
    )
    reader = {
        "active": bool(reader_sessions),
        "pid": reader_pid,
        "pids": reader_pids,
        "started": _iso(reader_started),
        "held_seconds": reader_held,
        "owner_worker": reader_state["owner_worker"] if reader_state else None,
        "owner_host": reader_state["owner_host"] if reader_state else None,
        "phase": reader_state["phase"] if reader_state else "idle",
        "message": reader_state["message"] if reader_state else None,
        "sessions": reader_sessions,
    }

    detach_sessions = db.activity_sessions(conn, db.DETACH_APP_NAME)
    detach_state = db.get_state(conn, "detach")
    detach_running = bool(detach_sessions) or (
        detach_state is not None and detach_state["phase"] == "running"
    )
    phase = detach_state["phase"] if detach_state else "idle"
    detach_result = "ok" if phase == "succeeded" else ("error" if phase in ("failed", "interrupted") else None)
    detach_error = detach_state["message"] if detach_state and phase in ("failed", "interrupted") else None
    detach = {
        # Compatibility keys used by the original page / e2e script:
        "thread_alive": bool(detach_sessions),
        "result": detach_result,
        "error": detach_error,
        # New cross-process view:
        "running": bool(detach_sessions),
        "phase": phase,
        "mode": detach_state["mode"] if detach_state else None,
        "started": _iso(detach_state["started_at"]) if detach_state else None,
        "finished": _iso(detach_state["finished_at"]) if detach_state else None,
        "message": detach_state["message"] if detach_state else None,
        "backend_pid": detach_state["backend_pid"] if detach_state else None,
        "owner_worker": detach_state["owner_worker"] if detach_state else None,
        "owner_host": detach_state["owner_host"] if detach_state else None,
        "token": detach_state["token"] if detach_state else None,
    }

    completed = bool(
        old
        and old["exists"]
        and not old["attached"]
        and old["row_count"] == old["expected_rows"]
    )

    # The three database-truth states the maintenance page must surface.
    if completed:
        detach_state_view = "completed"          # 已完成
    elif detach_sessions or phase == "running":
        detach_state_view = "waiting"            # 摘除等待中（会话在途）
    elif old and old["pending_detach"]:
        detach_state_view = "retryable"          # 可重试（待摘除，等长读结束后 FINALIZE）
    elif phase in ("failed", "interrupted") and old and old["attached"]:
        detach_state_view = "error"              # 中断/失败但分区仍在线，可普通重试
    else:
        detach_state_view = "not_started"

    return {
        "months": months,
        "reader": reader,
        "detach": detach,
        "detach_sessions": detach_sessions,
        "reader_sessions": reader_sessions,
        "detach_state": detach_state_view,
        "completed": completed,
        "worker_pid": os.getpid(),
        "worker_host": socket.gethostname(),
        "configured_workers": int(os.environ.get("GUNICORN_WORKERS", "2") or 2),
        "server_time": dt.datetime.now(dt.timezone.utc).isoformat(),
    }


# ---------------------------------------------------------------------------
# Detach job execution (background thread inside the claiming worker)
# ---------------------------------------------------------------------------

def _finish_detach_token(token: str, phase: str, message: str | None) -> None:
    """Token-guarded lease update so an old job can never clobber a new attempt."""
    try:
        with db.session(autocommit=True) as ctl:
            ctl.execute(
                """
                UPDATE maintenance_state
                   SET phase = %s, message = %s, finished_at = now(), updated_at = now()
                 WHERE kind = 'detach' AND token = %s
                """,
                (phase, message, token),
            )
    except Exception:  # noqa: BLE001 - status is reconciled from the catalog anyway
        pass


def _run_detach_job(conn, token: str, partition_name: str, mode: str) -> None:
    """Runs the ALTER on its dedicated backend connection (daemon thread)."""
    try:
        if mode == "finalize":
            # FINALIZE waits for an AccessExclusiveLock; keep the wait short so
            # the page and old-month reads do not stall indefinitely.
            conn.execute("SET lock_timeout = '3s'")
        verb = "CONCURRENTLY" if mode == "concurrently" else "FINALIZE"
        conn.execute(
            sql.SQL("ALTER TABLE patrol_log DETACH PARTITION {} " + verb).format(
                sql.Identifier(partition_name)
            )
        )
        _finish_detach_token(token, "succeeded", f"{verb} 执行成功，等待目录状态确认。")
    except Exception as exc:  # noqa: BLE001 - surface any driver/server error in UI
        msg = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"
        _finish_detach_token(token, "failed", msg)
    finally:
        try:
            conn.execute("SELECT pg_advisory_unlock(%s)", (db.DETACH_RUN_LOCK,))
        except Exception:  # noqa: BLE001
            pass
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
        LOCAL_DETACH.pop(token, None)


def _launch_detach(ctl, mode: str, partition_name: str):
    """Open the detach backend, take the cross-process run mutex and claim row.

    Called inside the claim transaction on ``ctl``.  Returns
    ``(dconn, backend_pid, token)``; the connection stays open for the job
    thread that the caller spawns after the claim transaction commits.
    """
    dconn = db.connect(autocommit=True, application_name=db.DETACH_APP_NAME)
    try:
        got = dconn.execute(
            "SELECT pg_try_advisory_lock(%s)", (db.DETACH_RUN_LOCK,)
        ).fetchone()[0]
        if not got:
            raise ActionError("已有一笔摘除在途（数据库互斥锁被占用），请等待其结束或先断开。")
        dpid = dconn.execute("SELECT pg_backend_pid()").fetchone()[0]
    except ActionError:
        dconn.close()
        raise
    except Exception as exc:  # noqa: BLE001
        dconn.close()
        raise ActionError(
            f"无法发起摘除：{type(exc).__name__}: {str(exc).splitlines()[0]}"
        ) from exc
    token = secrets.token_hex(8)
    db.update_state(
        ctl, "detach", phase="running", mode=mode, backend_pid=dpid,
        owner_worker=os.getpid(), owner_host=socket.gethostname(), token=token,
        started_at=dt.datetime.now(dt.timezone.utc), finished_at=None, message=None,
    )
    return dconn, dpid, token


def _spawn_detach(dconn, dpid: int, token: str, partition_name: str, mode: str) -> None:
    handle = {
        "conn": dconn, "pid": dpid, "token": token,
        "started": time.time(), "thread": None,
    }
    t = threading.Thread(
        target=_run_detach_job,
        args=(dconn, token, partition_name, mode),
        name=f"detach-{mode}-{token[:6]}",
        daemon=True,
    )
    handle["thread"] = t
    LOCAL_DETACH[token] = handle
    t.start()


# ---------------------------------------------------------------------------
# Service layer (shared by the original form routes and the JSON API)
# ---------------------------------------------------------------------------

def svc_reader_start() -> dict:
    with db.session(autocommit=False) as ctl:
        # Serialise the check-and-claim across both workers.
        db.claim_lock(ctl, "reader")
        db.reconcile_state(ctl)
        sessions = db.activity_sessions(ctl, db.READER_APP_NAME)
        if sessions:
            pids = ", ".join(str(s["pid"]) for s in sessions)
            raise ActionError(f"已有一笔长读事务正在进行（后端 PID {pids}），请先结束它。")

        # This worker now hosts the reader socket/transaction for its lifetime.
        _drop_local_reader()
        rconn = db.connect(autocommit=False, application_name=db.READER_APP_NAME)
        try:
            got = rconn.execute(
                "SELECT pg_try_advisory_lock(%s)", (db.READER_RUN_LOCK,)
            ).fetchone()[0]
            if not got:
                raise ActionError("已有一笔长读事务在途（数据库互斥锁被占用），请先结束它。")
            pid = rconn.execute("SELECT pg_backend_pid()").fetchone()[0]
            # Touch the partitioned table last so pg_stat_activity shows the
            # intended long-read statement while the transaction stays open.
            rconn.execute("SELECT count(*) FROM patrol_log").fetchone()
        except ActionError:
            try:
                rconn.rollback()
            except Exception:  # noqa: BLE001
                pass
            rconn.close()
            raise
        except Exception as exc:  # noqa: BLE001
            rconn.close()
            raise ActionError(
                f"无法开启长读事务：{type(exc).__name__}: {str(exc).splitlines()[0]}"
            ) from exc

        token = secrets.token_hex(8)
        started = dt.datetime.now(dt.timezone.utc)
        db.update_state(
            ctl, "reader", phase="active", backend_pid=pid,
            owner_worker=os.getpid(), owner_host=socket.gethostname(), token=token,
            started_at=started, finished_at=None, message=None,
        )
        # claim transaction commits here

    LOCAL_READER.update({"conn": rconn, "pid": pid, "token": token, "started": time.time()})
    return {"ok": True, "pid": pid, "token": token,
            "started_at": started.isoformat(), **_worker_info()}


def svc_reader_end() -> dict:
    with db.session(autocommit=True) as ctl:
        db.reconcile_state(ctl)
        sessions = db.activity_sessions(ctl, db.READER_APP_NAME)
        state = db.get_state(ctl, "reader")
        pid = sessions[0]["pid"] if sessions else (
            state["backend_pid"] if state and state["phase"] == "active" else None
        )
        if pid is None:
            if state is not None and state["phase"] != "idle":
                db.update_state(
                    ctl, "reader", phase="idle", backend_pid=None,
                    finished_at=dt.datetime.now(dt.timezone.utc),
                    message="未发现存活的长读会话，状态已复位。",
                )
            _drop_local_reader()
            raise ActionError("当前没有进行中的长读事务。")
        terminated = db.disconnect_backend(ctl, pid)
        db.update_state(
            ctl, "reader", phase="idle", backend_pid=None,
            finished_at=dt.datetime.now(dt.timezone.utc),
            message=f"由 worker {os.getpid()}（{socket.gethostname()}）结束后端 PID {pid}，锁已释放。",
        )

    # If this very worker hosted the socket, reclaim its handle immediately;
    # otherwise the owner worker reclaims it on its next status read.
    if LOCAL_READER.get("pid") == pid:
        _drop_local_reader()
    return {"ok": True, "pid": pid, "terminated": bool(terminated), **_worker_info()}


def svc_detach_start() -> dict:
    with db.session(autocommit=False) as ctl:
        db.claim_lock(ctl, "detach")
        db.reconcile_state(ctl)
        old = _months_view(ctl)["old"]
        if not old["exists"]:
            raise ActionError("旧月分区不存在或已不可用。")
        if not old["attached"]:
            raise ActionError("旧月分区已经摘除，无需再次发起。")
        if old["pending_detach"]:
            raise ActionError("旧月分区正处于待摘除状态，请使用“重试摘除”。")
        if db.live_backend_pids(ctl, db.DETACH_APP_NAME):
            raise ActionError("已有摘除会话在途，请等待其结束或先断开摘除会话。")
        dconn, dpid, token = _launch_detach(ctl, "concurrently", old["partition_name"])

    _spawn_detach(dconn, dpid, token, old["partition_name"], "concurrently")
    return {"ok": True, "pid": dpid, "token": token, "mode": "concurrently", **_worker_info()}


def svc_detach_disconnect() -> dict:
    with db.session(autocommit=True) as ctl:
        pids = db.live_backend_pids(ctl, db.DETACH_APP_NAME)
        if not pids:
            raise ActionError("当前没有可断开的摘除会话。")
        terminated = [pid for pid in pids if db.disconnect_backend(ctl, pid)]
    return {"ok": True, "pids": pids, "terminated": terminated, **_worker_info()}


def svc_detach_retry() -> dict:
    with db.session(autocommit=False) as ctl:
        db.claim_lock(ctl, "detach")
        db.reconcile_state(ctl)
        old = _months_view(ctl)["old"]
        if not old["exists"]:
            raise ActionError("旧月分区不存在，无法重试。")
        if not old["attached"]:
            raise ActionError("旧月分区已经摘除完成，无需重试。")

        reader_pids = db.live_backend_pids(ctl, db.READER_APP_NAME)
        if old["pending_detach"]:
            # Mandatory cross-process rule: any worker receiving the retry must
            # report this instead of attempting FINALIZE under the reader lock.
            if reader_pids:
                raise ActionError(
                    "旧月分区待摘除，且长读事务尚未结束（后端 PID %s）。"
                    "FINALIZE 需要旧月分区的 AccessExclusiveLock，持锁期间直查旧月会被阻塞；"
                    "请先结束长读事务（任意一个维护进程都可以结束），然后再重试。"
                    % ", ".join(str(p) for p in reader_pids)
                )
            mode = "finalize"
        else:
            # A plain CONCURRENTLY retry is safe while the long read runs: it
            # waits on the transaction instead of blocking current-month traffic.
            mode = "concurrently"

        if db.live_backend_pids(ctl, db.DETACH_APP_NAME):
            raise ActionError("已有摘除会话在途，请等待其结束或先断开摘除会话。")
        dconn, dpid, token = _launch_detach(ctl, mode, old["partition_name"])

    _spawn_detach(dconn, dpid, token, old["partition_name"], mode)
    return {"ok": True, "pid": dpid, "token": token, "mode": mode, **_worker_info()}


def svc_log_insert(duty: str, shift: str, note: str) -> None:
    if not duty or not shift:
        raise ActionError("值班班组和班次不能为空。", status=400)
    with db.session(autocommit=True) as conn:
        today = conn.execute("SELECT current_date").fetchone()[0]
        conn.execute(
            "INSERT INTO patrol_log (log_month, duty, shift, note) "
            "VALUES (date_trunc('month', %s)::date, %s, %s, %s)",
            (today, duty, shift, note),
        )


# ---------------------------------------------------------------------------
# Original maintenance page (server-rendered forms + flashes)
# ---------------------------------------------------------------------------

@app.get("/")
def index():
    with db.session(autocommit=True) as conn:
        payload = _status_payload(conn)
        months = payload["months"]
        current = months["current"]
        cur_rows = _fetch_month_rows(
            conn, current["month_str"], current["partition_name"], "online"
        )
    return render_template(
        "index.html", payload=payload, months=months, current_rows=cur_rows
    )


@app.get("/api/status")
def api_status():
    with db.session(autocommit=True) as conn:
        return jsonify(_status_payload(conn))


@app.post("/reader/start")
def reader_start():
    try:
        info = svc_reader_start()
    except ActionError as exc:
        flash(exc.message, "error")
    else:
        flash(
            f"长读事务已开启（后端 PID {info['pid']}，由 Gunicorn worker "
            f"PID {info['worker_pid']} 持有连接），在结束前不会提交。",
            "ok",
        )
    return redirect(url_for("index"))


@app.post("/reader/end")
def reader_end():
    try:
        info = svc_reader_end()
    except ActionError as exc:
        flash(exc.message, "error")
    else:
        flash(f"长读事务已结束（后端 PID {info['pid']}），锁已释放；任一 worker 均可执行此操作。", "ok")
    return redirect(url_for("index"))


@app.post("/detach/start")
def detach_start():
    try:
        info = svc_detach_start()
    except ActionError as exc:
        flash(exc.message, "error")
    else:
        flash(
            f"已开启摘除会话（后端 PID {info['pid']}，worker {info['worker_pid']}）："
            "ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY。",
            "ok",
        )
    return redirect(url_for("index"))


@app.post("/detach/disconnect")
def detach_disconnect():
    try:
        info = svc_detach_disconnect()
    except ActionError as exc:
        flash(exc.message, "error")
    else:
        flash(
            f"已断开摘除会话：{', '.join('PID ' + str(p) for p in info['terminated'] or info['pids'])}。",
            "ok",
        )
    return redirect(url_for("index"))


@app.post("/detach/retry")
def detach_retry():
    try:
        info = svc_detach_retry()
    except ActionError as exc:
        flash(exc.message, "error")
    else:
        flash(
            "已重试摘除："
            + ("FINALIZE（完成先前被中断的摘除）" if info["mode"] == "finalize"
               else "CONCURRENTLY"),
            "ok",
        )
    return redirect(url_for("index"))


@app.post("/log/insert")
def log_insert():
    duty = (request.form.get("duty") or "").strip()
    shift = (request.form.get("shift") or "").strip()
    note = (request.form.get("note") or "").strip()
    try:
        svc_log_insert(duty, shift, note)
    except ActionError as exc:
        flash(exc.message, "error")
    else:
        flash("已写入当前月巡检记录。", "ok")
    return redirect(url_for("index"))


@app.get("/archive")
def archive():
    month_str = request.args.get("month", "")
    with db.session(autocommit=True) as conn:
        row = _lookup_month(conn, month_str)
        if row is None:
            abort(404, description=f"没有内置月份 {month_str!r}")
        month, pname, role, sealed, expected = row
        status = db.partition_status(conn, pname)
        if not status["exists"]:
            abort(410, description="该月分区不存在")
        rows = _fetch_month_rows(conn, month.isoformat(), pname, status["state"])
        source = "独立分区" if status["state"] in ("pending", "detached") else "在线表"
    return render_template(
        "archive.html",
        month=month_str,
        role=role,
        sealed=sealed,
        expected=expected,
        state=status["state"],
        pending=status["pending_detach"],
        rows=rows,
        source=source,
    )


@app.get("/api/archive")
def api_archive():
    month_str = request.args.get("month", "")
    with db.session(autocommit=True) as conn:
        row = _lookup_month(conn, month_str)
        if row is None:
            return jsonify({"error": "unknown month"}), 404
        month, pname, role, sealed, expected = row
        status = db.partition_status(conn, pname)
        if not status["exists"]:
            return jsonify({"error": "partition missing"}), 410
        rows = _fetch_month_rows(conn, month.isoformat(), pname, status["state"])
        source = "detached-partition" if status["state"] in ("pending", "detached") else "online-table"
        return jsonify(
            {
                "month": month_str,
                "role": role,
                "state": status["state"],
                "pending_detach": status["pending_detach"],
                "source": source,
                "count": len(rows),
                "expected": expected,
                "rows": rows,
            }
        )


@app.get("/api/current")
def api_current():
    with db.session(autocommit=True) as conn:
        months = _months_view(conn)
        current = months["current"]
        if not current["exists"]:
            return jsonify({"error": "current partition missing"}), 500
        rows = _fetch_month_rows(conn, current["month_str"], current["partition_name"], "online")
        return jsonify(
            {
                "month": current["month_str"],
                "state": current["state"],
                "count": len(rows),
                "rows": rows,
            }
        )


# ---------------------------------------------------------------------------
# JSON action API (same service layer as the page forms; handy for cross-process
# and concurrency self-tests; the maintenance page itself keeps using forms)
# ---------------------------------------------------------------------------

def _json_action(fn):
    try:
        return jsonify(fn())
    except ActionError as exc:
        return jsonify({"ok": False, "error": exc.message, **_worker_info()}), exc.status


@app.post("/api/reader/start")
def api_reader_start():
    return _json_action(svc_reader_start)


@app.post("/api/reader/end")
def api_reader_end():
    return _json_action(svc_reader_end)


@app.post("/api/detach/start")
def api_detach_start():
    return _json_action(svc_detach_start)


@app.post("/api/detach/disconnect")
def api_detach_disconnect():
    return _json_action(svc_detach_disconnect)


@app.post("/api/detach/retry")
def api_detach_retry():
    return _json_action(svc_detach_retry)


@app.post("/api/log/insert")
def api_log_insert():
    data = request.get_json(silent=True) or request.form
    duty = (data.get("duty") or "").strip()
    shift = (data.get("shift") or "").strip()
    note = (data.get("note") or "").strip()

    def _do():
        svc_log_insert(duty, shift, note)
        return {"ok": True}

    return _json_action(_do)


if __name__ == "__main__":
    # Local dev only; Docker Compose runs gunicorn with --workers 2.
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), threaded=True)
