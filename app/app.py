"""Flask maintenance page for detaching the sealed patrol-log month.

Only one long read transaction is tracked at a time, which is why the app is
meant to run as a single Gunicorn worker with several threads (see compose).
"""
from __future__ import annotations

import datetime as dt
import os
import threading
import time

from flask import Flask, abort, flash, jsonify, redirect, render_template, request, url_for
from psycopg import sql

import db

DETACH_APP_NAME = "patrol_detach_worker"
READER_APP_NAME = "patrol_reader"

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "patrol-maintenance-dev")

STATE_LOCK = threading.RLock()
READER = {"conn": None, "pid": None, "started": None}
DETACH = {
    "thread": None,
    "mode": None,
    "started": None,
    "finished": None,
    "error": None,
    "result": None,
}
_init_lock = threading.Lock()
_initialized = False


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


def _month_bounds(month: dt.date) -> tuple[dt.date, dt.date]:
    nxt = (month.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    return month, nxt


def _reader_alive_locked() -> bool:
    conn = READER["conn"]
    return conn is not None and not conn.closed and not conn.broken


def _drop_reader_locked(reason: str | None = None) -> None:
    """Commit/close the held transaction. Called with STATE_LOCK held."""
    conn = READER["conn"]
    if conn is not None:
        try:
            if not conn.closed and not conn.broken:
                conn.commit()
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass
    READER.update({"conn": None, "pid": None, "started": None})


def _cleanup_reader() -> None:
    with STATE_LOCK:
        if READER["conn"] is not None and not _reader_alive_locked():
            _drop_reader_locked("connection lost")


def _detach_thread_alive() -> bool:
    t = DETACH["thread"]
    return t is not None and t.is_alive()


def _run_detach(mode: str, partition_name: str) -> None:  # runs in a worker thread
    conn = None
    try:
        conn = db.connect(application_name=DETACH_APP_NAME)
        if mode == "finalize":
            # FINALIZE will wait for an AccessExclusiveLock; keep the wait short
            # so the page and old-month reads do not stall indefinitely.
            conn.execute("SET lock_timeout = '3s'")
        verb = "CONCURRENTLY" if mode == "concurrently" else "FINALIZE"
        conn.execute(
            sql.SQL("ALTER TABLE patrol_log DETACH PARTITION {} " + verb).format(
                sql.Identifier(partition_name)
            )
        )
        DETACH["result"] = "ok"
    except Exception as exc:  # noqa: BLE001 - surface any driver/server error in UI
        DETACH["error"] = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"
        DETACH["result"] = "error"
    finally:
        DETACH["finished"] = time.time()
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _start_detach(mode: str, partition_name: str) -> None:
    with STATE_LOCK:
        if _detach_thread_alive():
            raise RuntimeError("a detach session is already running")
        DETACH.update(
            {
                "thread": None,
                "mode": mode,
                "started": time.time(),
                "finished": None,
                "error": None,
                "result": None,
            }
        )
        t = threading.Thread(
            target=_run_detach, args=(mode, partition_name),
            name=f"detach-{mode}", daemon=True,
        )
        DETACH["thread"] = t
        t.start()


def _lookup_month(conn, month_str: str) -> dict | None:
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
    _cleanup_reader()
    months = _months_view(conn)
    old = months.get("old")
    with STATE_LOCK:
        reader_active = _reader_alive_locked()
        reader = {
            "active": reader_active,
            "pid": READER["pid"] if reader_active else None,
            "started": READER["started"] if reader_active else None,
            "held_seconds": round(time.time() - READER["started"], 1)
            if reader_active and READER["started"]
            else 0,
        }
        thread_alive = _detach_thread_alive()
        detach = {
            "thread_alive": thread_alive,
            "mode": DETACH["mode"],
            "started": DETACH["started"],
            "finished": DETACH["finished"],
            "error": DETACH["error"],
            "result": DETACH["result"],
        }

    session = conn.execute(
        """
        SELECT pid, state, wait_event_type, wait_event, left(query, 90),
               pg_blocking_pids(pid)
        FROM pg_stat_activity
        WHERE application_name = %s AND pid <> pg_backend_pid()
        ORDER BY pid
        """,
        (DETACH_APP_NAME,),
    ).fetchall()
    sessions = [
        {
            "pid": r[0], "state": r[1], "wait_event_type": r[2],
            "wait_event": r[3], "query": r[4], "blocked_by": r[5],
        }
        for r in session
    ]

    completed = bool(
        old
        and old["exists"]
        and not old["attached"]
        and old["row_count"] == old["expected_rows"]
    )
    return {
        "months": months,
        "reader": reader,
        "detach": detach,
        "detach_sessions": sessions,
        "completed": completed,
        "server_time": dt.datetime.now(dt.timezone.utc).isoformat(),
    }


@app.get("/")
def index():
    with db.connect() as conn:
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
    with db.connect() as conn:
        return jsonify(_status_payload(conn))


@app.post("/reader/start")
def reader_start():
    with STATE_LOCK:
        _cleanup_reader()
        if _reader_alive_locked():
            flash("已有一笔长读事务正在进行，请先结束它。", "error")
            return redirect(url_for("index"))
        conn = db.connect(autocommit=False, application_name=READER_APP_NAME)
        try:
            # Touch the online partitioned table so the transaction holds
            # AccessShareLocks on the parent and its live partitions.
            conn.execute("SELECT count(*) FROM patrol_log").fetchone()
            pid = conn.execute("SELECT pg_backend_pid()").fetchone()[0]
        except Exception as exc:  # noqa: BLE001
            try:
                conn.close()
            except Exception:
                pass
            flash(f"无法开启长读事务：{exc}", "error")
            return redirect(url_for("index"))
        READER.update({"conn": conn, "pid": pid, "started": time.time()})
    flash(f"长读事务已开启（后端 PID {pid}），在结束前不会提交。", "ok")
    return redirect(url_for("index"))


@app.post("/reader/end")
def reader_end():
    with STATE_LOCK:
        if READER["conn"] is None:
            flash("当前没有长读事务。", "error")
            return redirect(url_for("index"))
        pid = READER["pid"]
        _drop_reader_locked("operator ended")
    flash(f"长读事务已结束（后端 PID {pid}），锁已释放。", "ok")
    return redirect(url_for("index"))


@app.post("/detach/start")
def detach_start():
    with db.connect() as conn:
        old = _months_view(conn)["old"]
    if not old["exists"]:
        flash("旧月分区不存在或已不可用。", "error")
        return redirect(url_for("index"))
    if not old["attached"]:
        flash("旧月分区已经摘除，无需再次发起。", "error")
        return redirect(url_for("index"))
    if old["pending_detach"]:
        flash("旧月分区正处于待摘除状态，请使用“重试摘除”。", "error")
        return redirect(url_for("index"))
    _detach_partition_name = old["partition_name"]
    try:
        _start_detach("concurrently", _detach_partition_name)
    except RuntimeError as exc:
        flash(str(exc), "error")
        return redirect(url_for("index"))
    flash("已开启摘除会话：ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY。", "ok")
    return redirect(url_for("index"))


@app.post("/detach/disconnect")
def detach_disconnect():
    with db.connect() as conn:
        pids = [
            r[0]
            for r in conn.execute(
                "SELECT pid FROM pg_stat_activity "
                "WHERE application_name = %s AND pid <> pg_backend_pid()",
                (DETACH_APP_NAME,),
            ).fetchall()
        ]
        if not pids:
            flash("当前没有可断开的摘除会话。", "error")
            return redirect(url_for("index"))
        terminated = [pid for pid in pids if db.disconnect_backend(conn, pid)]
    flash(f"已断开摘除会话：{', '.join('PID ' + str(p) for p in terminated or pids)}。", "ok")
    return redirect(url_for("index"))


@app.post("/detach/retry")
def detach_retry():
    with db.connect() as conn:
        old = _months_view(conn)["old"]
    if not old["exists"]:
        flash("旧月分区不存在，无法重试。", "error")
        return redirect(url_for("index"))
    if not old["attached"]:
        flash("旧月分区已经摘除完成，无需重试。", "error")
        return redirect(url_for("index"))
    with STATE_LOCK:
        _cleanup_reader()
        reader_active = _reader_alive_locked()
    if old["pending_detach"]:
        if reader_active:
            flash(
                "长读事务仍在进行。若此时 FINALIZE 会等待旧月分区的 "
                "AccessExclusiveLock，期间旧月直查会被阻塞；请先结束长读事务再重试。",
                "error",
            )
            return redirect(url_for("index"))
        mode = "finalize"
    else:
        # A plain CONCURRENTLY retry is safe while the long read runs: it waits
        # on the transaction instead of blocking current-month traffic.
        mode = "concurrently"
    _detach_partition_name = old["partition_name"]
    try:
        _start_detach(mode, _detach_partition_name)
    except RuntimeError as exc:
        flash(str(exc), "error")
        return redirect(url_for("index"))
    flash(
        "已重试摘除：" + ("FINALIZE（完成先前被中断的摘除）" if mode == "finalize" else "CONCURRENTLY"),
        "ok",
    )
    return redirect(url_for("index"))


@app.post("/log/insert")
def log_insert():
    duty = (request.form.get("duty") or "").strip()
    shift = (request.form.get("shift") or "").strip()
    note = (request.form.get("note") or "").strip()
    if not duty or not shift:
        flash("值班班组和班次不能为空。", "error")
        return redirect(url_for("index"))
    with db.connect() as conn:
        today = conn.execute("SELECT current_date").fetchone()[0]
        conn.execute(
            "INSERT INTO patrol_log (log_month, duty, shift, note) "
            "VALUES (date_trunc('month', %s)::date, %s, %s, %s)",
            (today, duty, shift, note),
        )
    flash("已写入当前月巡检记录。", "ok")
    return redirect(url_for("index"))


@app.get("/archive")
def archive():
    month_str = request.args.get("month", "")
    with db.connect() as conn:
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
    with db.connect() as conn:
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
    with db.connect() as conn:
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


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), threaded=True)
