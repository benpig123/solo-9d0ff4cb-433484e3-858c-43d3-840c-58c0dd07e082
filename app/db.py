"""Database access and idempotent schema/bootstrap for the patrol log archive page.

Multi-worker model
------------------
The maintenance page runs behind two Gunicorn workers (two OS processes).
Nothing that must be unique across the cluster is kept in process memory:

* The long read is a real PostgreSQL backend (``application_name='patrol_reader'``)
  holding an open transaction.  The app-side socket lives in the worker that
  opened it, but every worker can discover it in ``pg_stat_activity`` and end
  it with ``pg_terminate_backend``.  A session-scoped advisory lock
  (``READER_RUN_LOCK``) is held by that backend for its whole life, so two
  simultaneous "start long read" calls in two workers can never produce two
  readers.
* The detach ``ALTER`` runs on a backend tagged
  ``application_name='patrol_detach_worker'`` inside a daemon thread of the
  claiming worker.  Its in-flight truth is ``pg_stat_activity`` + the
  singleton ``maintenance_state`` row; a session-scoped advisory lock
  (``DETACH_RUN_LOCK``) is the hard cross-process mutex.  Disconnect is
  ``pg_terminate_backend`` from any worker.
* ``maintenance_state`` records the current lease per kind (reader/detach)
  with the owning Gunicorn worker pid and the backend pid.  Stale rows left by
  a killed worker are reconciled from ``pg_stat_activity`` and ``pg_inherits``
  on every status read / action, so the page always reflects database truth.
"""
from __future__ import annotations

import datetime as dt
import os
import time
from contextlib import contextmanager

import psycopg
from psycopg import sql

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://patrol:patrol_pw@db:5432/patrol"
)

# Application names used to recognise our maintenance sessions in pg_stat_activity.
READER_APP_NAME = "patrol_reader"
DETACH_APP_NAME = "patrol_detach_worker"
WEB_APP_NAME = "patrol_web"

# Fixed bigint advisory-lock keys (arbitrary, unique within this database).
# Session-scoped run mutexes are held by the reader/detach backends themselves
# and released automatically when the session ends (including worker SIGKILL).
READER_RUN_LOCK = 8811001
DETACH_RUN_LOCK = 8811002
# Transaction-scoped claim locks serialise the check-and-claim critical
# section across workers for each kind.
READER_CLAIM_LOCK = 8811011
DETACH_CLAIM_LOCK = 8811012
CLAIM_LOCKS = {"reader": READER_CLAIM_LOCK, "detach": DETACH_CLAIM_LOCK}

STATE_COLUMNS = (
    "kind", "phase", "mode", "backend_pid", "owner_worker", "owner_host",
    "token", "started_at", "updated_at", "finished_at", "message",
)


def connect(autocommit: bool = True, application_name: str | None = None):
    kwargs = {"autocommit": autocommit}
    if application_name:
        kwargs["application_name"] = application_name
    return psycopg.connect(DATABASE_URL, **kwargs)


@contextmanager
def session(autocommit: bool = True, application_name: str = WEB_APP_NAME):
    """Open a connection, commit/rollback as appropriate, always close."""
    conn = connect(autocommit=autocommit, application_name=application_name)
    try:
        yield conn
        if not autocommit:
            conn.commit()
    except Exception:
        if not autocommit:
            conn.rollback()
        raise
    finally:
        conn.close()


def wait_for_db(timeout: float = 45.0) -> None:
    deadline = time.time() + timeout
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            with connect() as conn:
                conn.execute("SELECT 1")
            return
        except psycopg.Error as exc:  # pragma: no cover - startup retry path
            last_err = exc
            time.sleep(1.5)
    raise RuntimeError(f"database not reachable within {timeout}s: {last_err}")


def _partition_name(month: dt.date) -> str:
    return f"patrol_log_{month.strftime('%Y_%m')}"


def _seed_rows(month: dt.date) -> list[tuple[str, str, str, dt.date]]:
    """Duty / shift / note / log date for the built-in sample rows."""
    duties = [
        ("甲班", "早班", "设备巡检正常，无告警。"),
        ("乙班", "中班", "冷却水压力略低，已调整。"),
        ("丙班", "夜班", "夜间巡检完成，记录完整。"),
        ("丁班", "早班", "例行盘点完成，账实一致。"),
        ("戊班", "中班", "发现一处阀门渗漏，已挂牌。"),
        ("己班", "夜班", "交班记录已核对并签字。"),
    ]
    return [
        (duty, shift, note, month + dt.timedelta(days=i))
        for i, (duty, shift, note) in enumerate(duties)
    ]


def initialize() -> None:
    """Create the partitioned table, the two built-in months, and metadata.

    Safe to call repeatedly: everything is guarded by existence checks and a
    transaction-scoped advisory lock, so both Gunicorn workers may run it at
    startup concurrently.
    """
    wait_for_db()
    # autocommit=False so the advisory lock and DDL share one transaction.
    with connect(autocommit=False) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('patrol_log_init'))")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS patrol_log (
                id         bigserial,
                log_month  date NOT NULL,
                duty       text NOT NULL,
                shift      text NOT NULL,
                note       text NOT NULL DEFAULT '',
                created_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (id, log_month)
            ) PARTITION BY RANGE (log_month)
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS archive_months (
                month          date PRIMARY KEY,
                partition_name text NOT NULL UNIQUE,
                role           text NOT NULL CHECK (role IN ('old', 'current')),
                sealed         boolean NOT NULL,
                expected_rows  integer NOT NULL DEFAULT 0,
                created_at     timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        # Cross-process lease bookkeeping for the two unique-in-flight ops.
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS maintenance_state (
                kind          text PRIMARY KEY CHECK (kind IN ('reader', 'detach')),
                phase         text NOT NULL DEFAULT 'idle',
                mode          text,
                backend_pid   integer,
                owner_worker  integer,
                owner_host    text,
                token         text,
                started_at    timestamptz,
                updated_at    timestamptz NOT NULL DEFAULT now(),
                finished_at   timestamptz,
                message       text
            )
            """
        )
        cur.execute(
            """
            INSERT INTO maintenance_state (kind, phase) VALUES
                ('reader', 'idle'), ('detach', 'idle')
            ON CONFLICT (kind) DO NOTHING
            """
        )

        cur.execute(
            "SELECT date_trunc('month', current_date)::date, "
            "(date_trunc('month', current_date) - interval '1 month')::date"
        )
        current_month, old_month = cur.fetchone()

        cur.execute("SELECT count(*) FROM archive_months")
        seeded = cur.fetchone()[0] > 0

        if not seeded:
            for month, role, sealed in (
                (old_month, "old", True),
                (current_month, "current", False),
            ):
                pname = _partition_name(month)
                next_month = (month.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
                cur.execute(
                    sql.SQL(
                        "CREATE TABLE IF NOT EXISTS {} PARTITION OF patrol_log "
                        "FOR VALUES FROM ({}) TO ({})"
                    ).format(
                        sql.Identifier(pname),
                        sql.Literal(month),
                        sql.Literal(next_month),
                    )
                )
                cur.executemany(
                    """
                    INSERT INTO patrol_log (log_month, duty, shift, note, created_at)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    [
                        (
                            d,
                            duty,
                            shift,
                            note,
                            dt.datetime.combine(
                                d, dt.time(8, 0), tzinfo=dt.timezone.utc
                            ),
                        )
                        for (duty, shift, note, d) in _seed_rows(month)
                    ],
                )
                cur.execute(
                    """
                    INSERT INTO archive_months (month, partition_name, role, sealed, expected_rows)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (month, pname, role, sealed, len(_seed_rows(month))),
                )

        # Reject writes to sealed (non-current) months. Created after seeding.
        cur.execute(
            """
            CREATE OR REPLACE FUNCTION patrol_log_sealed_guard() RETURNS trigger
            LANGUAGE plpgsql AS $fn$
            BEGIN
                IF NEW.log_month < date_trunc('month', current_date)::date
                   OR NEW.log_month >= (date_trunc('month', current_date) + interval '1 month')::date THEN
                    RAISE EXCEPTION 'month % is sealed; only the current month accepts writes',
                        NEW.log_month USING ERRCODE = '23514';
                END IF;
                RETURN NEW;
            END
            $fn$
            """
        )
        cur.execute(
            """
            SELECT 1 FROM pg_trigger
            WHERE tgname = 'patrol_log_sealed_guard_trg'
              AND tgrelid = 'patrol_log'::regclass
            """
        )
        if cur.fetchone() is None:
            cur.execute(
                """
                CREATE TRIGGER patrol_log_sealed_guard_trg
                BEFORE INSERT OR UPDATE ON patrol_log
                FOR EACH ROW EXECUTE FUNCTION patrol_log_sealed_guard()
                """
            )
        conn.commit()


def get_months(conn) -> dict[str, dict]:
    rows = conn.execute(
        """
        SELECT month, partition_name, role, sealed, expected_rows
        FROM archive_months ORDER BY month
        """
    ).fetchall()
    return {
        role: {
            "month": month.isoformat(),
            "month_str": month.strftime("%Y-%m"),
            "partition_name": pname,
            "sealed": sealed,
            "expected_rows": expected_rows,
        }
        for month, pname, role, sealed, expected_rows in rows
    }


def partition_status(conn, partition_name: str) -> dict:
    """Derive the real lineage state from the catalog, not from in-memory flags."""
    reg = conn.execute(
        "SELECT to_regclass(%s)", (f"public.{partition_name}",)
    ).fetchone()[0]
    if reg is None:
        return {"exists": False, "attached": False, "pending_detach": False, "state": "missing"}
    row = conn.execute(
        "SELECT inhdetachpending FROM pg_inherits WHERE inhrelid = to_regclass(%s)",
        (f"public.{partition_name}",),
    ).fetchone()
    if row is None:
        return {"exists": True, "attached": False, "pending_detach": False, "state": "detached"}
    return {
        "exists": True,
        "attached": True,
        "pending_detach": bool(row[0]),
        "state": "pending" if row[0] else "online",
    }


def disconnect_backend(conn, pid: int) -> bool:
    return bool(
        conn.execute("SELECT pg_terminate_backend(%s)", (pid,)).fetchone()[0]
    )


# ---------------------------------------------------------------------------
# Cross-process maintenance lease coordination
# ---------------------------------------------------------------------------

def get_state(conn, kind: str) -> dict | None:
    row = conn.execute(
        """
        SELECT kind, phase, mode, backend_pid, owner_worker, owner_host, token,
               started_at, updated_at, finished_at, message
        FROM maintenance_state WHERE kind = %s
        """,
        (kind,),
    ).fetchone()
    if row is None:
        return None
    return dict(zip(STATE_COLUMNS, row))


def update_state(conn, kind: str, **changes) -> None:
    """Update whitelisted lease columns. ``None`` is a real value (clears)."""
    if not changes:
        return
    cols = [c for c in changes if c in STATE_COLUMNS and c != "kind"]
    if not cols:
        return
    assignments = ", ".join(f"{c} = %s" for c in cols)
    params = [changes[c] for c in cols] + [kind]
    conn.execute(
        f"UPDATE maintenance_state SET {assignments}, updated_at = now() WHERE kind = %s",
        params,
    )


def claim_lock(conn, kind: str) -> None:
    """Serialise the check-and-claim critical section across all workers."""
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (CLAIM_LOCKS[kind],))


def live_backend_pids(conn, application_name: str) -> list[int]:
    return [
        r[0]
        for r in conn.execute(
            "SELECT pid FROM pg_stat_activity "
            "WHERE application_name = %s AND pid <> pg_backend_pid()",
            (application_name,),
        ).fetchall()
    ]


def activity_sessions(conn, application_name: str) -> list[dict]:
    """Actual live sessions for one of our maintenance application names."""
    rows = conn.execute(
        """
        SELECT pid, state, wait_event_type, wait_event, left(query, 120),
               pg_blocking_pids(pid), query_start, state_change
        FROM pg_stat_activity
        WHERE application_name = %s AND pid <> pg_backend_pid()
        ORDER BY pid
        """,
        (application_name,),
    ).fetchall()
    return [
        {
            "pid": r[0],
            "state": r[1],
            "wait_event_type": r[2],
            "wait_event": r[3],
            "query": r[4],
            "blocked_by": list(r[5] or []),
            "query_start": r[6].isoformat() if r[6] is not None else None,
            "state_change": r[7].isoformat() if r[7] is not None else None,
        }
        for r in rows
    ]


def old_partition_name(conn) -> str | None:
    row = conn.execute(
        "SELECT partition_name FROM archive_months WHERE role = 'old'"
    ).fetchone()
    return row[0] if row else None


def reconcile_state(conn) -> dict[str, dict | None]:
    """Align ``maintenance_state`` with what PostgreSQL actually shows.

    A worker killed with SIGKILL takes its app-side connections and threads
    with it; the corresponding backends vanish (and the server rolls the
    reader transaction back / interrupts the detach).  This heals stale lease
    rows so any surviving worker renders the true state and can act.
    """
    now = dt.datetime.now(dt.timezone.utc)

    # --- reader: the unique reader is exactly the live patrol_reader backend
    reader = get_state(conn, "reader")
    reader_pids = live_backend_pids(conn, READER_APP_NAME)
    if reader is not None:
        if reader_pids:
            pid = reader["backend_pid"] if reader["backend_pid"] in reader_pids else reader_pids[0]
            if reader["phase"] != "active" or reader["backend_pid"] != pid:
                update_state(
                    conn, "reader", phase="active", backend_pid=pid,
                    finished_at=None, message=None,
                )
        elif reader["phase"] == "active":
            update_state(
                conn, "reader", phase="idle", backend_pid=None,
                finished_at=now,
                message="长读会话已消失（被结束或持有它的 worker 退出），事务已回滚、锁已释放。",
            )

    # --- detach: a running lease is only real while its backend is alive
    detach = get_state(conn, "detach")
    detach_sessions = activity_sessions(conn, DETACH_APP_NAME)
    detach_pids = [s["pid"] for s in detach_sessions]
    if detach is not None:
        if detach_pids:
            pid = detach["backend_pid"] if detach["backend_pid"] in detach_pids else detach_pids[0]
            if detach["phase"] != "running" or detach["backend_pid"] != pid:
                update_state(
                    conn, "detach", phase="running", backend_pid=pid,
                    finished_at=None,
                    message=detach["message"] if detach["phase"] == "running" else None,
                )
        elif detach["phase"] in ("running", "starting"):
            pname = old_partition_name(conn)
            status = partition_status(conn, pname) if pname else {"exists": False}
            months = get_months(conn)
            expected = months.get("old", {}).get("expected_rows")
            count = None
            if status.get("exists") and pname:
                count = conn.execute(
                    sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(pname))
                ).fetchone()[0]
            if status.get("exists") and not status.get("attached") and count == expected:
                update_state(
                    conn, "detach", phase="succeeded", finished_at=now,
                    message="摘除会话已结束；pg_inherits 确认分区已独立且行数一致。",
                )
            elif status.get("pending_detach"):
                update_state(
                    conn, "detach", phase="interrupted", finished_at=now,
                    message="摘除会话中断，旧月分区处于待摘除状态；可在结束长读之后重试 FINALIZE。",
                )
            else:
                update_state(
                    conn, "detach", phase="failed", finished_at=now,
                    message="摘除会话已结束，但分区仍在线；可重新发起或重试。",
                )

    return {"reader": get_state(conn, "reader"), "detach": get_state(conn, "detach")}
