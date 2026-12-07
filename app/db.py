"""Database access and idempotent schema/bootstrap for the patrol log archive page."""
from __future__ import annotations

import datetime as dt
import os
import time

import psycopg
from psycopg import sql

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://patrol:patrol_pw@db:5432/patrol"
)


def connect(autocommit: bool = True, application_name: str | None = None):
    kwargs = {"autocommit": autocommit}
    if application_name:
        kwargs["application_name"] = application_name
    return psycopg.connect(DATABASE_URL, **kwargs)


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
    transaction-scoped advisory lock.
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
