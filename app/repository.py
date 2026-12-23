from typing import Any, Iterable

from psycopg import Connection, sql
from psycopg.types.json import Jsonb

from .state_machine import CLAIMABLE, JobStatus, can_transition

Row = dict[str, Any]

# Columns a transition is allowed to set. Whitelisted because they are spliced
# into the query as identifiers.
MUTABLE_COLUMNS = {
    "worker_id", "lease_expires_at", "result", "error",
    "run_at", "enqueued_at", "started_at", "finished_at",
}
JSON_COLUMNS = {"result"}



def create_user(conn: Connection, email: str, password_hash: str) -> Row | None:
    """Returns None if the email is already registered."""
    return conn.execute(
        "INSERT INTO users (email, password_hash) VALUES (%s, %s) "
        "ON CONFLICT (email) DO NOTHING RETURNING id, email, created_at",
        (email, password_hash),
    ).fetchone()


def get_user_by_email(conn: Connection, email: str) -> Row | None:
    return conn.execute("SELECT * FROM users WHERE email = %s", (email,)).fetchone()


# ----------------------------------------------------------------- jobs ----

def create_job(
    conn: Connection,
    user_id: str,
    *,
    type: str,
    payload: dict,
    priority: int,
    max_attempts: int,
    delay_seconds: float = 0,
    idempotency_key: str | None = None,
) -> tuple[Row, bool]:


    row = conn.execute(
        """
        INSERT INTO jobs (user_id, type, payload, priority, max_attempts, idempotency_key, run_at)
        VALUES (%s, %s, %s, %s, %s, %s, now() + make_interval(secs => %s))
        ON CONFLICT (user_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
        RETURNING *
        """,
        (user_id, type, Jsonb(payload), priority, max_attempts, idempotency_key, delay_seconds),
    ).fetchone()
    if row is None:
        existing = conn.execute(
            "SELECT * FROM jobs WHERE user_id = %s AND idempotency_key = %s",
            (user_id, idempotency_key),
        ).fetchone()
        return existing, False
    _record_event(conn, row, from_status=None, detail={"event": "submitted"})
    return row, True


def get_job(conn: Connection, job_id: str, user_id: str | None = None) -> Row | None:
    if user_id is None:
        return conn.execute("SELECT * FROM jobs WHERE id = %s", (job_id,)).fetchone()
    return conn.execute(
        "SELECT * FROM jobs WHERE id = %s AND user_id = %s", (job_id, user_id)
    ).fetchone()


def list_jobs(
    conn: Connection, user_id: str, *, status: str | None, limit: int, offset: int
) -> list[Row]:
    return conn.execute(
        """
        SELECT * FROM jobs
        WHERE user_id = %s AND (%s::job_status IS NULL OR status = %s::job_status)
        ORDER BY created_at DESC, id
        LIMIT %s OFFSET %s
        """,
        (user_id, status, status, limit, offset),
    ).fetchall()


def list_events(conn: Connection, job_id: str) -> list[Row]:
    return conn.execute(
        "SELECT id, from_status, to_status, attempt, worker_id, detail, at "
        "FROM job_events WHERE job_id = %s ORDER BY id",
        (job_id,),
    ).fetchall()


# ---------------------------------------------------------- transitions ----

def transition(
    conn: Connection,
    job_id: str,
    to_status: JobStatus,
    *,
    from_statuses: Iterable[JobStatus] | None = None,
    expected_attempt: int | None = None,
    expected_worker: str | None = None,
    require_due: bool = False,
    increment_attempt: bool = False,
    lease_seconds: float | None = None,
    delay_seconds: float | None = None,
    fields: dict[str, Any] | None = None,
    detail: dict | None = None,
) -> Row | None:
    
    job = conn.execute(
        "SELECT *, (run_at <= now()) AS is_due FROM jobs WHERE id = %s FOR UPDATE", (job_id,)
    ).fetchone()
    if job is None:
        return None

    current = JobStatus(job["status"])
    if not can_transition(current, to_status):
        return None
    if from_statuses is not None and current not in set(from_statuses):
        return None
    if expected_attempt is not None and job["attempts"] != expected_attempt:
        return None
    if expected_worker is not None and job["worker_id"] != expected_worker:
        return None
    if require_due and not job["is_due"]:
        return None

    assignments: list[sql.Composable] = [
        sql.SQL("status = %s"),
        sql.SQL("updated_at = now()"),
    ]
    params: list[Any] = [to_status.value]

    if increment_attempt:
        assignments.append(sql.SQL("attempts = attempts + 1"))
    if lease_seconds is not None:
        assignments.append(sql.SQL("lease_expires_at = now() + make_interval(secs => %s)"))
        params.append(lease_seconds)
    elif current == JobStatus.PROCESSING:
        assignments.append(sql.SQL("lease_expires_at = NULL"))
    if delay_seconds is not None:
        assignments.append(sql.SQL("run_at = now() + make_interval(secs => %s)"))
        params.append(delay_seconds)
    if to_status == JobStatus.PROCESSING:
        assignments.append(sql.SQL("started_at = now()"))
    if to_status in {JobStatus.COMPLETED, JobStatus.DEAD, JobStatus.CANCELLED}:
        assignments.append(sql.SQL("finished_at = now()"))

    for column, value in (fields or {}).items():
        if column not in MUTABLE_COLUMNS:
            raise ValueError(f"column not settable via transition: {column}")
        assignments.append(sql.SQL("{} = %s").format(sql.Identifier(column)))
        params.append(Jsonb(value) if column in JSON_COLUMNS else value)

    query = sql.SQL("UPDATE jobs SET {} WHERE id = %s RETURNING *").format(
        sql.SQL(", ").join(assignments)
    )
    params.append(job_id)
    updated = conn.execute(query, params).fetchone()
    _record_event(conn, updated, from_status=current, detail=detail)
    return updated


def claim_job(
    conn: Connection, job_id: str, worker_id: str, lease_seconds: float
) -> Row | None:
    """A worker takes a job: PENDING/RETRYING -> PROCESSING, attempts += 1.

    The returned row's `attempts` is this worker's fencing token: pass it as
    expected_attempt when reporting the outcome.
    """
    return transition(
        conn,
        job_id,
        JobStatus.PROCESSING,
        from_statuses=CLAIMABLE,
        require_due=True,
        increment_attempt=True,
        lease_seconds=lease_seconds,
        fields={"worker_id": worker_id},
        detail={"event": "claimed"},
    )


def _record_event(
    conn: Connection, job: Row, *, from_status: JobStatus | None, detail: dict | None
) -> None:
    conn.execute(
        "INSERT INTO job_events (job_id, from_status, to_status, attempt, worker_id, detail) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (
            job["id"],
            from_status.value if from_status else None,
            job["status"],
            job["attempts"],
            job["worker_id"],
            Jsonb(detail) if detail is not None else None,
        ),
    )
