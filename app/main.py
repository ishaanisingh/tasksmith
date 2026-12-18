from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Response, status

from . import auth, repository as repo
from .config import settings
from .db import close_pool, get_pool, init_pool
from .schemas import (
    PRIORITY_TO_INT,
    Credentials,
    JobCreate,
    JobEventOut,
    JobOut,
    TokenOut,
    UserOut,
)
from .state_machine import JobStatus


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_pool(settings.database_url)
    yield
    close_pool()


app = FastAPI(title="Job Queue", version="0.1.0", lifespan=lifespan)



@app.get("/health")
def health():
    with get_pool().connection() as conn:
        conn.execute("SELECT 1")
    return {"status": "ok"}



@app.post("/auth/register", response_model=UserOut, status_code=status.HTTP_201_CREATED)
def register(body: Credentials):
    with get_pool().connection() as conn:
        user = repo.create_user(conn, body.email, auth.hash_password(body.password))
    if user is None:
        raise HTTPException(status.HTTP_409_CONFLICT, "Email already registered")
    return user


@app.post("/auth/login", response_model=TokenOut)
def login(body: Credentials):
    with get_pool().connection() as conn:
        user = repo.get_user_by_email(conn, body.email)
    ok = auth.verify_password(body.password, user["password_hash"] if user else None)
    if not ok:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Invalid email or password")
    return TokenOut(access_token=auth.create_access_token(str(user["id"])))

    

@app.post("/jobs", response_model=JobOut, status_code=status.HTTP_201_CREATED)
def submit_job(
    body: JobCreate,
    response: Response,
    user_id: str = Depends(auth.current_user_id),
    idempotency_key: str | None = Header(default=None, min_length=1, max_length=128),
):
    with get_pool().connection() as conn:
        job, created = repo.create_job(
            conn,
            user_id,
            type=body.type,
            payload=body.payload,
            priority=PRIORITY_TO_INT[body.priority],
            max_attempts=body.max_attempts,
            delay_seconds=body.delay_seconds,
            idempotency_key=idempotency_key,
        )
    if not created:
        # Same key, different request body: the client is reusing a key by mistake.
        if job["type"] != body.type or job["payload"] != body.payload:
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                "Idempotency-Key was already used with a different request",
            )
        response.status_code = status.HTTP_200_OK
    return JobOut.from_row(job)


@app.get("/jobs", response_model=list[JobOut])
def list_jobs(
    user_id: str = Depends(auth.current_user_id),
    status_filter: JobStatus | None = Query(default=None, alias="status"),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
):
    with get_pool().connection() as conn:
        rows = repo.list_jobs(
            conn,
            user_id,
            status=status_filter.value if status_filter else None,
            limit=limit,
            offset=offset,
        )
    return [JobOut.from_row(r) for r in rows]


@app.get("/jobs/{job_id}", response_model=JobOut)
def get_job(job_id: UUID, user_id: str = Depends(auth.current_user_id)):
    with get_pool().connection() as conn:
        job = repo.get_job(conn, str(job_id), user_id)
    if job is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Job not found")
    return JobOut.from_row(job)


@app.get("/jobs/{job_id}/events", response_model=list[JobEventOut])
def job_events(job_id: UUID, user_id: str = Depends(auth.current_user_id)):
    with get_pool().connection() as conn:
        if repo.get_job(conn, str(job_id), user_id) is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "Job not found")
        return repo.list_events(conn, str(job_id))


@app.post("/jobs/{job_id}/cancel", response_model=JobOut)
def cancel_job(job_id: UUID, user_id: str = Depends(auth.current_user_id)):
    """Only jobs that have not started (PENDING / RETRYING) can be cancelled."""
    with get_pool().connection() as conn:
        if repo.get_job(conn, str(job_id), user_id) is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "Job not found")
        job = repo.transition(
            conn,
            str(job_id),
            JobStatus.CANCELLED,
            detail={"event": "cancelled_by_user"},
        )
        if job is None:
            current = repo.get_job(conn, str(job_id))
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                f"Job cannot be cancelled while {current['status']}",
            )
    return JobOut.from_row(job)