import asyncio
import os
import random
import socket
import time
from contextlib import asynccontextmanager
from typing import Literal, Optional
from uuid import UUID
from fastapi import FastAPI, Depends, HTTPException, Query, status, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
from sqlalchemy import select, func, text
from sqlalchemy.ext.asyncio import AsyncSession
from app.database import get_db, engine, AsyncSessionLocal
from app.models import DispensaryRecord, Task, TaskResult
from app.schemas import (DispensaryCreate, DispensaryOut, DispensaryListOut,
                         TaskOut, TaskListOut)

POD_NAME = os.getenv("POD_NAME", socket.gethostname())

REQUEST_COUNTER = Counter(
    "http_requests_total",
    "Total HTTP requests",
    ["method", "path", "code"]
)

REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "HTTP request duration in seconds",
    ["method", "path"],
    buckets=[0.002, 0.005, 0.010, 0.020, 0.050, 0.100, 0.200, 0.500, 1.000, 2.000]
)

REQUESTS_IN_PROGRESS = Gauge(
    "http_requests_in_progress",
    "Number of HTTP requests currently being processed",
    ["method"]
)

TASKS_QUEUED = Gauge("tasks_queued", "Number of tasks in status queued")
TASKS_RUNNING = Gauge("tasks_running", "Number of tasks in status running")

async def update_task_gauges():
    while True:
        try:
            async with AsyncSessionLocal() as session:
                rows = (await session.execute(
                    select(Task.status, func.count())
                    .where(Task.status.in_(["queued", "running"]))
                    .group_by(Task.status)
                )).all()
            counts = dict(rows)
            TASKS_QUEUED.set(counts.get("queued", 0))
            TASKS_RUNNING.set(counts.get("running", 0))
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        await asyncio.sleep(5)

@asynccontextmanager
async def lifespan(app: FastAPI):
    gauge_task = asyncio.create_task(update_task_gauges())
    yield
    gauge_task.cancel()
    try:
        await gauge_task
    except asyncio.CancelledError:
        pass
    await engine.dispose()

app = FastAPI(lifespan=lifespan)

@app.middleware("http")
async def prometheus_metrics_middleware(request: Request, call_next):
    method = request.method
    REQUESTS_IN_PROGRESS.labels(method=method).inc()
    start_time = time.time()
    try:
        response = await call_next(request)
        status_code = str(response.status_code)
        response.headers["X-Pod"] = POD_NAME
    except Exception as e:
        status_code = "500"
        raise e
    finally:
        path_template = request.url.path
        if "route" in request.scope:
            path_template = request.scope["route"].path
        duration = time.time() - start_time
        REQUEST_DURATION.labels(method=method, path=path_template).observe(duration)
        REQUEST_COUNTER.labels(method=method, path=path_template, code=status_code).inc()
        REQUESTS_IN_PROGRESS.labels(method=method).dec()
    return response

@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(
        status_code=status.HTTP_400_BAD_REQUEST,
        content={"detail": str(exc.errors())}
    )

@app.get("/metrics")
def get_metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.get("/livez", status_code=status.HTTP_200_OK)
def livez():
    return {"status": "ok"}

@app.get("/healthz", status_code=status.HTTP_200_OK)
async def healthcheck(db: AsyncSession = Depends(get_db)):
    try:
        await db.execute(select(1))
        return {"status": "ok"}
    except Exception:
        raise HTTPException(status_code=503, detail="DB unavailable")

@app.post("/dispensary", response_model=DispensaryOut, status_code=status.HTTP_201_CREATED)
async def create_record(record: DispensaryCreate, db: AsyncSession = Depends(get_db)):
    db_record = DispensaryRecord(**record.model_dump())
    db.add(db_record)
    await db.commit()
    await db.refresh(db_record)
    return db_record

@app.get("/dispensary", response_model=DispensaryListOut)
async def get_records(
        accounting_group: Optional[str] = None,
        limit: int = Query(10, ge=1, le=100),
        offset: int = Query(0, ge=0),
        db: AsyncSession = Depends(get_db)
):
    query = select(DispensaryRecord)
    if accounting_group:
        query = query.where(DispensaryRecord.accounting_group == accounting_group)

    total = await db.scalar(select(func.count()).select_from(query.subquery()))
    query = query.limit(limit).offset(offset)
    result = await db.execute(query)
    return {"items": result.scalars().all(), "total": total}

@app.get("/dispensary/{id}", response_model=DispensaryOut)
async def get_record(id: UUID, db: AsyncSession = Depends(get_db)):
    record = await db.scalar(select(DispensaryRecord).where(DispensaryRecord.id == id))
    if not record:
        raise HTTPException(status_code=404, detail="Not found")
    return record

@app.put("/dispensary/{id}", response_model=DispensaryOut)
async def update_record(id: UUID, record_in: DispensaryCreate, db: AsyncSession = Depends(get_db)):
    db_record = await db.scalar(select(DispensaryRecord).where(DispensaryRecord.id == id))
    if not db_record:
        raise HTTPException(status_code=404, detail="Not found")
    for key, value in record_in.model_dump().items():
        setattr(db_record, key, value)
    await db.commit()
    await db.refresh(db_record)
    return db_record

@app.delete("/dispensary/{id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_record(id: UUID, db: AsyncSession = Depends(get_db)):
    db_record = await db.scalar(select(DispensaryRecord).where(DispensaryRecord.id == id))
    if not db_record:
        raise HTTPException(status_code=404, detail="Not found")
    await db.delete(db_record)
    await db.commit()
    return None

def _parse_task_id(raw: str) -> int:
    try:
        value = int(raw)
    except ValueError:
        raise HTTPException(status_code=404, detail="Not found")
    if not 0 < value < 2 ** 63:
        raise HTTPException(status_code=404, detail="Not found")
    return value

@app.post("/dispensary/{id}/tasks", response_model=TaskOut,
          status_code=status.HTTP_202_ACCEPTED)
async def create_task(id: UUID, db: AsyncSession = Depends(get_db)):
    seed = random.randint(1, 2 ** 31 - 1)
    row = (await db.execute(
        text("""
            INSERT INTO tasks (record_id, seed)
            SELECT id, CAST(:seed AS INTEGER) FROM dispensary WHERE id = :id
            RETURNING id, record_id, status, seed, attempts, max_attempts, token,
                      lease_until, worker_id, created_at, started_at, finished_at
        """),
        {"seed": seed, "id": id},
    )).mappings().first()
    if row is None:
        raise HTTPException(status_code=404, detail="Not found")
    await db.commit()
    return dict(row)

@app.get("/tasks/{id}", response_model=TaskOut)
async def get_task(id: str, db: AsyncSession = Depends(get_db)):
    task_id = _parse_task_id(id)
    row = (await db.execute(
        select(Task, TaskResult.result)
        .outerjoin(TaskResult, TaskResult.task_id == Task.id)
        .where(Task.id == task_id)
    )).first()
    if row is None:
        raise HTTPException(status_code=404, detail="Not found")
    task, result = row
    out = TaskOut.model_validate(task)
    out.result = result
    return out

@app.get("/tasks", response_model=TaskListOut)
async def list_tasks(
        task_status: Optional[Literal["queued", "running", "done", "failed"]] = Query(
            None, alias="status"),
        limit: int = Query(50, ge=1, le=1000),
        offset: int = Query(0, ge=0),
        db: AsyncSession = Depends(get_db)
):
    query = select(Task)
    if task_status:
        query = query.where(Task.status == task_status)
    total = await db.scalar(select(func.count()).select_from(query.subquery()))
    result = await db.execute(query.order_by(Task.id).limit(limit).offset(offset))
    return {"items": result.scalars().all(), "total": total}