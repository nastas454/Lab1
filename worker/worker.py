import asyncio
import json
import logging
import math
import os
import random
import signal
import socket
import sys
import time

import aiohttp
import asyncpg
from prometheus_client import Counter, Gauge, Histogram, start_http_server

DB_HOST = os.getenv("DB_HOST", "db")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")
DB_NAME = os.getenv("DB_NAME", "dispensary_db")

WEB_URL = os.getenv("WEB_URL", "http://web:8080").rstrip("/")
WORKER_ID = os.getenv("WORKER_ID", socket.gethostname())
LEASE_SECONDS = float(os.getenv("LEASE_SECONDS", "15"))
HEARTBEAT_INTERVAL = LEASE_SECONDS / 3
REAP_INTERVAL = float(os.getenv("REAP_INTERVAL_S", "1"))
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL_MS", "50")) / 1000
FAIL_RATE = float(os.getenv("FAIL_RATE", "0"))
Q_LO = float(os.getenv("QUANTILE_LO", "0.05"))
Q_HI = float(os.getenv("QUANTILE_HI", "0.95"))
SLICE_SIZE = int(os.getenv("SLICE_SIZE", "256"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))
SHUTDOWN_TIMEOUT = float(os.getenv("SHUTDOWN_TIMEOUT_S", "25"))
CLAIM_MODE = os.getenv("CLAIM_MODE", "skip_locked")

logging.basicConfig(stream=sys.stdout, level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("worker")

TASKS_TOTAL = Counter("worker_tasks_total", "Tasks handled by the worker", ["result"])
CLAIMS_TOTAL = Counter("worker_claims_total", "Claim attempts", ["result"])
TASK_DURATION = Histogram(
    "worker_task_duration_seconds", "Duration of a task step", ["step"],
    buckets=[0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10])
TASKS_IN_FLIGHT = Gauge("worker_tasks_in_flight", "Tasks being processed now")
for _r in ("done", "failed", "lost"):
    TASKS_TOTAL.labels(_r)
for _r in ("task", "empty"):
    CLAIMS_TOTAL.labels(_r)
for _s in ("claim", "fetch", "process", "store"):
    TASK_DURATION.labels(_s)

CLAIM_SQL_TEMPLATE = """
UPDATE tasks SET status = 'running', worker_id = $1, token = token + 1,
       lease_until = now() + make_interval(secs => $2::double precision),
       attempts = attempts + 1, started_at = now()
WHERE id = (SELECT id FROM tasks WHERE status = 'queued'
            ORDER BY created_at LIMIT 1 {lock})
RETURNING id, record_id, seed, token, attempts
"""
CLAIM_SQL = CLAIM_SQL_TEMPLATE.format(lock="FOR UPDATE SKIP LOCKED")
CLAIM_SQL_FOR_UPDATE = CLAIM_SQL_TEMPLATE.format(lock="FOR UPDATE")

PR_CANDIDATE_SQL = """
SELECT t.id, t.record_id FROM tasks t
WHERE t.status = 'queued'
  AND NOT EXISTS (SELECT 1 FROM tasks r WHERE r.record_id = t.record_id AND r.status = 'running')
ORDER BY t.created_at LIMIT 1 FOR UPDATE SKIP LOCKED
"""
PR_LOCK_SQL = "SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))"
PR_CLAIM_SQL = """
UPDATE tasks SET status = 'running', worker_id = $1, token = token + 1,
       lease_until = now() + make_interval(secs => $2::double precision),
       attempts = attempts + 1, started_at = now()
WHERE id = $3 AND status = 'queued'
  AND NOT EXISTS (SELECT 1 FROM tasks r WHERE r.record_id = $4 AND r.status = 'running')
RETURNING id, record_id, seed, token, attempts
"""

NAIVE_SELECT_SQL = ("SELECT id FROM tasks WHERE status = 'queued' "
                    "ORDER BY created_at LIMIT 1")
NAIVE_UPDATE_SQL = """
UPDATE tasks SET status = 'running', worker_id = $1, token = token + 1,
       lease_until = now() + make_interval(secs => $2::double precision),
       attempts = attempts + 1, started_at = now()
WHERE id = $3
RETURNING id, record_id, seed, token, attempts
"""
NAIVE_FINISH_SQL = "UPDATE tasks SET status = 'done', finished_at = now() WHERE id = $1"
NAIVE_RESULT_SQL = ("INSERT INTO task_results (task_id, token, worker_id, result) "
                    "VALUES ($1, $2, $3, $4::jsonb)")

FINISH_SQL = ("UPDATE tasks SET status = 'done', finished_at = now() "
              "WHERE id = $1 AND token = $2")

RESULT_SQL = ("INSERT INTO task_results (task_id, token, worker_id, result) "
              "VALUES ($1, $2, $3, $4::jsonb) ON CONFLICT (task_id) DO NOTHING")

HEARTBEAT_SQL = """
UPDATE tasks SET lease_until = now() + make_interval(secs => $1::double precision)
WHERE id = $2 AND token = $3
"""

REQUEUE_SQL = """
UPDATE tasks
SET status = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
    worker_id = NULL,
    finished_at = CASE WHEN attempts >= max_attempts THEN now() ELSE finished_at END
WHERE status = 'running' AND lease_until < now()
RETURNING id, status, attempts, token
"""

RELEASE_SQL = ("UPDATE tasks SET status = 'queued', worker_id = NULL "
               "WHERE id = $1 AND token = $2 AND status = 'running'")

DB_LOST = False

def note_db_error(where, e):
    global DB_LOST
    if not DB_LOST:
        log.warning("з'єднання з базою втрачено (%s): %r", where, e)
    DB_LOST = True

def note_db_ok(where):
    global DB_LOST
    if DB_LOST:
        DB_LOST = False
        log.warning("з'єднання з базою відновлено, перепідключення пулу (%s)", where)

def process(seed: int) -> dict:
    n = SLICE_SIZE * SLICE_SIZE
    pix = [0] * n
    hist = [0] * 4096

    x = seed
    for i in range(n):
        x = (1103515245 * x + 12345) & 0x7FFFFFFF
        p = x >> 19
        pix[i] = p
        hist[p] += 1

    lo_target = Q_LO * n
    hi_target = Q_HI * n
    cum = 0
    p_lo = -1
    p_hi = 4095
    for v in range(4096):
        cum += hist[v]
        if p_lo < 0 and cum >= lo_target:
            p_lo = v
        if cum >= hi_target:
            p_hi = v
            break

    span = p_hi - p_lo
    removed = 0
    cnt = 0
    s = 0
    ss = 0
    for p in pix:
        if p < p_lo or p > p_hi:
            removed += 1
            continue
        v = (8190 * (p - p_lo) + span) // (2 * span) if span else 0
        cnt += 1
        s += v
        ss += v * v

    if cnt:
        mean = s / cnt
        var = (ss * cnt - s * s) / (cnt * cnt)
        std = math.sqrt(var) if var > 0 else 0.0
    else:
        mean = std = 0.0
    return {"p_lo": p_lo, "p_hi": p_hi, "removed": removed,
            "mean": round(mean, 6), "std": round(std, 6)}

async def claim_per_record(pool):
    async with pool.acquire() as conn:
        async with conn.transaction():
            cand = await conn.fetchrow(PR_CANDIDATE_SQL)
            if cand is None:
                return None
            await conn.execute(PR_LOCK_SQL, str(cand["record_id"]))
            return await conn.fetchrow(PR_CLAIM_SQL, WORKER_ID, LEASE_SECONDS,
                                       cand["id"], cand["record_id"])

async def claim(pool):
    if CLAIM_MODE == "per_record":
        return await claim_per_record(pool)
    if CLAIM_MODE == "naive":
        row = await pool.fetchrow(NAIVE_SELECT_SQL)
        if row is None:
            return None
        return await pool.fetchrow(NAIVE_UPDATE_SQL, WORKER_ID, LEASE_SECONDS, row["id"])
    sql = CLAIM_SQL_FOR_UPDATE if CLAIM_MODE == "for_update" else CLAIM_SQL
    return await pool.fetchrow(sql, WORKER_ID, LEASE_SECONDS)


async def fetch_record(session, record_id):
    async with session.get(f"{WEB_URL}/dispensary/{record_id}") as resp:
        body = await resp.read()
        if resp.status != 200:
            raise RuntimeError(f"web returned {resp.status} for record {record_id}")
        return json.loads(body)

async def store_result(pool, task_id, token, result) -> bool:
    async with pool.acquire() as conn:
        async with conn.transaction():
            if CLAIM_MODE == "naive":
                await conn.execute(NAIVE_FINISH_SQL, task_id)
                await conn.execute(NAIVE_RESULT_SQL, task_id, token, WORKER_ID,
                                   json.dumps(result))
                return True
            status = await conn.execute(FINISH_SQL, task_id, token)
            if status == "UPDATE 0":
                return False
            await conn.execute(RESULT_SQL, task_id, token, WORKER_ID, json.dumps(result))
            return True


async def heartbeat(pool, task_id, token):
    while True:
        await asyncio.sleep(HEARTBEAT_INTERVAL)
        try:
            status = await pool.execute(HEARTBEAT_SQL, LEASE_SECONDS, task_id, token)
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as e:
            log.warning("heartbeat task=%d token=%d: помилка бази: %r", task_id, token, e)
            note_db_error("heartbeat", e)
            continue
        note_db_ok("heartbeat")
        if status == "UPDATE 0":
            log.warning("task=%d token=%d: UPDATE affected rows=0 (heartbeat), "
                        "задачу втрачено", task_id, token)
            return


async def requeue_expired(pool):
    rows = await pool.fetch(REQUEUE_SQL)
    for r in rows:
        log.warning("lease спливла: task=%d token=%d attempts=%d -> %s",
                    r["id"], r["token"], r["attempts"], r["status"])

async def handle(task, pool, session):
    task_id, token = task["id"], task["token"]
    loop = asyncio.get_running_loop()
    TASKS_IN_FLIGHT.inc()
    hb = None
    if CLAIM_MODE != "naive":
        hb = asyncio.create_task(heartbeat(pool, task_id, token))
    try:
        t = time.perf_counter()
        await fetch_record(session, task["record_id"])
        t_fetch = time.perf_counter() - t
        TASK_DURATION.labels("fetch").observe(t_fetch)

        t = time.perf_counter()
        result = await loop.run_in_executor(None, process, task["seed"])
        t_proc = time.perf_counter() - t
        TASK_DURATION.labels("process").observe(t_proc)
        if FAIL_RATE > 0 and random.random() < FAIL_RATE:
            log.error("FAIL_RATE: task=%d token=%d, аварійне завершення", task_id, token)
            os._exit(1)

        t = time.perf_counter()
        ok = await store_result(pool, task_id, token, result)
        t_store = time.perf_counter() - t
        TASK_DURATION.labels("store").observe(t_store)

        note_db_ok("запис результату task=%d" % task_id)
        outcome = "done" if ok else "lost"
        TASKS_TOTAL.labels(outcome).inc()
        if ok:
            log.info("task=%d token=%d attempts=%d status=done fetch=%.1fms "
                     "process=%.1fms store=%.1fms", task_id, token, task["attempts"],
                     t_fetch * 1000, t_proc * 1000, t_store * 1000)
        else:
            log.warning("task=%d token=%d: UPDATE affected rows=0 (finish), "
                        "задачу втрачено, результат не записано", task_id, token)
    except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as e:
        TASKS_TOTAL.labels("failed").inc()
        log.error("task=%d token=%d: помилка бази/мережі: %r", task_id, token, e)
        note_db_error("task=%d" % task_id, e)
    except Exception as e:
        TASKS_TOTAL.labels("failed").inc()
        log.error("task=%d token=%d: помилка обробки: %r", task_id, token, e)
    finally:
        if hb is not None:
            hb.cancel()
            await asyncio.gather(hb, return_exceptions=True)
        TASKS_IN_FLIGHT.dec()


async def run_until_stop(task, pool, session, stop: asyncio.Event) -> bool:
    job = asyncio.create_task(handle(task, pool, session))
    stopping = asyncio.create_task(stop.wait())
    await asyncio.wait({job, stopping}, return_when=asyncio.FIRST_COMPLETED)
    stopping.cancel()
    in_flight_at_term = not job.done()
    if in_flight_at_term:
        log.info("SIGTERM: завершую task=%d (не довше %.1f с)", task["id"], SHUTDOWN_TIMEOUT)
        await asyncio.wait({job}, timeout=SHUTDOWN_TIMEOUT)
    if job.done():
        await job
        if in_flight_at_term:
            log.info("task=%d token=%d finished during shutdown", task["id"], task["token"])
        return False
    job.cancel()
    await asyncio.gather(job, return_exceptions=True)
    try:
        status = await pool.execute(RELEASE_SQL, task["id"], task["token"])
        log.warning("task=%d token=%d returned to queue on shutdown (%s)",
                    task["id"], task["token"], status)
    except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as e:
        log.error("task=%d: не вдалося повернути в чергу: %r", task["id"], e)
    return True


async def sleep_or_stop(stop: asyncio.Event, seconds: float):
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        pass


async def on_new_connection(conn):
    pid = await conn.fetchval("SELECT pg_backend_pid()")
    log.info("з'єднання з базою відкрито, перепідключення пулу: pid=%d", pid)


async def connect_pool(stop: asyncio.Event):
    while not stop.is_set():
        try:
            return await asyncpg.create_pool(
                host=DB_HOST, port=DB_PORT, user=DB_USER, password=DB_PASSWORD,
                database=DB_NAME, min_size=1, max_size=3, command_timeout=10,
                server_settings={"application_name": WORKER_ID},
                init=on_new_connection)
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as e:
            log.warning("база недоступна: %r, повтор через 2 с", e)
            await sleep_or_stop(stop, 2.0)
    return None


async def main():
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    def on_stop():
        if not stop.is_set():
            log.info("SIGTERM received: припиняю захоплення нових задач, "
                     "SHUTDOWN_TIMEOUT=%.1f с", SHUTDOWN_TIMEOUT)
            stop.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, on_stop)

    start_http_server(METRICS_PORT)
    log.info("worker %s: T_poll=%.0f мс, L=%.0f с, FAIL_RATE=%.2f, q=[%.2f; %.2f], "
             "захоплення=%s, метрики на :%d", WORKER_ID, POLL_INTERVAL * 1000,
             LEASE_SECONDS, FAIL_RATE, Q_LO, Q_HI, CLAIM_MODE, METRICS_PORT)

    pool = await connect_pool(stop)
    if pool is None:
        return
    timeout = aiohttp.ClientTimeout(total=10)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        last_reap = 0.0
        interrupted = False
        while not stop.is_set():
            try:
                if CLAIM_MODE != "naive" and time.monotonic() - last_reap >= REAP_INTERVAL:
                    last_reap = time.monotonic()
                    await requeue_expired(pool)
                t = time.perf_counter()
                task = await claim(pool)
                TASK_DURATION.labels("claim").observe(time.perf_counter() - t)
            except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as e:
                log.warning("помилка захоплення: %r", e)
                note_db_error("захоплення", e)
                await sleep_or_stop(stop, 1.0)
                continue
            note_db_ok("захоплення")

            if task is None:
                CLAIMS_TOTAL.labels("empty").inc()
                await sleep_or_stop(stop, POLL_INTERVAL)
                continue

            CLAIMS_TOTAL.labels("task").inc()
            interrupted = await run_until_stop(task, pool, session, stop)

    await pool.close()
    log.info("worker %s: зупинено, вихід з кодом 0 (задачу повернуто в чергу: %s)",
             WORKER_ID, "так" if interrupted else "ні")
    if interrupted:
        logging.shutdown()
        os._exit(0)


if __name__ == "__main__":
    asyncio.run(main())