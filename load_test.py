import argparse
import asyncio
import datetime
import json
import os
import random
import time
from collections import Counter

import aiohttp

BASE_URL = "http://127.0.0.1:8080"
URL_TEMPLATE = BASE_URL + "/dispensary/{}"
URL_CREATE = BASE_URL + "/dispensary"
URL_TASKS = BASE_URL + "/dispensary/{}/tasks"
IDS_FILE = "ids.txt"
POPULATE_COUNT = 100
TIMEOUT = aiohttp.ClientTimeout(total=5.0)
R = 5
NUM_CONNECTIONS = 8 * R
REQUESTS_PER_CONNECTION = 100

async def run_step(target_rps, duration, valid_ids, step_name):
    total_requests = target_rps * duration
    interval = 1.0 / target_rps

    print(f"\n{'=' * 80}")
    print(f"Етап: {step_name} | Задана інтенсивність: {target_rps} RPS | Тривалість: {duration} с")
    print(f"{'=' * 80}")
    print("Секунда | Задано | Відправлено | Досягнуто(2xx) | Не 2xx | Помилки з'єдн. | p50 (ms) | p95 (ms) | p99 (ms)")

    queue = asyncio.Queue()
    stop_event = asyncio.Event()
    results = []

    async def worker():
        while not stop_event.is_set():
            connector = aiohttp.TCPConnector(limit=1)
            async with aiohttp.ClientSession(connector=connector, timeout=TIMEOUT) as session:
                done = 0
                while done < REQUESTS_PER_CONNECTION and not stop_event.is_set():
                    try:
                        expected_start = await asyncio.wait_for(queue.get(), timeout=0.1)
                    except asyncio.TimeoutError:
                        continue

                    record_id = random.choice(valid_ids)
                    actual_start = time.time()
                    status = 0
                    pod = None

                    try:
                        async with session.get(URL_TEMPLATE.format(record_id)) as response:
                            await response.read()
                            status = response.status
                            pod = response.headers.get("X-Pod")
                    except asyncio.TimeoutError:
                        status = 408
                    except Exception:
                        status = 0

                    actual_end = time.time()
                    results.append((expected_start, actual_start, actual_end, status, pod))
                    queue.task_done()
                    done += 1

    workers = [asyncio.create_task(worker()) for _ in range(NUM_CONNECTIONS)]

    base_time = time.time()
    print(f"Початок сходинки (unix, для вікна Prometheus): {base_time:.3f}")

    for i in range(total_requests):
        expected_start = base_time + i * interval
        now = time.time()
        if expected_start > now:
            await asyncio.sleep(expected_start - now)
        queue.put_nowait(expected_start)

    time_to_wait = duration - (time.time() - base_time)
    if time_to_wait > 0:
        await asyncio.sleep(time_to_wait)

    stop_event.set()
    for w in workers:
        w.cancel()
    await asyncio.gather(*workers, return_exceptions=True)

    per_second_stats = {
        i: {"expected": target_rps, "actual_sent": 0, "2xx": 0, "non_2xx": 0, "conn_err": 0, "latencies": []}
        for i in range(duration)
    }
    pods = Counter()

    for res in results:
        expected_start, actual_start, actual_end, status, pod = res
        sec_sent = int(actual_start - base_time)
        sec_completed = int(actual_end - base_time)

        if 0 <= sec_sent < duration:
            per_second_stats[sec_sent]["actual_sent"] += 1

        if 0 <= sec_completed < duration:
            if 200 <= status < 300:
                per_second_stats[sec_completed]["2xx"] += 1
                latency_ms = (actual_end - expected_start) * 1000
                per_second_stats[sec_completed]["latencies"].append(latency_ms)
                if pod and sec_completed >= duration - 20:
                    pods[pod] += 1
            elif status == 0:
                per_second_stats[sec_completed]["conn_err"] += 1
            else:
                per_second_stats[sec_completed]["non_2xx"] += 1

    step_achieved_rps_list = []

    for sec in range(duration):
        st = per_second_stats[sec]
        lats = sorted(st["latencies"])
        p50 = lats[int(len(lats) * 0.50)] if lats else 0
        p95 = lats[int(len(lats) * 0.95)] if lats else 0
        p99 = lats[int(len(lats) * 0.99)] if lats else 0
        print(
            f"{sec + 1:7d} | {st['expected']:6d} | {st['actual_sent']:11d} | {st['2xx']:14d} | {st['non_2xx']:6d} | {st['conn_err']:14d} | {p50:8.1f} | {p95:8.1f} | {p99:8.1f}")

        if step_name != "Прогрів" and sec >= (duration - 20):
            step_achieved_rps_list.append(st['2xx'])

    avg_achieved = sum(step_achieved_rps_list) / len(step_achieved_rps_list) if step_achieved_rps_list else 0
    if step_name != "Прогрів":
        print(
            f"-> Середня досягнута інтенсивність на сходинці (останні 20с): {avg_achieved:.2f} RPS (Поріг 90%: {0.9 * target_rps:.2f} RPS)")
        if pods:
            per_pod_rps = {p: c / 20 for p, c in sorted(pods.items())}
            avg_pod = sum(per_pod_rps.values()) / len(per_pod_rps)
            print("-> RPS по подах (2xx, останні 20с): " +
                  ", ".join(f"{p}: {v:.1f}" for p, v in per_pod_rps.items()) +
                  f" | I = max/середнє = {max(per_pod_rps.values()) / avg_pod:.3f}")

    return avg_achieved

async def run_profile(segments, valid_ids, csv_path=None):
    duration = sum(d for d, _ in segments)
    sec_rate, sec_seg = [], []
    for k, (d, r) in enumerate(segments):
        sec_rate += [r] * d
        sec_seg += [k] * d

    print(f"\n{'=' * 80}")
    print("Профіль: " + ", ".join(f"[{d} с, {r} RPS]" for d, r in segments) + f" | Разом: {duration} с")
    print(f"{'=' * 80}")

    queue = asyncio.Queue()
    stop_event = asyncio.Event()
    results = []

    async def worker():
        while not stop_event.is_set():
            connector = aiohttp.TCPConnector(limit=1)
            async with aiohttp.ClientSession(connector=connector, timeout=TIMEOUT) as session:
                done = 0
                while done < REQUESTS_PER_CONNECTION and not stop_event.is_set():
                    try:
                        expected_start = await asyncio.wait_for(queue.get(), timeout=0.1)
                    except asyncio.TimeoutError:
                        continue
                    record_id = random.choice(valid_ids)
                    actual_start = time.time()
                    status = 0
                    pod = None
                    try:
                        async with session.get(URL_TEMPLATE.format(record_id)) as response:
                            await response.read()
                            status = response.status
                            pod = response.headers.get("X-Pod")
                    except asyncio.TimeoutError:
                        status = 408
                    except Exception:
                        status = 0
                    actual_end = time.time()
                    results.append((expected_start, actual_start, actual_end, status, pod))
                    queue.task_done()
                    done += 1

    workers = [asyncio.create_task(worker()) for _ in range(NUM_CONNECTIONS)]

    base_time = time.time()
    print(f"Початок профілю (unix, для звірки з Prometheus): {base_time:.3f}")

    offset = 0
    for d, r in segments:
        seg_start = base_time + offset
        for i in range(int(r * d)):
            expected_start = seg_start + i / r
            now = time.time()
            if expected_start > now:
                await asyncio.sleep(expected_start - now)
            queue.put_nowait(expected_start)
        offset += d
        wait = base_time + offset - time.time()
        if wait > 0:
            await asyncio.sleep(wait)

    stop_event.set()
    for w in workers:
        w.cancel()
    await asyncio.gather(*workers, return_exceptions=True)

    stats = {i: {"sent": 0, "2xx": 0, "non_2xx": 0, "conn_err": 0, "lat": []} for i in range(duration)}
    pods = {k: Counter() for k in range(len(segments))}
    for expected_start, actual_start, actual_end, status, pod in results:
        ss = int(actual_start - base_time)
        sc = int(actual_end - base_time)
        if 0 <= ss < duration:
            stats[ss]["sent"] += 1
        if 0 <= sc < duration:
            if 200 <= status < 300:
                stats[sc]["2xx"] += 1
                stats[sc]["lat"].append((actual_end - expected_start) * 1000)
                if pod:
                    pods[sec_seg[sc]][pod] += 1
            elif status == 0:
                stats[sc]["conn_err"] += 1
            else:
                stats[sc]["non_2xx"] += 1

    print("Секунда | Відрізок | Задано | Відправлено | Досягнуто(2xx) | Не 2xx | Помилки з'єдн. | p50 (ms) | p95 (ms) | p99 (ms)")
    rows = []
    for sec in range(duration):
        st = stats[sec]
        lats = sorted(st["lat"])
        p50 = lats[int(len(lats) * 0.50)] if lats else 0
        p95 = lats[int(len(lats) * 0.95)] if lats else 0
        p99 = lats[int(len(lats) * 0.99)] if lats else 0
        rows.append((sec + 1, sec_seg[sec] + 1, sec_rate[sec], st["sent"], st["2xx"], st["non_2xx"], st["conn_err"], p50, p95, p99))
        print(f"{sec + 1:7d} | {sec_seg[sec] + 1:8d} | {sec_rate[sec]:6d} | {st['sent']:11d} | {st['2xx']:14d} | "
              f"{st['non_2xx']:6d} | {st['conn_err']:14d} | {p50:8.1f} | {p95:8.1f} | {p99:8.1f}")

    print("\nПідсумок за відрізками (повністю):")
    t0 = 0
    for k, (d, r) in enumerate(segments):
        seg = rows[t0:t0 + d]
        t0 += d
        ach = [x[4] for x in seg]
        p99s = sorted(x[9] for x in seg)
        tail = f"{k + 1}: {d:3d} с, задано {r:5d} RPS | досягнуто середнє {sum(ach) / len(ach):7.2f} (min {min(ach)}, max {max(ach)}) | " \
               f"p99 мед {p99s[len(p99s) // 2]:7.1f} макс {p99s[-1]:7.1f} мс | не-2xx {sum(x[5] for x in seg)} | пом.з'єдн {sum(x[6] for x in seg)}"
        print("  відрізок " + tail)
        if pods[k]:
            tot = sum(pods[k].values())
            print("     частка 2xx по подах: " + ", ".join(f"{p}: {c / tot:.3f}" for p, c in sorted(pods[k].items())))

    if csv_path:
        with open(csv_path, "w", encoding="utf-8") as f:
            f.write("unix_start,sec,segment,expected,sent,ok_2xx,non_2xx,conn_err,p50_ms,p95_ms,p99_ms\n")
            for x in rows:
                f.write(f"{base_time:.3f},{x[0]},{x[1]},{x[2]},{x[3]},{x[4]},{x[5]},{x[6]},{x[7]:.1f},{x[8]:.1f},{x[9]:.1f}\n")
        print(f"CSV збережено: {csv_path}")
    return rows


def build_profile(x1, xr, k):
    """k * X(1) - рівень стрибка за варіантом; стрибок = min(k*X(1), 0.9*X(R))."""
    low = round(0.3 * x1)
    variant_level = k * x1
    cap = 0.9 * xr
    spike = round(min(variant_level, cap))
    print(f"X(1) = {x1}, X(R) = {xr}")
    print(f"0.3*X(1) = {low}; рівень за варіантом {k}*X(1) = {variant_level:.1f}; 0.9*X(R) = {cap:.1f}"
          f" -> рівень стрибка = {spike} ({'за варіантом' if variant_level <= cap else 'обмежено 0.9*X(R)'})")
    return [(30, low), (60, spike), (90, low)]


def silence_winerror_10054(loop, context):
    exc = context.get('exception')
    if isinstance(exc, ConnectionResetError) or (isinstance(exc, OSError) and exc.errno == 10054):
        return
    loop.default_exception_handler(context)


def build_payload(i):
    today = datetime.date.today().isoformat()
    return {
        "patient_code": f"PAT-{i:04d}",
        "accounting_group": f"Group {i % 3 + 1}",
        "registration_date": today,
        "periodicity_months": (i % 24) + 1,
        "last_examination_date": today,
    }


async def populate(count=POPULATE_COUNT, path=IDS_FILE):
    """Створює count записів і зберігає їхні id у файл (колишній populate.py)."""
    sem = asyncio.Semaphore(10)
    async with aiohttp.ClientSession(timeout=TIMEOUT) as session:
        async def one(i):
            async with sem:
                try:
                    async with session.post(URL_CREATE, json=build_payload(i)) as resp:
                        if resp.status == 201:
                            return (await resp.json())["id"]
                        print(f"Помилка створення {i}: {resp.status} - {await resp.text()}")
                except Exception as e:
                    print(f"Помилка створення {i}: {e!r}")
                return None

        ids = [x for x in await asyncio.gather(*(one(i) for i in range(1, count + 1))) if x]
    with open(path, "w") as f:
        for uid in ids:
            f.write(f"{uid}\n")
    print(f"{len(ids)} записів створено, id збережено у {path}")
    return ids


async def ids_are_valid(ids):
    """Перевіряє, що перший і останній записи з ids.txt існують у базі."""
    async with aiohttp.ClientSession(timeout=TIMEOUT) as session:
        for rid in (ids[0], ids[-1]):
            try:
                async with session.get(URL_TEMPLATE.format(rid)) as resp:
                    if resp.status != 200:
                        return False
            except Exception:
                return False
    return True


async def ensure_ids(force=False, path=IDS_FILE):
    """Повертає список id записів; за потреби створює записи (populate)."""
    if not force and os.path.exists(path):
        with open(path) as f:
            ids = [line.strip() for line in f if line.strip()]
        if ids and await ids_are_valid(ids):
            return ids
        print(f"Записи з {path} відсутні в базі, створюю нові.")
    elif not force:
        print(f"Файл {path} не знайдено, створюю записи.")
    return await populate(POPULATE_COUNT, path)


def percentile(sorted_values, q):
    return sorted_values[int(len(sorted_values) * q)] if sorted_values else 0


async def run_create_tasks(record_ids, rate, total, ids_path, csv_path=None):
    """Режим створення задач: POST /dispensary/{id}/tasks з інтенсивністю rate за секунду.

    Надсилає рівно total запитів для випадкових записів зі списку record_ids,
    id створених задач (відповідь 202) записує у ids_path. Модель зʼєднань
    та сама, що в інших режимах: 8*R зʼєднань, нове після 100 запитів.
    """
    interval = 1.0 / rate
    planned = total / rate
    print(f"\n{'=' * 80}")
    print(f"Створення задач: {total} шт. | Задана інтенсивність: {rate:g} за с | Тривалість: {planned:.1f} с")
    print(f"{'=' * 80}")

    queue = asyncio.Queue()
    stop_event = asyncio.Event()
    results = []

    async def worker():
        while not stop_event.is_set():
            connector = aiohttp.TCPConnector(limit=1)
            async with aiohttp.ClientSession(connector=connector, timeout=TIMEOUT) as session:
                done = 0
                while done < REQUESTS_PER_CONNECTION and not stop_event.is_set():
                    try:
                        expected_start = await asyncio.wait_for(queue.get(), timeout=0.1)
                    except asyncio.TimeoutError:
                        continue
                    record_id = random.choice(record_ids)
                    actual_start = time.time()
                    status = 0
                    task_id = None
                    try:
                        async with session.post(URL_TASKS.format(record_id)) as response:
                            body = await response.read()
                            status = response.status
                            if status == 202:
                                task_id = json.loads(body)["id"]
                    except asyncio.TimeoutError:
                        status = 408
                    except Exception:
                        status = 0
                    results.append((expected_start, actual_start, time.time(), status, task_id))
                    done += 1

    workers = [asyncio.create_task(worker()) for _ in range(NUM_CONNECTIONS)]
    base_time = time.time()
    print(f"Початок створення (unix, для вікна Prometheus): {base_time:.3f}")

    for i in range(total):
        expected_start = base_time + i * interval
        now = time.time()
        if expected_start > now:
            await asyncio.sleep(expected_start - now)
        queue.put_nowait(expected_start)

    deadline = time.time() + TIMEOUT.total + 1
    while len(results) < total and time.time() < deadline:
        await asyncio.sleep(0.05)

    stop_event.set()
    for w in workers:
        w.cancel()
    await asyncio.gather(*workers, return_exceptions=True)

    n_sec = max(int(planned + 0.999), int(max((r[2] for r in results), default=base_time) - base_time) + 1)
    stats = {i: {"sent": 0, "ok": 0, "bad": 0, "err": 0, "lat": []} for i in range(n_sec)}
    for expected_start, actual_start, actual_end, status, _ in results:
        ss = int(actual_start - base_time)
        sc = int(actual_end - base_time)
        if 0 <= ss < n_sec:
            stats[ss]["sent"] += 1
        if 0 <= sc < n_sec:
            if status == 202:
                stats[sc]["ok"] += 1
                stats[sc]["lat"].append((actual_end - expected_start) * 1000)
            elif status == 0:
                stats[sc]["err"] += 1
            else:
                stats[sc]["bad"] += 1

    print("Секунда | Задано | Відправлено | Створено(202) | Не 202 | Помилки з'єдн. | p50 (ms) | p95 (ms) | p99 (ms)")
    rows = []
    for sec in range(n_sec):
        st = stats[sec]
        lats = sorted(st["lat"])
        expected = min(rate, max(0.0, total - sec * rate))
        row = (sec + 1, expected, st["sent"], st["ok"], st["bad"], st["err"],
               percentile(lats, 0.50), percentile(lats, 0.95), percentile(lats, 0.99))
        rows.append(row)
        print(f"{row[0]:7d} | {row[1]:6.0f} | {row[2]:11d} | {row[3]:13d} | {row[4]:6d} | {row[5]:14d} | "
              f"{row[6]:8.1f} | {row[7]:8.1f} | {row[8]:8.1f}")

    created = sorted((r for r in results if r[3] == 202), key=lambda r: r[1])
    with open(ids_path, "w") as f:
        for r in created:
            f.write(f"{r[4]}\n")
    non_ok = sum(1 for r in results if r[3] != 202)
    print(f"\nНадіслано {len(results)} з {total}; створено задач (202): {len(created)}; "
          f"інших відповідей і помилок: {non_ok}")
    print(f"Ідентифікатори створених задач збережено у {ids_path}")

    if csv_path:
        with open(csv_path, "w", encoding="utf-8") as f:
            f.write("unix_start,sec,expected,sent,created_202,non_202,conn_err,p50_ms,p95_ms,p99_ms\n")
            for x in rows:
                f.write(f"{base_time:.3f},{x[0]},{x[1]:.0f},{x[2]},{x[3]},{x[4]},{x[5]},"
                        f"{x[6]:.1f},{x[7]:.1f},{x[8]:.1f}\n")
        print(f"CSV збережено: {csv_path}")
    return created


async def main():
    ap = argparse.ArgumentParser(description="Генератор навантаження: записи, сходинки, профіль, створення задач")
    ap.add_argument("--populate", action="store_true",
                    help="створити 100 записів, записати id у ids.txt і вийти")
    ap.add_argument("--tasks", action="store_true",
                    help="режим створення задач POST /dispensary/{id}/tasks (ЛР4)")
    ap.add_argument("--rate", type=float, help="інтенсивність створення задач, за секунду")
    ap.add_argument("--count", type=int, help="кількість задач (інакше rate * duration)")
    ap.add_argument("--duration", type=int, help="тривалість створення задач, с")
    ap.add_argument("--ids-out", default="task_ids.txt", help="файл для id створених задач")
    ap.add_argument("--profile", action="store_true", help="виконати профіль кроку 10 ЛР3 замість ступінчастого прогону")
    ap.add_argument("--x1", type=float, help="X(1) з кроку 7, RPS")
    ap.add_argument("--xr", type=float, help="X(R) з кроку 7, RPS")
    ap.add_argument("--k", type=float, default=2.0, help="множник рівня за варіантом (варіант 17: 2 · X(1))")
    ap.add_argument("--csv", default=None, help="CSV з посекундними даними (профіль: profile_run.csv)")
    ap.add_argument("--no-warmup", action="store_true", help="без прогріву 100 RPS (для прогону з HPA)")
    args = ap.parse_args()

    loop = asyncio.get_running_loop()
    loop.set_exception_handler(silence_winerror_10054)

    if args.populate:
        await populate()
        return

    valid_ids = await ensure_ids()
    if not valid_ids:
        print("Не вдалося отримати id записів. Чи запущено сервіс на", BASE_URL, "?")
        return

    if args.tasks:
        if not args.rate or not (args.count or args.duration):
            print("Для --tasks потрібні --rate і --count або --duration.")
            return
        total = args.count if args.count else int(round(args.rate * args.duration))
        await run_create_tasks(valid_ids, args.rate, total, args.ids_out, args.csv)
        await asyncio.sleep(0.250)
        return

    if not (args.profile and args.no_warmup):
        await run_step(target_rps=100, duration=10, valid_ids=valid_ids, step_name="Прогрів")

    if args.profile:
        if not args.x1 or not args.xr:
            print("Для --profile потрібні --x1 і --xr (значення з кроку 7).")
            return
        if not args.no_warmup:
            await asyncio.sleep(5)
        await run_profile(build_profile(args.x1, args.xr, args.k), valid_ids, args.csv or "profile_run.csv")
        await asyncio.sleep(0.250)
        return

    current_rps = 200
    consecutive_fails = 0

    while True:
        avg_achieved = await run_step(
            target_rps=current_rps,
            duration=30,
            valid_ids=valid_ids,
            step_name=f"Сходинка {current_rps} RPS"
        )

        if avg_achieved < 0.9 * current_rps:
            consecutive_fails += 1
            print(f"[!] УВАГА: Сервер не справляється (Спроба {consecutive_fails}/2).")
        else:
            consecutive_fails = 0

        if consecutive_fails >= 2:
            print("\n[!] ТЕСТ ЗУПИНЕНО: На двох сходинках поспіль досягнута інтенсивність нижча за 0.9 від заданої.")
            break

        current_rps += 200

    await asyncio.sleep(0.250)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nТест перервано користувачем.")