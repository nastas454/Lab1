import argparse
import json
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--rate", type=float, default=44.51, help="інтенсивність, задач/с (0,7*X(R))")
ap.add_argument("--duration", type=float, default=300, help="тривалість генерації, с")
ap.add_argument("--kill-at", type=float, default=150, help="момент сценарію Ф2, с від початку генерації")
ap.add_argument("--fail-rate", type=float, default=0.15, help="f")
ap.add_argument("--xr", type=float, default=63.58, help="X(R) без падінь з кроку 6, задач/с")
ap.add_argument("--replicas", type=int, default=5, help="R")
ap.add_argument("--find-timeout", type=float, default=120, help="скільки шукати живого воркера із задачею, с")
ap.add_argument("--drain-timeout", type=float, default=60, help="скільки чекати порожню чергу після генерації, с")
ap.add_argument("--keep-fail-rate", action="store_true", help="не повертати FAIL_RATE = 0 наприкінці")
ap.add_argument("--web-url", default="http://localhost:8080")
ap.add_argument("--resource", default="dispensary")
ap.add_argument("--records", type=int, default=100)
ap.add_argument("--namespace", "-n", default=None)
ap.add_argument("--deployment", default="worker")
ap.add_argument("--label", default="app=worker")
ap.add_argument("--db-pod", default=None)
ap.add_argument("--db-user", default="postgres")
ap.add_argument("--db-name", default="dispensary_db")
ap.add_argument("--tag", default="main")
args = ap.parse_args()

K = ["kubectl"] + (["-n", args.namespace] if args.namespace else [])
OUT = Path(f"step9_{args.tag}")
(OUT / "logs").mkdir(parents=True, exist_ok=True)
F = args.fail_rate


def say(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def sh(cmd, check=True, timeout=None):
    r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} -> код {r.returncode}: {r.stderr.strip()}")
    return r.stdout

def find_db_pod():
    if args.db_pod:
        return args.db_pod
    names = sh(K + ["get", "pods", "--field-selector=status.phase=Running",
                    "-o", "jsonpath={.items[*].metadata.name}"]).split()
    for n in names:
        if re.match(r"^(db|postgres|postgresql|pg)([-\w]*)$", n) and "migrate" not in n:
            return n
    sys.exit(f"Не знайдено под бази серед {names}; вкажіть --db-pod")


DB_POD = find_db_pod()


def q(sql):
    out = sh(K + ["exec", DB_POD, "--", "psql", "-U", args.db_user, "-d", args.db_name,
                  "-At", "-F", "|", "-c", sql])
    return [ln.split("|") for ln in out.strip().splitlines() if ln]


def q1(sql):
    rows = q(sql)
    return rows[0][0] if rows else None

def current_pods():
    return sh(K + ["get", "pods", "-l", args.label, "-o", "jsonpath={.items[*].metadata.name}"]).split()

def rollout_wait():
    sh(K + ["rollout", "status", f"deployment/{args.deployment}", "--timeout=240s"])

def prepare():
    say(f"под бази: {DB_POD}")
    sh(K + ["scale", f"deployment/{args.deployment}", f"--replicas={args.replicas}"])
    sh(K + ["set", "env", f"deployment/{args.deployment}", f"FAIL_RATE={F:g}"])
    rollout_wait()
    time.sleep(6)
    pods = current_pods()
    if len(pods) != args.replicas:
        sys.exit(f"очікувалось {args.replicas} подів, є {len(pods)}: {pods}")
    say(f"FAIL_RATE={F:g}, поди (RESTARTS = 0): {pods}")
    named = int(q1("SELECT count(DISTINCT application_name) FROM pg_stat_activity "
                   "WHERE application_name LIKE 'worker-%'") or 0)
    if named < 1:
        sys.exit("У pg_stat_activity немає сесій з application_name = ім'я пода воркера.\n"
                 "Перебудуйте образ воркера з worker.py кроку 9 і розгорніть його (kubectl set image).")
    say(f"сесій бази з application_name воркера: {named} різних")
    q("TRUNCATE task_results, tasks RESTART IDENTITY CASCADE")
    say("таблиці tasks і task_results очищено")
    base = int(q1("SELECT coalesce(max(id),0) FROM tasks") or 0)
    ids = [r[0] for r in q(f"SELECT id FROM {args.resource} ORDER BY id LIMIT {args.records}")]
    if not ids:
        sys.exit(f"у таблиці {args.resource} немає записів")
    try:
        urllib.request.urlopen(f"{args.web_url}/tasks?limit=1", timeout=5).read()
    except Exception as e:
        sys.exit(f"сервіс web недоступний за {args.web_url}: {e}\n"
                 f"Запустіть: kubectl port-forward svc/web 8080:8000 (або вкажіть --web-url)")
    return pods, base, ids

class Generator(threading.Thread):
    def __init__(self, ids):
        super().__init__(daemon=True)
        self.ids, self.codes, self.t_start, self.t_end = ids, {}, None, None
        self.lock = threading.Lock()

    def post(self, rid):
        req = urllib.request.Request(f"{args.web_url}/{args.resource}/{rid}/tasks", data=b"", method="POST")
        try:
            code = urllib.request.urlopen(req, timeout=10).status
        except urllib.error.HTTPError as e:
            code = e.code
        except Exception:
            code = 0
        with self.lock:
            self.codes[code] = self.codes.get(code, 0) + 1

    def run(self):
        n = int(args.rate * args.duration)
        pool = ThreadPoolExecutor(max_workers=24)
        self.t_start = time.time()
        t0 = time.monotonic()
        for k in range(n):
            delay = t0 + k / args.rate - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            pool.submit(self.post, self.ids[k % len(self.ids)])
        pool.shutdown(wait=True)
        self.t_end = time.time()

class Monitor(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.rows, self.stop_evt = [], threading.Event()

    def run(self):
        while not self.stop_evt.is_set():
            t = time.time()
            try:
                r = q("SELECT count(*) FILTER (WHERE status='queued'), "
                      "count(*) FILTER (WHERE status='running'), "
                      "count(*) FILTER (WHERE status='done'), "
                      "count(*) FILTER (WHERE status='failed') FROM tasks")[0]
                self.rows.append((t, *map(int, r)))
            except Exception:
                pass
            self.stop_evt.wait(max(0.0, 1.0 - (time.time() - t)))


class Restarts(threading.Thread):
    """Кожні 5 с: сумарна кількість перезапусків контейнерів воркера."""
    def __init__(self):
        super().__init__(daemon=True)
        self.rows, self.stop_evt = [], threading.Event()

    def run(self):
        while not self.stop_evt.is_set():
            t = time.time()
            try:
                items = json.loads(sh(K + ["get", "pods", "-l", args.label, "-o", "json"]))["items"]
                total = sum(cs.get("restartCount", 0) for it in items
                            for cs in it.get("status", {}).get("containerStatuses", []))
                self.rows.append((t, total))
            except Exception:
                pass
            self.stop_evt.wait(max(0.0, 5.0 - (time.time() - t)))


class PodLog(threading.Thread):
    """Збирає журнал пода і перепідключається після кожного падіння контейнера."""
    def __init__(self, pod):
        super().__init__(daemon=True)
        self.pod, self.path = pod, OUT / "logs" / f"{pod}.log"
        self.stop_evt, self.proc = threading.Event(), None

    def run(self):
        last = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        recent = deque(maxlen=200)
        with open(self.path, "w", encoding="utf-8") as f:
            while not self.stop_evt.is_set():
                cmd = K + ["logs", "-f", "--timestamps", "--since-time", last, self.pod]
                try:
                    self.proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                                 text=True, encoding="utf-8", errors="replace")
                    for line in self.proc.stdout:
                        line = line.rstrip("\n")
                        if line in recent:
                            continue
                        recent.append(line)
                        f.write(line + "\n")
                        f.flush()
                        m = re.match(r"^(\S+Z) ", line)
                        if m:
                            last = m.group(1)
                    self.proc.wait()
                except Exception:
                    pass
                self.stop_evt.wait(0.4)

    def stop(self):
        self.stop_evt.set()
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()

KILL_SQL = """
WITH t AS (
  SELECT id, worker_id, token, attempts FROM tasks
  WHERE status = 'running' AND lease_until > now() AND id > {base}
  ORDER BY random() LIMIT 1)
SELECT t.id, t.worker_id, t.token, t.attempts, a.pid,
       pg_terminate_backend(a.pid), extract(epoch FROM clock_timestamp())
FROM t JOIN pg_stat_activity a ON a.application_name = t.worker_id AND a.pid <> pg_backend_pid()
"""


def scenario_f2(base):
    deadline = time.time() + args.find_timeout
    while time.time() < deadline:
        rows = q(KILL_SQL.format(base=base))
        if rows:
            return rows
        time.sleep(0.3)
    return []

def ts(line):
    m = re.match(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+)Z", line)
    if not m:
        return None
    return datetime.fromisoformat(m.group(1)[:26]).replace(tzinfo=timezone.utc)


def count_in_logs(pods, pattern):
    n = 0
    for pod in pods:
        f = OUT / "logs" / f"{pod}.log"
        if f.exists():
            n += sum(1 for ln in f.read_text(encoding="utf-8", errors="replace").splitlines() if pattern in ln)
    return n


def f2_log_window(worker, task_id, epoch, before=2.0, after=30.0):
    f = OUT / "logs" / f"{worker}.log"
    if not f.exists():
        return []
    key = re.compile(r"з'єднання|перепідключ|помилка|lease|FAIL_RATE|affected rows|task=%s\b" % task_id)
    res = []
    for ln in f.read_text(encoding="utf-8", errors="replace").splitlines():
        t = ts(ln)
        if t and epoch - before <= t.timestamp() <= epoch + after and key.search(ln):
            res.append(ln)
    return res


def make_chart(rows, restarts, t0, t_kill, path):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        say("matplotlib не встановлено: графік пропущено (дані в timeseries.csv)")
        return
    t = [r[0] - t0 for r in rows]
    done = [r[3] for r in rows]
    thr = [0] + [done[i] - done[i - 1] for i in range(1, len(done))]
    fig, axs = plt.subplots(3, 1, figsize=(10, 9), sharex=True)
    axs[0].plot(t, [r[1] for r in rows], label="tasks_queued")
    axs[0].plot(t, [r[2] for r in rows], label="tasks_running")
    axs[0].set_ylabel("кількість задач")
    axs[1].plot(t, thr, color="tab:green", label="завершено за секунду")
    axs[1].set_ylabel("задач/с")
    axs[2].step([r[0] - t0 for r in restarts], [r[1] for r in restarts], where="post",
                color="tab:red", label="сумарні перезапуски (RESTARTS)")
    axs[2].set_ylabel("перезапуски")
    axs[2].set_xlabel("час від початку генерації, с")
    for ax in axs:
        if t_kill is not None:
            ax.axvline(t_kill - t0, color="black", ls="--", label="Ф2: pg_terminate_backend")
        ax.legend(loc="upper left")
    axs[0].set_title(f"Крок 9: FAIL_RATE = {F:g}, {args.rate:g} задач/с, сценарій Ф2")
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    say(f"графік: {path}")

def main():
    pods, base, ids = prepare()

    logs = [PodLog(p) for p in pods]
    for l in logs:
        l.start()
    mon, rst = Monitor(), Restarts()
    mon.start()
    rst.start()
    time.sleep(2)

    gen = Generator(ids)
    say(f"генерація: {args.rate:g} задач/с, {args.duration:g} с (~{int(args.rate * args.duration)} задач), "
        f"Ф2 на {args.kill_at:g} с")
    gen.start()
    while gen.t_start is None:
        time.sleep(0.05)
    t0 = gen.t_start

    time.sleep(max(0.0, args.kill_at - (time.time() - t0)))
    say("Ф2: шукаю воркера із задачею в обробці і завершую його сесії бази...")
    kill_rows = scenario_f2(base)
    t_kill = float(kill_rows[0][6]) if kill_rows else None
    if kill_rows:
        say(f"Ф2: воркер {kill_rows[0][1]}, задача {kill_rows[0][0]} (token={kill_rows[0][2]}, "
            f"attempts={kill_rows[0][3]}), завершено сесій: {len(kill_rows)}")
    else:
        say("Ф2: не знайшов живого воркера із задачею за відведений час (див. --find-timeout)")

    gen.join()
    say(f"генерацію завершено, відповіді POST: {gen.codes}")
    say(f"чекаю на порожню чергу (не довше {args.drain_timeout:g} с)...")
    t_wait = time.time()
    drained = False
    while time.time() - t_wait < args.drain_timeout:
        if mon.rows and mon.rows[-1][1] == 0 and mon.rows[-1][2] == 0:
            drained = True
            break
        time.sleep(1)
    time.sleep(3)

    pods_txt = sh(K + ["get", "pods", "-l", args.label, "-o", "wide"])
    (OUT / "pods.txt").write_text(pods_txt, encoding="utf-8")
    items = json.loads(sh(K + ["get", "pods", "-l", args.label, "-o", "json"]))["items"]
    restarts_by_pod = {it["metadata"]["name"]: sum(cs.get("restartCount", 0)
                       for cs in it.get("status", {}).get("containerStatuses", [])) for it in items}
    total_restarts = sum(restarts_by_pod.values())
    mon.stop_evt.set()
    rst.stop_evt.set()
    mon.join(timeout=5)
    rst.join(timeout=8)
    for l in logs:
        l.stop()
    time.sleep(1)

    rows = mon.rows
    created = int(q1(f"SELECT count(*) FROM tasks WHERE id > {base}"))
    by_status = {r[0]: int(r[1]) for r in q(f"SELECT status, count(*) FROM tasks WHERE id > {base} GROUP BY status")}
    dist = q(f"SELECT attempts, status, count(*) FROM tasks WHERE id > {base} GROUP BY attempts, status "
             f"ORDER BY attempts, status")
    claimed = int(q1(f"SELECT count(*) FROM tasks WHERE id > {base} AND attempts >= 1"))
    retried = int(q1(f"SELECT count(*) FROM tasks WHERE id > {base} AND attempts > 1"))
    finished = by_status.get("done", 0) + by_status.get("failed", 0)
    retried_fin = int(q1(f"SELECT count(*) FROM tasks WHERE id > {base} AND attempts > 1 "
                         f"AND status IN ('done','failed')"))
    failed = by_status.get("failed", 0)
    avg_att = q1(f"SELECT round(avg(attempts)::numeric, 3) FROM tasks WHERE id > {base} AND status = 'done'")
    results = int(q1(f"SELECT count(*) FROM task_results WHERE task_id > {base}"))
    multi = int(q1(f"SELECT count(*) FROM (SELECT task_id FROM task_results WHERE task_id > {base} "
                   f"GROUP BY task_id HAVING count(*) > 1) s"))

    done_at_end = next((r[3] for r in rows if gen.t_end and r[0] >= gen.t_end), rows[-1][3] if rows else 0)
    X_gen = done_at_end / (gen.t_end - gen.t_start)
    X_all = by_status.get("done", 0) / (rows[-1][0] - t0) if rows else float("nan")
    max_q = max((r[1] for r in rows), default=0)
    q_end = rows[-1][1] if rows else 0

    crashes = count_in_logs(pods, "FAIL_RATE: task=")
    db_err = count_in_logs(pods, "помилка бази/мережі")
    lease_ret = count_in_logs(pods, "lease спливла")
    lost = count_in_logs(pods, "affected rows=0")

    # Ф2
    f2 = None
    if kill_rows:
        tid, worker = int(kill_rows[0][0]), kill_rows[0][1]
        fin = q(f"SELECT status, attempts, token, coalesce(worker_id,'-') FROM tasks WHERE id = {tid}")[0]
        nres = int(q1(f"SELECT count(*) FROM task_results WHERE task_id = {tid}"))
        win = f2_log_window(worker, tid, t_kill)
        (OUT / "f2_worker_log.txt").write_text("\n".join(win), encoding="utf-8")
        f2 = dict(tid=tid, worker=worker, token0=kill_rows[0][2], att0=kill_rows[0][3],
                  pids=[r[4] for r in kill_rows], fin=fin, nres=nres, win=win)

    with open(OUT / "timeseries.csv", "w", encoding="utf-8") as fcsv:
        fcsv.write("t_s,queued,running,done,failed,done_per_s,restarts\n")
        for i, r in enumerate(rows):
            d = r[3] - rows[i - 1][3] if i else 0
            rs = max((x[1] for x in rst.rows if x[0] <= r[0]), default=0)
            fcsv.write(f"{r[0] - t0:.1f},{r[1]},{r[2]},{r[3]},{r[4]},{d},{rs}\n")
    make_chart(rows, rst.rows, t0, t_kill, OUT / "chart.png")

    pct = lambda a, b: (100 * a / b) if b else float("nan")
    L = []
    A = L.append
    A(f"# Крок 9: FAIL_RATE = {F:g}, сценарій Ф2 ({args.tag})")
    A(f"- Інтенсивність {args.rate:g} задач/с, генерація {args.duration:g} с, Ф2 на {args.kill_at:g} с")
    A(f"- Створено задач: {created} (відповіді POST: {gen.codes}); статуси: {by_status}")
    A(f"- Черга після очікування: {q_end} у queued; максимум за прогін {max_q}; спорожніла: {'так' if drained else 'НІ'}")
    A("")
    A("## Перезапуски контейнерів (kubectl get pods)")
    A("```")
    A(pods_txt.strip())
    A("```")
    A(f"- Сумарно RESTARTS: {total_restarts} ({', '.join(f'{k.split('-')[-1]}={v}' for k, v in restarts_by_pod.items())})")
    A(f"- Падінь за журналами (рядки 'FAIL_RATE: task='): {crashes}")
    A("")
    A("## Розподіл задач за attempts")
    A("| attempts | status | кількість |")
    A("| --- | --- | --- |")
    for r in dist:
        A(f"| {r[0]} | {r[1]} | {r[2]} |")
    A("")
    A(f"- Захоплених задач (attempts >= 1): {claimed}; завершених (done + failed): {finished}")
    A(f"- Частка attempts > 1: {pct(retried, claimed):.1f}% серед захоплених ({retried}/{claimed}), "
      f"{pct(retried_fin, finished):.1f}% серед завершених; очікувана f = {100 * F:.1f}%")
    A(f"- Частка failed: {pct(failed, claimed):.2f}% серед захоплених ({failed}/{claimed}); "
      f"очікувана f^3 = {100 * F ** 3:.3f}%")
    A(f"- Середнє attempts завершених done: {avg_att}; очікуване 1 / (1 - f) = {1 / (1 - F):.3f}")
    A(f"- Задач з більше ніж одним результатом: {multi} (рядків у task_results: {results})")
    A("")
    A("## Пропускна здатність")
    A(f"- X за час генерації: {X_gen:.2f} задач/с; X за весь прогін: {X_all:.2f} задач/с")
    A(f"- X(R) без падінь (крок 6): {args.xr:g} задач/с; відношення X / X(R) = {X_gen / args.xr:.3f}")
    A(f"- Повернень у чергу через lease (журнали): {lease_ret}; помилок бази/мережі: {db_err}; "
      f"рядків 'affected rows=0': {lost}")
    A("")
    A("## Сценарій Ф2")
    if f2:
        A(f"- Воркер: {f2['worker']}; завершено сесій бази: {len(f2['pids'])} (pid {', '.join(f2['pids'])})")
        A(f"- Задача в обробці на момент завершення: {f2['tid']} (до: attempts={f2['att0']}, token={f2['token0']})")
        A(f"- Доля задачі: status={f2['fin'][0]}, attempts={f2['fin'][1]}, token={f2['fin'][2]}, "
          f"завершив/тримає={f2['fin'][3]}; рядків у task_results: {f2['nres']}")
        A("- Рядки журналу воркера (-2...+30 с від завершення сесій):")
        A("```")
        L.extend(f2["win"][:40] or ["(рядків не знайдено)"])
        A("```")
    else:
        A("- Сценарій не виконано: не знайдено воркера із задачею в статусі running")
    A("")
    A("## Перевірки")
    checks = [
        ("задач з більше ніж одним результатом немає", multi == 0),
        ("сесії бази воркера завершено", bool(f2)),
        ("для задачі Ф2 рівно один результат (або задача ще в черзі)",
         bool(f2) and f2["nres"] <= 1),
        ("перезапуски контейнерів зафіксовано", total_restarts > 0),
    ]
    for name, ok in checks:
        A(f"- [{'OK' if ok else 'УВАГА'}] {name}")
    report = "\n".join(L)
    (OUT / "report.md").write_text(report, encoding="utf-8")
    print("\n" + report)
    say(f"усе збережено в {OUT}/ (report.md, timeseries.csv, chart.png, pods.txt, f2_worker_log.txt, logs/)")

    if not args.keep_fail_rate:
        say("повертаю FAIL_RATE = 0")
        sh(K + ["set", "env", f"deployment/{args.deployment}", "FAIL_RATE=0"])
        rollout_wait()

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        say("перервано користувачем (FAIL_RATE лишився у Deployment: kubectl set env deployment/worker FAIL_RATE=0)")