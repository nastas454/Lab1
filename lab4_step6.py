import argparse
import csv
import json
import math
import os
import random
import re
import statistics as st
import subprocess
import sys
import threading
import time

ap = argparse.ArgumentParser()
ap.add_argument("--R", type=int, required=True, help="найбільша кількість воркерів (з ЛР3)")
ap.add_argument("--ws", default=None, help="список W через кому; за замовчуванням 1,2,R")
ap.add_argument("--repeats", type=int, default=3)
ap.add_argument("--tasks", type=int, default=400)
ap.add_argument("--window", type=int, default=30, help="вікно для X, с")
ap.add_argument("--t-io", type=float, required=True, help="t_io з кроку 2, с")
ap.add_argument("--t-cpu", type=float, required=True, help="t_cpu з кроку 2, с")
ap.add_argument("--t-poll", type=float, default=0.050, help="T_poll варіанта, с")
ap.add_argument("--ns", default="default")
ap.add_argument("--worker-deploy", default="worker")
ap.add_argument("--worker-label", default=None, help="мітка подів воркера; за замовчуванням береться з селектора Deployment")
ap.add_argument("--db-target", default="statefulset/db", help="ресурс бази для kubectl exec, напр. statefulset/db або pod/db-0")
ap.add_argument("--db-name", default="dispensary_db")
ap.add_argument("--db-user", default="postgres")
ap.add_argument("--table", default="dispensary", help="таблиця сутності (tasks.record_id -> її id)")
ap.add_argument("--metrics-port", type=int, default=8000)
ap.add_argument("--no-warmup", action="store_true")
ap.add_argument("--from-raw", action="store_true", help="не запускати прогони, а перерахувати за OUT/raw.csv")
ap.add_argument("--out", default="step6_out")
args = ap.parse_args()

os.makedirs(args.out, exist_ok=True)
WS = [int(x) for x in args.ws.split(",")] if args.ws else [1, 2, args.R]
KUBE = ["kubectl", "-n", args.ns]
if not args.worker_label and not args.from_raw:
    _sel = subprocess.run(KUBE + ["get", "deployment", args.worker_deploy, "-o",
                                  "jsonpath={.spec.selector.matchLabels}"],
                          capture_output=True, text=True, encoding="utf-8", errors="replace")
    try:
        args.worker_label = ",".join(f"{k}={v}" for k, v in json.loads(_sel.stdout).items())
    except Exception:
        sys.exit(f"Не вдалося визначити мітку воркерів: {_sel.stderr or _sel.stdout}\nВкажіть --worker-label")
    print("мітка подів воркера:", args.worker_label)


def sh(cmd, check=True, timeout=300):
    r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
    if check and r.returncode != 0:
        sys.exit(f"ПОМИЛКА: {' '.join(cmd)}\n{r.stderr}")
    return r.stdout


def psql(sql):
    return sh(KUBE + ["exec", args.db_target, "--", "psql", "-U", args.db_user,
                      "-d", args.db_name, "-tA", "-F", ",", "-c", sql]).strip()

CGROUP_CMD = ("if [ -f /sys/fs/cgroup/cpu.stat ]; then "
              "echo v2 $(grep usage_usec /sys/fs/cgroup/cpu.stat | cut -d' ' -f2); "
              "else echo v1 $(cat /sys/fs/cgroup/cpuacct/cpuacct.usage 2>/dev/null "
              "|| cat /sys/fs/cgroup/cpu,cpuacct/cpuacct.usage); fi")


def sample_db():
    q = ("SELECT xact_commit+xact_rollback FROM pg_stat_database "
         f"WHERE datname='{args.db_name}'")
    script = (f'psql -U {args.db_user} -d {args.db_name} -tA -c "{q}"; {CGROUP_CMD}')
    out = sh(KUBE + ["exec", args.db_target, "--", "sh", "-c", script]).split()
    ts = time.time()
    xact = int(out[0])
    cpu = None
    if len(out) >= 3:
        cpu = float(out[2]) / (1e6 if out[1] == "v2" else 1e9)
    return ts, xact, cpu


class Monitor(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.samples = []
        self.stop_ev = threading.Event()

    def run(self):
        while not self.stop_ev.is_set():
            try:
                self.samples.append(sample_db())
            except Exception as e:
                print("  monitor:", e)
            self.stop_ev.wait(0.5)

BUCKET_RE = re.compile(r'worker_task_duration_seconds_bucket\{([^}]*)\}\s+([0-9.eE+-]+)')


def worker_pods():
    out = sh(KUBE + ["get", "pods", "-l", args.worker_label, "--field-selector=status.phase=Running",
                     "-o", "jsonpath={.items[*].metadata.name}"])
    return out.split()


def claim_hist(pods):
    py = ("import urllib.request as u;"
          f"print(u.urlopen('http://localhost:{args.metrics_port}/metrics').read().decode())")
    res = {}
    for p in pods:
        txt = sh(KUBE + ["exec", p, "--", "python", "-c", py])
        h = {}
        for m in BUCKET_RE.finditer(txt):
            labels = dict(re.findall(r'(\w+)="([^"]*)"', m.group(1)))
            if labels.get("step") == "claim":
                le = float("inf") if labels["le"] == "+Inf" else float(labels["le"])
                h[le] = float(m.group(2))
        res[p] = h
    return res


def p99_from(before, after, q=0.99):
    delta = {}
    for p, h in after.items():
        for le, v in h.items():
            delta[le] = delta.get(le, 0.0) + v - before.get(p, {}).get(le, 0.0)
    if not delta:
        return float("nan")
    total = delta[max(delta)]
    if total <= 0:
        return float("nan")
    for le in sorted(delta):
        if delta[le] >= q * total:
            return le
    return float("inf")

X_SQL = """
WITH e AS (SELECT max(started_at) t_end, min(started_at) t0 FROM tasks),
sec AS (
  SELECT generate_series(date_trunc('second', t_end) - interval '{w} s',
                         date_trunc('second', t_end) - interval '1 s',
                         interval '1 s') AS s, t0 FROM e),
cnt AS (
  SELECT sec.s, count(t.id) n
  FROM sec LEFT JOIN tasks t
    ON t.status = 'done' AND date_trunc('second', t.finished_at) = sec.s
  WHERE sec.s >= date_trunc('second', sec.t0) + interval '1 s'
  GROUP BY sec.s)
SELECT avg(n), coalesce(stddev_samp(n), 0), count(*) FROM cnt
"""


def run_one(W, rep, tag):
    print(f"\n=== W={W}, прогін {rep} ({tag}) ===")
    sh(KUBE + ["scale", f"deployment/{args.worker_deploy}", "--replicas=0"])
    sh(KUBE + ["wait", "--for=delete", "pod", "-l", args.worker_label, "--timeout=90s"], check=False)
    psql("TRUNCATE task_results, tasks RESTART IDENTITY CASCADE")

    sh(KUBE + ["scale", f"deployment/{args.worker_deploy}", f"--replicas={W}"])
    sh(KUBE + ["rollout", "status", f"deployment/{args.worker_deploy}", "--timeout=180s"])
    time.sleep(5)
    pods = worker_pods()
    if len(pods) != W:
        print(f"  УВАГА: працює {len(pods)} подів замість {W}")

    ids = psql(f"SELECT id FROM {args.table}").split()
    if not ids:
        sys.exit(f"таблиця {args.table} порожня")
    rows = ",".join(f"('{random.choice(ids)}','queued',{random.randint(1, 2**31 - 2)},now())"
                    for _ in range(args.tasks))

    h_before = claim_hist(pods)
    mon = Monitor()
    mon.start()
    time.sleep(1.5)
    t_ins = time.time()
    psql(f"INSERT INTO tasks (record_id, status, seed, created_at) VALUES {rows}")

    deadline = time.time() + 900
    while True:
        left = int(psql("SELECT count(*) FROM tasks WHERE status IN ('queued','running')"))
        if left == 0:
            break
        if time.time() > deadline:
            mon.stop_ev.set()
            sys.exit("тайм-аут очікування спорожнення черги")
        time.sleep(0.5)
    t_done = time.time()
    time.sleep(1.0)
    mon.stop_ev.set()
    mon.join()
    h_after = claim_hist(worker_pods() if len(worker_pods()) == len(pods) else pods)

    x, sd, secs = psql(X_SQL.format(w=args.window)).split(",")
    n_done = int(psql("SELECT count(*) FROM tasks WHERE status='done'"))
    n_failed = int(psql("SELECT count(*) FROM tasks WHERE status='failed'"))
    n_res = int(psql("SELECT count(*) FROM task_results"))
    n_retry = int(psql("SELECT count(*) FROM tasks WHERE attempts > 1"))

    t0 = max(t_ins, t_done - args.window)
    win = [s for s in mon.samples if t0 <= s[0] <= t_done + 1.0]
    tps = cpu = float("nan")
    if len(win) >= 2:
        dt = win[-1][0] - win[0][0]
        tps = (win[-1][1] - win[0][1]) / dt
        if win[0][2] is not None and win[-1][2] is not None:
            cpu = (win[-1][2] - win[0][2]) / dt

    rec = dict(W=W, rep=rep, tag=tag, X=float(x), sigma_X=float(sd), secs=int(secs),
               p99_claim_s=p99_from(h_before, h_after), tps=tps, db_cpu_cores=cpu,
               done=n_done, failed=n_failed, results=n_res, retried=n_retry,
               duration_s=round(t_done - t_ins, 1))
    print("  ", json.dumps(rec, ensure_ascii=False))
    if secs != str(args.window):
        print(f"  УВАГА: вікно {secs} с замість {args.window} (прогін коротший)")
    if n_done != args.tasks or n_res != args.tasks or n_failed:
        print("  УВАГА: done/results/failed не збігаються з очікуваним!")
    return rec

def usl_fit(W, X):
    import numpy as np
    C = [x / X[0] for x in X]
    pts = [(w, (w / c - 1) / (w - 1)) for w, c in zip(W, C) if w > 1]
    if len(pts) < 2:
        return float("nan"), float("nan")
    k, s = np.polyfit([p[0] for p in pts], [p[1] for p in pts], 1)
    return float(s), float(k)


def main():
    runs = []
    if args.from_raw:
        with open(f"{args.out}/raw.csv", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                runs.append({k: (v if k == "tag" else float(v)) for k, v in r.items()})
                runs[-1]["W"] = int(runs[-1]["W"])
        WS[:] = sorted({r["W"] for r in runs})
    elif not args.no_warmup:
        run_one(2 if args.R >= 2 else 1, 0, "warmup")
    for W in ([] if args.from_raw else WS):
        for rep in range(1, args.repeats + 1):
            runs.append(run_one(W, rep, "measure"))
            with open(f"{args.out}/raw.csv", "w", newline="", encoding="utf-8") as f:
                wr = csv.DictWriter(f, fieldnames=list(runs[0]))
                wr.writeheader()
                wr.writerows(runs)

    summ = []
    for W in WS:
        rs = [r for r in runs if r["W"] == W]
        mean = lambda k: st.mean(r[k] for r in rs)
        summ.append(dict(W=W, X=mean("X"), sigma_X=mean("sigma_X"),
                         X_spread_between_runs=(st.stdev(r["X"] for r in rs) if len(rs) > 1 else 0.0),
                         p99_claim_ms=mean("p99_claim_s") * 1000, tps=mean("tps"),
                         db_cpu_cores=mean("db_cpu_cores")))
    X1 = summ[0]["X"]
    for s in summ:
        s["C"] = s["X"] / X1
    sigma, kappa = usl_fit([s["W"] for s in summ], [s["X"] for s in summ])
    wstar = math.sqrt((1 - sigma) / kappa) if kappa and kappa > 0 and sigma < 1 else float("inf")
    x1_pred = 1 / (args.t_io + args.t_cpu + args.t_poll / 2)
    x1_pred_nopoll = 1 / (args.t_io + args.t_cpu)

    with open(f"{args.out}/summary.csv", "w", newline="", encoding="utf-8") as f:
        wr = csv.DictWriter(f, fieldnames=list(summ[0]))
        wr.writeheader()
        wr.writerows(summ)

    lines = ["| W | X(W), задач/с | σ_X (посекундний) | p99 claim, мс | TPS бази | CPU бази, ядер | C(W) |",
             "|---|---|---|---|---|---|---|"]
    for s in summ:
        lines.append(f"| {s['W']} | {s['X']:.2f} | {s['sigma_X']:.2f} | {s['p99_claim_ms']:.1f} | "
                     f"{s['tps']:.0f} | {s['db_cpu_cores']:.2f} | {s['C']:.2f} |")
    rep = "\n".join(lines) + (
        f"\n\nX(1) виміряне = {X1:.2f} задач/с; прогноз 1/(t_io+t_cpu+T_poll/2) = {x1_pred:.2f}; "
        f"без T_poll/2 = {x1_pred_nopoll:.2f}\n"
        f"σ = {sigma:.4f}, κ = {kappa:.5f}, W* = {wstar:.2f}\n")
    open(f"{args.out}/report.md", "w", encoding="utf-8").write(rep)
    print("\n" + rep)

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np
    Ws = [s["W"] for s in summ]
    w = np.linspace(1, max(Ws) * 1.5, 200)
    usl = X1 * w / (1 + sigma * (w - 1) + kappa * w * (w - 1))
    fig, ax = plt.subplots(figsize=(7, 4.5))
    ax.errorbar(Ws, [s["X"] for s in summ], yerr=[s["sigma_X"] for s in summ],
                fmt="o", capsize=4, label="виміряно X(W) ± σ_X")
    ax.plot(w, usl, label=f"закон масштабованості (σ={sigma:.3f}, κ={kappa:.4f})")
    ax.plot(w, X1 * w, "--", color="gray", label="лінійне X(1)·W")
    ax.plot([1], [x1_pred], "x", color="red", label="прогноз X(1)")
    ax.set_xlabel("W, воркерів")
    ax.set_ylabel("X, задач/с")
    ax.grid(alpha=.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(f"{args.out}/x_w.png", dpi=200)
    print(f"Готово: {args.out}/raw.csv, summary.csv, report.md, x_w.png")


if __name__ == "__main__":
    main()