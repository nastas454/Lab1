import argparse
import statistics
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--replicas", type=int, default=5, help="R")
ap.add_argument("--tasks", type=int, default=2000, help="задач у черзі перед прогоном")
ap.add_argument("--records", type=int, default=5, help="кількість записів, для яких створюються задачі")
ap.add_argument("--repeats", type=int, default=3, help="повторів для кожного режиму")
ap.add_argument("--modes", default="skip_locked,per_record", help="режими захоплення через кому")
ap.add_argument("--trim-head", type=int, default=3, help="скільки перших секунд не рахувати в X")
ap.add_argument("--trim-tail", type=int, default=1, help="скільки останніх секунд не рахувати в X")
ap.add_argument("--max-seconds", type=int, default=240, help="ліміт тривалості одного прогону, с")
ap.add_argument("--resource", default="dispensary")
ap.add_argument("--namespace", "-n", default=None)
ap.add_argument("--deployment", default="worker")
ap.add_argument("--label", default="app=worker")
ap.add_argument("--db-pod", default=None)
ap.add_argument("--db-user", default="postgres")
ap.add_argument("--db-name", default="dispensary_db")
ap.add_argument("--tag", default="main")
args = ap.parse_args()

K = ["kubectl"] + (["-n", args.namespace] if args.namespace else [])
OUT = Path(f"step10_{args.tag}")
OUT.mkdir(parents=True, exist_ok=True)
MODES = [m.strip() for m in args.modes.split(",") if m.strip()]


def say(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def sh(cmd, check=True, timeout=None):
    r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} -> код {r.returncode}: {r.stderr.strip()}")
    return r.stdout


def find_db_pod():
    import re
    if args.db_pod:
        return args.db_pod
    names = sh(K + ["get", "pods", "--field-selector=status.phase=Running",
                    "-o", "jsonpath={.items[*].metadata.name}"]).split()
    for n in names:
        if re.match(r"^(db|postgres|postgresql|pg)([-\w]*)$", n) and "migrate" not in n:
            return n
    sys.exit(f"Не знайдено под бази серед {names}; вкажіть --db-pod")


DB_POD = find_db_pod()
PSQL = K + ["exec", DB_POD, "--", "psql", "-U", args.db_user, "-d", args.db_name]


def q(sql):
    out = sh(PSQL + ["-At", "-F", "|", "-c", sql])
    return [ln.split("|") for ln in out.strip().splitlines() if ln]


def q1(sql):
    rows = q(sql)
    return rows[0][0] if rows else None

SAMPLER = f"""
DO $$
DECLARE t_end timestamptz := clock_timestamp() + interval '{args.max_seconds} seconds';
BEGIN
  WHILE clock_timestamp() < t_end LOOP
    INSERT INTO d3_samples
      SELECT clock_timestamp(), coalesce(sum((c > 1)::int), 0), coalesce(sum(c), 0), coalesce(max(c), 0)
      FROM (SELECT count(*) AS c FROM tasks WHERE status = 'running' GROUP BY record_id) s;
    EXIT WHEN NOT EXISTS (SELECT 1 FROM tasks WHERE status IN ('queued', 'running'));
    PERFORM pg_sleep(0.02);
  END LOOP;
END $$;
"""
SAMPLER = " ".join(SAMPLER.split())

PER_SECOND = """
WITH b AS (SELECT date_trunc('second', finished_at) s, count(*) c FROM tasks
           WHERE status = 'done' GROUP BY 1),
     r AS (SELECT generate_series(min(s), max(s), interval '1 second') s FROM b)
SELECT coalesce(b.c, 0) FROM r LEFT JOIN b USING (s) ORDER BY s
"""

def stop_workers():
    sh(K + ["scale", f"deployment/{args.deployment}", "--replicas=0"])
    sh(K + ["wait", "--for=delete", "pod", "-l", args.label, "--timeout=120s"], check=False)

def start_workers():
    sh(K + ["scale", f"deployment/{args.deployment}", f"--replicas={args.replicas}"])
    sh(K + ["rollout", "status", f"deployment/{args.deployment}", "--timeout=240s"])

def run_once(mode, rep, ids):
    tag = f"{mode} #{rep}"
    say(f"--- {tag}: підготовка")
    stop_workers()
    sh(K + ["set", "env", f"deployment/{args.deployment}", f"CLAIM_MODE={mode}", "FAIL_RATE=0"])
    q("TRUNCATE task_results, tasks RESTART IDENTITY CASCADE")
    q("TRUNCATE d3_samples")
    # масив ідентифікаторів беремо з таблиці, щоб не залежати від типу id (int, uuid)
    arr = (f"(SELECT array_agg(id ORDER BY id) FROM "
           f"(SELECT id FROM {args.resource} ORDER BY id LIMIT {args.records}) s)")
    q(f"INSERT INTO tasks (record_id, seed, created_at) "
      f"SELECT {arr}[1 + floor(random() * {len(ids)})::int], 1 + floor(random() * 2147483646)::int, "
      f"now() + g * interval '1 millisecond' FROM generate_series(1, {args.tasks}) g")
    per_rec = q("SELECT record_id, count(*) FROM tasks GROUP BY record_id ORDER BY record_id")
    say(f"{tag}: у черзі {args.tasks} задач, за записами: "
        + ", ".join(f"{r[0][:8]}={r[1]}" for r in per_rec))

    sampler = subprocess.Popen(PSQL + ["-q", "-c", SAMPLER], stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL)
    t0 = time.time()
    start_workers()
    pods = sh(K + ["get", "pods", "-l", args.label, "-o", "jsonpath={.items[*].metadata.name}"]).split()
    log = sh(K + ["logs", pods[0], "--tail=20"], check=False)
    first = next((ln for ln in log.splitlines() if "захоплення=" in ln), "")
    say(f"{tag}: воркери запущено; {first.split('worker ', 1)[-1][:110] if first else 'рядок параметрів не знайдено'}")
    timed_out = False
    try:
        sampler.wait(timeout=args.max_seconds + 30)
    except subprocess.TimeoutExpired:
        sampler.terminate()
        timed_out = True
    wall = time.time() - t0

    by_status = {r[0]: int(r[1]) for r in q("SELECT status, count(*) FROM tasks GROUP BY status")}
    done = by_status.get("done", 0)
    results = int(q1("SELECT count(*) FROM task_results"))
    multi = int(q1("SELECT count(*) FROM (SELECT task_id FROM task_results GROUP BY task_id "
                   "HAVING count(*) > 1) s"))
    retried = int(q1("SELECT count(*) FROM tasks WHERE attempts > 1"))
    s = q("SELECT count(*) FILTER (WHERE running > 0), count(*) FILTER (WHERE viol > 0), "
          "coalesce(max(max_same), 0), coalesce(max(viol), 0), coalesce(max(running), 0) FROM d3_samples")[0]
    n_run, n_viol, max_same, max_pairs, max_running = (int(x) for x in s)
    vals = [int(r[0]) for r in q(PER_SECOND)]
    core = vals[args.trim_head:len(vals) - args.trim_tail] if len(vals) > args.trim_head + args.trim_tail + 2 else vals
    X = statistics.mean(core) if core else float("nan")
    sd = statistics.stdev(core) if len(core) > 1 else float("nan")
    res = dict(mode=mode, rep=rep, done=done, failed=by_status.get("failed", 0), results=results,
               multi=multi, retried=retried, samples=n_run, viol=n_viol, max_same=max_same,
               max_pairs=max_pairs, max_running=max_running, X=X, sd=sd, bins=len(core),
               wall=wall, timed_out=timed_out, vals=vals)
    say(f"{tag}: done={done}, X={X:.2f}±{sd:.2f}, моментів з порушенням {n_viol} із {n_run}, "
        f"найбільше задач одного запису в running: {max_same}")
    return res

def make_chart(summary, path):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        say("matplotlib не встановлено: діаграму пропущено")
        return
    names = [m for m in MODES if m in summary]
    label = {"skip_locked": "без обмеження\n(skip_locked)", "per_record": "не більше 1 на запис\n(per_record)"}
    fig, axs = plt.subplots(1, 2, figsize=(10, 4))
    axs[0].bar([label.get(n, n) for n in names], [summary[n]["X"] for n in names],
               yerr=[summary[n]["sd"] for n in names], capsize=6, color=["tab:blue", "tab:orange"][:len(names)])
    axs[0].set_ylabel("X(R), задач/с")
    axs[0].set_title("Пропускна здатність")
    axs[1].bar([label.get(n, n) for n in names], [summary[n]["viol_pct"] for n in names],
               color=["tab:blue", "tab:orange"][:len(names)])
    axs[1].set_ylabel("моментів із двома задачами одного запису, %")
    axs[1].set_title("Порушення обмеження")
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    say(f"діаграма: {path}")

def main():
    ids = [r[0] for r in q(f"SELECT id FROM {args.resource} ORDER BY id LIMIT {args.records}")]
    if len(ids) < args.records:
        sys.exit(f"у таблиці {args.resource} лише {len(ids)} записів")
    say(f"под бази: {DB_POD}; записів для задач: {len(ids)} (id: {', '.join(i[:8] for i in ids)}); режими: {MODES}; повторів: {args.repeats}")
    q("DROP TABLE IF EXISTS d3_samples")
    q("CREATE TABLE d3_samples (ts timestamptz, viol bigint, running bigint, max_same bigint)")

    runs = []
    try:
        for rep in range(1, args.repeats + 1):
            for mode in MODES:
                runs.append(run_once(mode, rep, ids))
    finally:
        say("повертаю CLAIM_MODE = skip_locked")
        try:
            sh(K + ["set", "env", f"deployment/{args.deployment}", "CLAIM_MODE=skip_locked"])
            start_workers()
        except Exception as e:
            say(f"не вдалося повернути: {e}; виконайте kubectl set env deployment/worker CLAIM_MODE=skip_locked")
        try:
            q("DROP TABLE IF EXISTS d3_samples")
        except Exception:
            pass

    summary = {}
    for m in MODES:
        rs = [r for r in runs if r["mode"] == m]
        if not rs:
            continue
        samples = sum(r["samples"] for r in rs)
        viol = sum(r["viol"] for r in rs)
        summary[m] = dict(X=statistics.mean(r["X"] for r in rs),
                          sd=statistics.mean(r["sd"] for r in rs),
                          samples=samples, viol=viol, viol_pct=100 * viol / samples if samples else float("nan"),
                          max_same=max(r["max_same"] for r in rs), max_pairs=max(r["max_pairs"] for r in rs),
                          max_running=max(r["max_running"] for r in rs))

    with open(OUT / "runs.csv", "w", encoding="utf-8") as f:
        f.write("mode,rep,done,failed,results,multi_results,attempts_gt1,samples_running,samples_violation,"
                "max_same_record,X,sd_X,seconds_in_window,wall_s,timed_out\n")
        for r in runs:
            f.write(f"{r['mode']},{r['rep']},{r['done']},{r['failed']},{r['results']},{r['multi']},"
                    f"{r['retried']},{r['samples']},{r['viol']},{r['max_same']},{r['X']:.2f},{r['sd']:.2f},"
                    f"{r['bins']},{r['wall']:.1f},{r['timed_out']}\n")
    make_chart(summary, OUT / "chart.png")

    L = []
    A = L.append
    A(f"# Крок 10, Д3: не більше однієї задачі в обробці на запис ({args.tag})")
    A(f"- R = {args.replicas} воркерів, у черзі {args.tasks} задач для {args.records} записів "
      f"(id: {', '.join(i[:8] for i in ids)}), запис кожної задачі обрано випадково")
    A(f"- X(R): середнє посекундної кількості завершених задач без перших {args.trim_head} і "
      f"останніх {args.trim_tail} с прогону; повторів на режим: {args.repeats}")
    A("")
    A("## Окремі прогони")
    A("| режим | прогін | done | X, задач/с | σ_X | моментів у running | з порушенням | макс. задач одного запису |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for r in runs:
        A(f"| {r['mode']} | {r['rep']} | {r['done']} | {r['X']:.2f} | {r['sd']:.2f} | {r['samples']} | "
          f"{r['viol']} | {r['max_same']} |")
    A("")
    A("## Зведення за режимами")
    A("| режим | X(R), задач/с | σ_X | моментів із running | з двома задачами одного запису | частка, % | макс. задач одного запису |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    for m, v in summary.items():
        A(f"| {m} | {v['X']:.2f} | {v['sd']:.2f} | {v['samples']} | {v['viol']} | {v['viol_pct']:.1f} | {v['max_same']} |")
    if "skip_locked" in summary and "per_record" in summary:
        a, b = summary["skip_locked"]["X"], summary["per_record"]["X"]
        A("")
        A(f"- X(R) з обмеженням / без обмеження = {b:.2f} / {a:.2f} = {b / a:.3f} (зміна {100 * (b / a - 1):+.1f} %)")
    A("")
    A("## Перевірки")
    ok_all = all(r["done"] == args.tasks and r["results"] == args.tasks and r["multi"] == 0 and r["failed"] == 0
                 and r["retried"] == 0 and not r["timed_out"] for r in runs)
    A(f"- [{'OK' if ok_all else 'УВАГА'}] у кожному прогоні done = {args.tasks}, результатів стільки ж, "
      f"failed = 0, задач з attempts > 1 і з >1 результатом немає, ліміт часу не вичерпано")
    if "per_record" in summary:
        A(f"- [{'OK' if summary['per_record']['viol'] == 0 else 'УВАГА'}] з обмеженням моментів із двома "
          f"задачами одного запису: {summary['per_record']['viol']}")
    if "skip_locked" in summary:
        A(f"- [{'OK' if summary['skip_locked']['viol'] > 0 else 'УВАГА'}] без обмеження такі моменти є: "
          f"{summary['skip_locked']['viol']} із {summary['skip_locked']['samples']}")
    report = "\n".join(L)
    (OUT / "report.md").write_text(report, encoding="utf-8")
    print("\n" + report)
    say(f"усе збережено в {OUT}/ (report.md, runs.csv, chart.png)")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        say("перервано користувачем (CLAIM_MODE лишився у Deployment: "
            "kubectl set env deployment/worker CLAIM_MODE=skip_locked; kubectl scale deployment/worker --replicas=5)")