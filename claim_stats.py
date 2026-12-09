import glob, math, re, sys
from collections import defaultdict

BUCKET = re.compile(r'worker_task_duration_seconds_bucket\{([^}]*)\}\s+([0-9.eE+-]+)')
CLAIMS = re.compile(r'worker_claims_total\{result="(task|empty)"\}\s+([0-9.eE+-]+)')

def parse(path):
    buckets, claims = {}, {}
    for line in open(path, encoding="utf-8-sig", errors="replace"):
        m = BUCKET.search(line)
        if m:
            labels = dict(re.findall(r'(\w+)="([^"]*)"', m.group(1)))
            if labels.get("step") == "claim":
                buckets[labels["le"]] = float(m.group(2))
            continue
        m = CLAIMS.search(line)
        if m:
            claims[m.group(1)] = float(m.group(2))
    return buckets, claims

def le_value(s):
    return math.inf if s in ("+Inf", "inf", "Inf") else float(s)

def main():
    before = {p.split("snap_before_")[1]: p for p in glob.glob("snap_before_*.txt")}
    after = {p.split("snap_after_")[1]: p for p in glob.glob("snap_after_*.txt")}
    names = sorted(set(before) & set(after))
    if not names:
        sys.exit("не знайдено пар snap_before_*.txt / snap_after_*.txt")
    total = defaultdict(float)
    claims = defaultdict(float)
    for n in names:
        b0, c0 = parse(before[n]); b1, c1 = parse(after[n])
        for le, v in b1.items():
            total[le] += v - b0.get(le, 0.0)
        for k, v in c1.items():
            claims[k] += v - c0.get(k, 0.0)
    items = sorted(total.items(), key=lambda kv: le_value(kv[0]))
    count = items[-1][1]
    print(f"подів: {len(names)}; захоплень за прогін: {count:.0f} "
          f"(із задачею {claims['task']:.0f}, порожніх {claims['empty']:.0f})")
    rank = 0.99 * count
    prev_le, prev_c = 0.0, 0.0
    p99 = None
    for le, c in items:
        up = le_value(le)
        if c >= rank:
            if math.isinf(up):
                p99 = prev_le
            else:
                p99 = prev_le + (up - prev_le) * (rank - prev_c) / (c - prev_c) if c > prev_c else up
            break
        prev_le, prev_c = up, c
    print("накопичені кошики (le: кількість):")
    for le, c in items:
        print(f"  {le:>6}: {c:.0f}")
    print(f"p99 часу захоплення ≈ {p99 * 1000:.2f} мс")

main()