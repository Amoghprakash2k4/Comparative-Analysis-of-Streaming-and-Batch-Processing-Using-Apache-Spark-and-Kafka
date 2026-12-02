"""Reproducible tests for the streaming job (stdlib only; drives docker compose).

  python3 experiments.py fault    # crash-recovery / exactly-once test
  python3 experiments.py latency  # rowwise vs batched end-to-end latency

Results are printed and saved as JSON under results/.
"""
import argparse
import csv
import json
import os
import random
import statistics
import subprocess
import time
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "results")
TOPIC = "emojiaggregator"


def sh(*args, env=None, check=True, capture=True):
    full_env = {**os.environ, **(env or {})}
    r = subprocess.run(args, cwd=HERE, env=full_env, text=True,
                       capture_output=capture, check=False)
    if check and r.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} failed:\n{r.stdout}\n{r.stderr}")
    return r.stdout


def compose(*args, **kw):
    return sh("docker", "compose", *args, **kw)


def sql(query):
    out = compose("exec", "-T", "mysql", "mysql", "-uamogh", "-pyourpassword",
                  "-N", "-B", "emostream", "-e", query)
    return [line.split("\t") for line in out.strip().splitlines()]


def reset(strategy):
    """Fresh topic, empty tables, empty checkpoint, fresh result files."""
    compose("rm", "-sf", "spark")
    kt = ["exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092"]
    compose(*kt, "--delete", "--if-exists", "--topic", TOPIC)
    for _ in range(30):  # topic deletion is asynchronous
        if TOPIC not in compose(*kt, "--list").split():
            break
        time.sleep(1)
    compose(*kt, "--create", "--topic", TOPIC, "--partitions", "3", "--replication-factor", "1")
    sql("TRUNCATE raw_emojis; TRUNCATE aggregated_emoji_data;")
    compose("run", "--rm", "--no-deps", "--entrypoint", "sh", "spark", "-c",
            "rm -rf /checkpoints/emoji_stream /checkpoints/.crashed_* /work/latency_events_*.csv /work/performance_comparison.csv")
    os.makedirs(RESULTS, exist_ok=True)


def ready_count():
    return compose("logs", "spark", check=False).count("STREAM_READY")


def start_spark(strategy, fresh=True, inject=""):
    # A restarted container keeps its earlier log lines, so wait for one *more* STREAM_READY.
    before = 0 if fresh else ready_count()
    if fresh:
        compose("up", "-d", "--no-deps", "--force-recreate", "spark", env={"WRITE_STRATEGY": strategy, "FAULT_CRASH_AFTER_COMMIT": inject})
    else:
        compose("start", "spark")
    for _ in range(120):
        if ready_count() > before:
            return
        time.sleep(1)
    raise RuntimeError("Spark job did not start:\n" + compose("logs", "--tail", "50", "spark"))


def loadgen(events, rate, run_id):
    return subprocess.Popen(
        ["docker", "compose", "run", "--rm", "--no-deps", "loadgen",
         "--events", str(events), "--rate", str(rate), "--run-id", run_id],
        cwd=HERE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def finish_loadgen(proc):
    out, err = proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(f"loadgen failed:\n{out}\n{err}")
    return json.loads(out.strip().splitlines()[-1])


def wait_for_rows(expected, timeout=300):
    deadline = time.time() + timeout
    n = 0
    while time.time() < deadline:
        n = int(sql("SELECT COUNT(*) FROM raw_emojis")[0][0])
        if n >= expected:
            time.sleep(6)  # let any in-flight batch finish
            return
        time.sleep(2)
    print(f"timed out waiting for rows: {n}/{expected}")


def checkpoint_state():
    """Which batch was planned (offsets/) but not yet marked done (commits/) at the kill.

    Spark replays that batch on restart. If its rows already reached MySQL, the
    replay is exactly the case that would duplicate data without idempotent writes.
    """
    out = compose("run", "--rm", "--no-deps", "--entrypoint", "sh", "spark", "-c",
                  "cd /checkpoints/emoji_stream && ls offsets | grep -v '^\\.' | sort -n | tail -1;"
                  " ls commits | grep -v '^\\.' | sort -n | tail -1")
    planned, done = (int(x) for x in out.split())
    replay = planned if planned > done else None
    in_db = replay is not None and int(sql(
        f"SELECT COUNT(*) FROM aggregated_emoji_data WHERE batch_id={replay}")[0][0]) > 0
    return {"last_planned_batch": planned, "last_committed_batch": done,
            "batch_replayed_on_restart": replay, "replayed_batch_already_in_mysql": in_db}


def spark_running():
    return compose("ps", "-q", "--status", "running", "spark").strip() != ""


def committed_rows():
    return int(sql("SELECT COUNT(*) FROM raw_emojis")[0][0])


def fault_test(args):
    """Stream N events while repeatedly crashing the job, then diff MySQL against what was sent.

    Two kinds of crash:
      * SIGKILL at a random moment while the job is making progress (args.kills times);
      * an injected hard exit right after the MySQL commit of chosen batches, before
        Spark marks them done -- the window where a non-idempotent sink duplicates data.
    """
    run_id = f"fault{int(time.time())}"
    inject = ",".join(str(b) for b in args.inject_batches)
    reset("batched")
    start_spark("batched", inject=inject)
    gen = loadgen(args.events, args.rate, run_id)
    t0 = time.time()
    crashes = []
    rows_at_start = committed_rows()
    kill_at = None
    injected_seen = 0
    while True:
        gen_done = gen.poll() is not None
        if not spark_running():  # injected crash (or anything else that took the job down)
            state = checkpoint_state()
            injected = compose("logs", "spark", check=False).count("FAULT_INJECTED")
            kind = "injected_after_commit" if injected > injected_seen else "unexpected_exit"
            injected_seen = injected
            crashes.append({"kind": kind, "at_s": round(time.time() - t0, 1), **state})
            print(f"crash: {crashes[-1]}")
            time.sleep(args.downtime)
            start_spark("batched", fresh=False)
            rows_at_start, kill_at = committed_rows(), None
            continue
        kills_done = sum(c["kind"] == "sigkill" for c in crashes)
        rows = committed_rows()
        if gen_done and rows >= args.events:
            break  # everything delivered; no more progress left to interrupt
        if kills_done < args.kills:
            if kill_at is None and rows > rows_at_start:  # job has recovered and is making progress
                kill_at = time.time() + random.uniform(0, 2.5)
            if kill_at is not None and time.time() >= kill_at:
                compose("kill", "-s", "SIGKILL", "spark")
                crashes.append({"kind": "sigkill", "at_s": round(time.time() - t0, 1),
                                "rows_committed_before_kill": rows, **checkpoint_state()})
                print(f"crash: {crashes[-1]}")
                time.sleep(args.downtime)
                start_spark("batched", fresh=False)
                rows_at_start, kill_at = committed_rows(), None
                continue
        if time.time() - t0 > args.events / args.rate + 600:
            print("timed out")
            break
        time.sleep(0.3)

    gen_stats = finish_loadgen(gen)
    wait_for_rows(args.events)

    total, distinct_ids, distinct_offsets = map(int, sql(
        "SELECT COUNT(*), COUNT(DISTINCT event_id), COUNT(DISTINCT kafka_partition, kafka_offset) "
        f"FROM raw_emojis WHERE event_id LIKE '{run_id}-%'")[0])
    agg_sum = int(sql("SELECT COALESCE(SUM(count),0) FROM aggregated_emoji_data")[0][0])
    result = {
        "test": "fault_tolerance", "events_sent": args.events, "loadgen": gen_stats,
        "crashes": crashes,
        "sigkills": sum(c["kind"] == "sigkill" for c in crashes),
        "injected_crashes_after_commit": sum(c["kind"] == "injected_after_commit" for c in crashes),
        "unexpected_exits": sum(c["kind"] == "unexpected_exit" for c in crashes),
        "crashes_followed_by_replay": sum(c["batch_replayed_on_restart"] is not None for c in crashes),
        "replays_of_batches_already_in_mysql": sum(c["replayed_batch_already_in_mysql"] for c in crashes),
        "rows_in_mysql": total, "distinct_event_ids": distinct_ids, "distinct_offsets": distinct_offsets,
        "lost": args.events - distinct_ids, "duplicates": total - distinct_ids,
        "aggregate_count_sum": agg_sum,
        "passed": total == distinct_ids == args.events == agg_sum,
    }
    save("fault_test", result)


def percentile(sorted_vals, p):
    k = (len(sorted_vals) - 1) * p / 100
    lo, hi = int(k), min(int(k) + 1, len(sorted_vals) - 1)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo)


def latency_run(strategy, args):
    reset(strategy)
    start_spark(strategy)
    time.sleep(5)  # let the first empty batches run
    gen_stats = finish_loadgen(loadgen(args.events, args.rate, f"lat-{strategy}-{int(time.time())}"))
    wait_for_rows(args.events)
    compose("stop", "spark")

    with open(os.path.join(RESULTS, f"latency_events_{strategy}.csv")) as f:
        rows = list(csv.DictReader(f))
    batches = sorted({int(r["batch_id"]) for r in rows})
    warmup = set(batches[:args.warmup_batches])
    lat = sorted(int(r["latency_ms"]) for r in rows if int(r["batch_id"]) not in warmup)
    sizes = Counter(int(r["batch_id"]) for r in rows)
    return {
        "strategy": strategy, "loadgen": gen_stats, "events_measured": len(lat),
        "batches": len(batches), "warmup_batches_excluded": args.warmup_batches,
        "mean_batch_size": round(statistics.mean(sizes.values()), 1),
        "p50_ms": round(percentile(lat, 50)), "p95_ms": round(percentile(lat, 95)),
        "p99_ms": round(percentile(lat, 99)), "mean_ms": round(statistics.mean(lat)),
        "max_ms": lat[-1],
    }


def latency_test(args):
    runs = {s: latency_run(s, args) for s in ("rowwise", "batched")}
    before, after = runs["rowwise"], runs["batched"]
    result = {"test": "latency", "runs": runs, "improvement_pct": {
        k: round(100 * (before[k] - after[k]) / before[k], 1) for k in ("p50_ms", "p95_ms", "p99_ms", "mean_ms")}}
    save("latency_test", result)


def save(name, result):
    path = os.path.join(RESULTS, f"{name}.json")
    with open(path, "w") as f:
        json.dump(result, f, indent=2)
    print(json.dumps(result, indent=2))
    print(f"saved {path}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("fault")
    f.add_argument("--events", type=int, default=60000)
    f.add_argument("--rate", type=float, default=1000)
    f.add_argument("--kills", type=int, default=3)
    f.add_argument("--downtime", type=float, default=3)
    f.add_argument("--inject-batches", type=int, nargs="*", default=[4, 10])
    f.set_defaults(fn=fault_test)
    lt = sub.add_parser("latency")
    lt.add_argument("--events", type=int, default=90000)
    lt.add_argument("--rate", type=float, default=1000)
    lt.add_argument("--warmup-batches", type=int, default=5)
    lt.set_defaults(fn=latency_test)
    a = ap.parse_args()
    a.fn(a)
