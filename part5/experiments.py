"""Part 5 scaling experiments E1-E5.

Each measurement runs in its own Python process with a fresh local[N] Spark,
so the core count really changes (Spark cannot change local[N] in a session).

Usage (from the project root):
  .venv/bin/python part5/experiments.py all            # everything, full size (~45-60 min)
  .venv/bin/python part5/experiments.py all --quick    # small smoke test (~5 min)
  .venv/bin/python part5/experiments.py e1             # one experiment
Results go to results/*.csv, then run part5/plots.py.
"""
import argparse
import csv
import json
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

from common import DATA, RESULTS, ROOT, hardware_info, write_json

HERE = Path(__file__).resolve().parent
PY = sys.executable

FULL = dict(rows=10_000_000, weak_rows_per_core=2_500_000, reps=3,
            cores=[1, 2, 4, 8], e3_parts=[16, 32, 64, 128, 200, 500, 1000, 2000],
            e5_rates=[2_000, 10_000, 50_000, 100_000, 200_000, 400_000, 800_000, 1_600_000],
            e5_cores=[1, 8], e5_seconds=45)
QUICK = dict(rows=500_000, weak_rows_per_core=125_000, reps=1,
             cores=[1, 2, 4, 8], e3_parts=[16, 200, 2000],
             e5_rates=[2_000, 50_000], e5_cores=[8], e5_seconds=20)

E1_SHUFFLE_PARTITIONS = 64      # fixed across N so only the core count changes
E4_SHUFFLE_PARTITIONS = 64
STREAM_TRIGGER_S = 5            # matches the p95 <= 5 s dashboard target


# =============================================================== workers
# Each worker runs inside a fresh process and prints one JSON line.

def worker_pipeline(a):
    from common import get_spark
    import pipeline
    extra = json.loads(a.conf)
    spark = get_spark(a.cores, f"pipeline-{a.cores}c", a.shuffle_partitions, extra)
    out = ROOT / ".tmp" / f"lake_{a.cores}c_{a.shuffle_partitions}p"
    pipeline.run(spark, a.bronze, out)                    # warm-up (JIT, file cache)
    runs = []
    for i in range(a.reps):
        spark.sparkContext.setJobGroup(f"rep{i}", "timed run")
        runs.append(pipeline.run(spark, a.bronze, out))
    from common import stage_task_stats
    stages = stage_task_stats(spark, f"rep{a.reps - 1}")
    spark.stop()
    shutil.rmtree(out, ignore_errors=True)
    totals = [r["total_s"] for r in runs]
    return {"cores": a.cores, "shuffle_partitions": a.shuffle_partitions,
            "runtime_s": statistics.median(totals), "runs_s": totals,
            "silver_s": statistics.median(r["silver_s"] for r in runs),
            "gold_s": statistics.median(r["gold_s"] for r in runs),
            "total_tasks": sum(s["num_tasks"] for s in stages),
            "task_ms_sum": sum(s["task_ms_sum"] for s in stages),
            "stages": stages}


def worker_skew(a):
    """Shuffle (sort-merge) join on store_id, where the 20x store lands in one task."""
    from pyspark.sql import functions as F
    from common import get_spark, stage_task_stats
    modes = {
        "baseline": {"spark.sql.adaptive.enabled": "false"},
        "aqe": {"spark.sql.adaptive.enabled": "true",
                "spark.sql.adaptive.skewJoin.enabled": "true",
                # isolate the skew-join rule: don't also merge small partitions
                "spark.sql.adaptive.coalescePartitions.enabled": "false",
                # lowered from 256 MB / 5x so the skew rule fires at lab-scale data
                "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "4MB",
                "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2",
                "spark.sql.adaptive.advisoryPartitionSizeInBytes": "8MB"},
        "salting": {"spark.sql.adaptive.enabled": "false"},
    }
    extra = {"spark.sql.autoBroadcastJoinThreshold": "-1", **modes[a.mode]}
    spark = get_spark(a.cores, f"skew-{a.mode}", E4_SHUFFLE_PARTITIONS, extra)
    sales = spark.read.parquet(a.bronze)
    stores = spark.read.parquet(str(DATA / "stores"))
    if a.mode == "salting":
        S = 16
        sales = sales.withColumn("salt", (F.rand(7) * S).cast("int"))
        stores = stores.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(S - 1))))
        joined = sales.join(stores, ["store_id", "salt"])
    else:
        joined = sales.join(stores, "store_id")
    # per-row work after the join, so the hot task has real work to do
    q = joined.select("store_id", "region", F.sha2(F.col("card_token"), 512).alias("h"), "amount")

    def action():
        return q.agg(F.count("*"), F.sum("amount"), F.max("h")).first()

    action()                                                    # warm-up
    times = []
    for i in range(a.reps):
        spark.sparkContext.setJobGroup(f"rep{i}", "timed")
        t0 = time.perf_counter()
        res = action()
        times.append(time.perf_counter() - t0)
    stages = stage_task_stats(spark, f"rep{a.reps - 1}")
    spark.stop()
    join_stage = max((s for s in stages if s["shuffle_read_mb"] > 0),
                     key=lambda s: s["task_ms_sum"], default=None)
    return {"mode": a.mode, "cores": a.cores, "runtime_s": statistics.median(times),
            "runs_s": times, "rows": res[0], "revenue": str(res[1]),
            "join_stage": join_stage, "stages": stages}


def worker_stream(a):
    """Streaming Bronze->Gold at a fixed input rate; does processing keep up?"""
    from pyspark.sql import functions as F
    from common import get_spark
    # RocksDB keeps dedup/window state off the JVM heap (as on Databricks)
    rocks = {"spark.sql.streaming.stateStore.providerClass":
             "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"}
    rocks.update(json.loads(a.conf))
    spark = get_spark(a.cores, f"stream-{a.cores}c-{a.rate}", 2 * a.cores, rocks)
    stores = spark.read.parquet(str(DATA / "stores")).cache()
    stores.count()
    v = F.col("value")
    src = (spark.readStream.format("rate")
           .option("rowsPerSecond", a.rate).option("numPartitions", a.cores).load())
    events = src.select(
        # ~2% duplicates: every 50th event reuses the previous event_id
        F.when(v % 50 == 1, v - 1).otherwise(v).alias("event_id"),
        # store 0 is the 20x hot store (20 of every 519 events)
        F.when(v % 519 < 20, F.lit(0)).otherwise(1 + (v * 7919) % 499).cast("int").alias("store_id"),
        # ~1% late: event time 30 min in the past (beyond the 10 min watermark)
        F.when(v % 100 == 7, F.col("timestamp") - F.expr("INTERVAL 30 MINUTES"))
         .otherwise(F.col("timestamp")).alias("event_time"),
        ((v % 19500) / 100 + 5).cast("decimal(10,2)").alias("amount"))
    gold = (events.withWatermark("event_time", "10 minutes")
            .dropDuplicatesWithinWatermark(["event_id"])
            .join(F.broadcast(stores), "store_id")
            .groupBy("store_id", "region", F.window("event_time", "15 minutes"))
            .agg(F.count("*").alias("sales"), F.sum("amount").alias("revenue")))
    ck = ROOT / ".tmp" / "checkpoints" / f"stream_{a.cores}c_{a.rate}"
    shutil.rmtree(ck, ignore_errors=True)
    q = (gold.writeStream.outputMode("append").format("noop")
         .option("checkpointLocation", str(ck))
         .trigger(processingTime=f"{a.trigger} seconds").start())
    time.sleep(a.seconds)
    progress = q.recentProgress
    q.stop()
    spark.stop()
    shutil.rmtree(ck, ignore_errors=True)
    steady = [p for p in progress if p["numInputRows"] > 0][2:]   # skip warm-up batches
    if not steady:
        return {"cores": a.cores, "rate": a.rate, "batches": 0, "keeps_up": False}
    dur = sorted(p["durationMs"]["triggerExecution"] / 1000 for p in steady)
    rows = sum(p["numInputRows"] for p in steady)
    busy = sum(dur)
    processed = rows / busy if busy else 0
    p95 = dur[min(len(dur) - 1, int(0.95 * len(dur)))]
    return {"cores": a.cores, "rate": a.rate, "batches": len(steady),
            "input_rows_per_s": round(statistics.median(p["inputRowsPerSecond"] for p in steady)),
            "processed_rows_per_s": round(processed),
            "batch_s_median": round(statistics.median(dur), 3), "batch_s_p95": round(p95, 3),
            "trigger_s": a.trigger,
            "keeps_up": processed >= 0.95 * a.rate and p95 <= a.trigger}


# =============================================================== orchestration

def run_worker(*args):
    cmd = [PY, str(HERE / "experiments.py"), "worker", *map(str, args)]
    print("   $", " ".join(cmd[2:]), flush=True)
    p = subprocess.run(cmd, capture_output=True, text=True, cwd=ROOT)
    lines = [ln for ln in p.stdout.splitlines() if ln.startswith("{")]
    if p.returncode != 0 or not lines:
        print(p.stdout[-2000:], p.stderr[-4000:])
        raise RuntimeError(f"worker failed: {args}")
    return json.loads(lines[-1])


def ensure_data(rows, out, hot_factor=20):
    if (Path(out) / "_manifest.json").exists():
        m = json.loads((Path(out) / "_manifest.json").read_text())
        if m["rows_requested"] == rows and m["hot_factor"] == hot_factor:
            return m
    print(f"-- generating {rows:,} rows -> {out}", flush=True)
    subprocess.run([PY, str(HERE / "generate_data.py"), "--rows", str(rows), "--out", str(out),
                    "--hot-factor", str(hot_factor)], check=True, cwd=ROOT,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return json.loads((Path(out) / "_manifest.json").read_text())


def save_csv(name, rows, cols):
    RESULTS.mkdir(parents=True, exist_ok=True)
    with open(RESULTS / f"{name}.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    write_json(RESULTS / "raw" / f"{name}.json", rows)
    print(f"-- wrote results/{name}.csv", flush=True)


def e1(cfg, bronze):
    print("== E1 strong scaling: fixed data, cores", cfg["cores"], flush=True)
    rows = [run_worker("pipeline", "--cores", n, "--bronze", bronze, "--reps", cfg["reps"],
                       "--shuffle-partitions", E1_SHUFFLE_PARTITIONS) for n in cfg["cores"]]
    t1 = rows[0]["runtime_s"]
    for r in rows:
        n = r["cores"]
        r["speedup"] = round(t1 / r["runtime_s"], 3)
        r["efficiency"] = round(r["speedup"] / n, 3)
        r["karp_flatt_e"] = (round((1 / r["speedup"] - 1 / n) / (1 - 1 / n), 4) if n > 1 else "")
    save_csv("e1_strong_scaling", rows, ["cores", "runtime_s", "speedup", "efficiency",
                                        "karp_flatt_e", "silver_s", "gold_s", "total_tasks"])


def e2(cfg):
    print("== E2 weak scaling: data grows with cores", flush=True)
    rows = []
    for n in cfg["cores"]:
        data_rows = cfg["weak_rows_per_core"] * n
        bronze = DATA / ("quick" if cfg is QUICK else "") / f"weak_{n}c"
        ensure_data(data_rows, bronze)
        r = run_worker("pipeline", "--cores", n, "--bronze", bronze, "--reps", cfg["reps"],
                       "--shuffle-partitions", E1_SHUFFLE_PARTITIONS)
        r["rows"] = data_rows
        rows.append(r)
    t1 = rows[0]["runtime_s"]
    for r in rows:
        n = r["cores"]
        r["weak_efficiency"] = round(t1 / r["runtime_s"], 3)
        r["scaled_speedup"] = round(n * t1 / r["runtime_s"], 3)
        r["rows_per_s_per_core"] = round(r["rows"] / r["runtime_s"] / n)
    save_csv("e2_weak_scaling", rows, ["cores", "rows", "runtime_s", "weak_efficiency",
                                      "scaled_speedup", "rows_per_s_per_core"])


def e3(cfg, bronze, cores=8):
    print("== E3 shuffle partitions at", cores, "cores", flush=True)
    no_coalesce = json.dumps({"spark.sql.adaptive.coalescePartitions.enabled": "false"})
    rows = [run_worker("pipeline", "--cores", cores, "--bronze", bronze, "--reps", cfg["reps"],
                       "--shuffle-partitions", p, "--conf", no_coalesce) for p in cfg["e3_parts"]]
    best = min(r["runtime_s"] for r in rows)
    base_tasks = min(r["total_tasks"] for r in rows)
    for r in rows:
        r["mean_task_ms"] = round(r["task_ms_sum"] / r["total_tasks"], 1)
        extra = r["total_tasks"] - base_tasks
        r["overhead_ms_per_extra_task"] = (round(1000 * (r["runtime_s"] - best) / extra, 2)
                                           if extra > 0 else "")
    save_csv("e3_shuffle_partitions", rows, ["shuffle_partitions", "runtime_s", "total_tasks",
                                            "mean_task_ms", "overhead_ms_per_extra_task"])


def e4(cfg, bronze, cores=8):
    print("== E4 skew: baseline vs AQE skew join vs salting", flush=True)
    rows = []
    for mode in ("baseline", "aqe", "salting"):
        r = run_worker("skew", "--mode", mode, "--cores", cores, "--bronze", bronze,
                       "--reps", cfg["reps"])
        js = r["join_stage"] or {}
        r.update(join_tasks=js.get("num_tasks"), task_ms_max=js.get("task_ms_max"),
                 task_ms_median=js.get("task_ms_median"))
        r["max_over_median"] = (round(r["task_ms_max"] / max(r["task_ms_median"], 1), 2)
                                if js else "")
        rows.append(r)
    save_csv("e4_skew", rows, ["mode", "runtime_s", "join_tasks", "task_ms_max",
                              "task_ms_median", "max_over_median", "rows", "revenue"])


def e5(cfg):
    print("== E5 streaming throughput", flush=True)
    rows = []
    for n in cfg["e5_cores"]:
        for rate in cfg["e5_rates"]:
            try:
                r = run_worker("stream", "--cores", n, "--rate", rate,
                               "--seconds", cfg["e5_seconds"])
            except RuntimeError:            # e.g. out of memory: clearly not keeping up
                r = {"cores": n, "rate": rate, "batches": 0, "keeps_up": False}
            print("     ", r, flush=True)
            rows.append(r)
            if not r["keeps_up"]:
                break                       # higher rates will not keep up either
    save_csv("e5_streaming", rows, ["cores", "rate", "input_rows_per_s", "processed_rows_per_s",
                                   "batch_s_median", "batch_s_p95", "batches", "keeps_up"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["all", "e1", "e2", "e3", "e4", "e5", "worker"])
    ap.add_argument("kind", nargs="?")                  # worker kind
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--cores", type=int, default=8)
    ap.add_argument("--bronze", default="")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--shuffle-partitions", type=int, default=64)
    ap.add_argument("--conf", default="{}")
    ap.add_argument("--mode", default="baseline")
    ap.add_argument("--rate", type=int, default=1000)
    ap.add_argument("--seconds", type=int, default=45)
    ap.add_argument("--trigger", type=float, default=STREAM_TRIGGER_S)
    a = ap.parse_args()

    if a.what == "worker":
        fn = {"pipeline": worker_pipeline, "skew": worker_skew, "stream": worker_stream}[a.kind]
        print(json.dumps(fn(a), default=str), flush=True)
        return

    cfg = QUICK if a.quick else FULL
    bronze = DATA / ("quick/bronze_main" if a.quick else "bronze_10m")
    manifest = ensure_data(cfg["rows"], bronze)
    write_json(RESULTS / "hardware_and_settings.json", {
        "hardware": hardware_info(), "dataset": manifest, "quick": a.quick, "config": cfg,
        "e1_e2_shuffle_partitions": E1_SHUFFLE_PARTITIONS,
        "e4_shuffle_partitions": E4_SHUFFLE_PARTITIONS, "driver_memory": "6g",
        "stream_trigger_s": STREAM_TRIGGER_S})
    t0 = time.time()
    steps = {"e1": lambda: e1(cfg, bronze), "e2": lambda: e2(cfg), "e3": lambda: e3(cfg, bronze),
             "e4": lambda: e4(cfg, bronze), "e5": lambda: e5(cfg)}
    for name in (steps if a.what == "all" else [a.what]):
        steps[name]()
    print(f"done in {(time.time() - t0) / 60:.1f} min", flush=True)


if __name__ == "__main__":
    main()
