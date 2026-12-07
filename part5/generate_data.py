"""Generate synthetic ShopFast POS sales: the Bronze landing data.

  - `rows` unique sales across 500 stores over one 14-hour business day
  - skew: store 0 gets `hot_factor` x the traffic of every other store (default 20x)
  - ~2% duplicates: the same event_id resent 30 s later (a register retrying)
  - ~1% late events: arrive 15 min - 2 h after their event time (offline store / vendor)

Usage:
  .venv/bin/python part5/generate_data.py --rows 10000000 --out data/bronze_10m
"""
import argparse
import time

from pyspark.sql import functions as F

from common import DATA, get_spark, write_json

STORES = 500
REGISTERS = 12
DAY_START = "2026-12-24 08:00:00"
OPEN_SECONDS = 14 * 3600
REGIONS = ["EAST", "WEST", "NORTH", "SOUTH", "CENTRAL"]


def stores_df(spark):
    return (spark.range(STORES)
            .select(F.col("id").cast("int").alias("store_id"),
                    F.format_string("ShopFast #%03d", F.col("id")).alias("store_name"),
                    F.element_at(F.array(*[F.lit(r) for r in REGIONS]),
                                 (F.col("id") % len(REGIONS) + 1).cast("int")).alias("region"),
                    (20000 + (F.col("id") * 7919) % 40000).cast("int").alias("sq_ft")))


def sales_df(spark, rows, hot_factor=20.0, dup_rate=0.02, late_rate=0.01, files=64, seed=42):
    p_hot = hot_factor / (hot_factor + STORES - 1)       # share of traffic going to store 0
    day0 = F.unix_timestamp(F.lit(DAY_START).cast("timestamp"))

    base = (spark.range(rows, numPartitions=files)
            .withColumn("store_id",
                        F.when(F.rand(seed) < p_hot, F.lit(0))
                        .otherwise(1 + F.floor(F.rand(seed + 1) * (STORES - 1))).cast("int"))
            .withColumn("register_id", F.floor(F.rand(seed + 2) * REGISTERS).cast("int"))
            .withColumn("event_id", F.format_string("pos-%03d-%02d-%011d",
                                                    "store_id", "register_id", "id"))
            .withColumn("event_time",
                        F.timestamp_seconds(day0 + F.floor(F.rand(seed + 3) * OPEN_SECONDS)))
            .withColumn("is_late", F.rand(seed + 4) < late_rate)
            .withColumn("delay_s", F.when(F.col("is_late"), 900 + F.rand(seed + 5) * (7200 - 900))
                        .otherwise(F.rand(seed + 6) * 5))
            .withColumn("ingest_time",
                        F.timestamp_seconds(F.unix_timestamp("event_time") + F.col("delay_s")))
            .withColumn("n_items", (1 + F.floor(F.rand(seed + 7) * 15)).cast("int"))  # mean 8
            # DECIMAL, not DOUBLE: sums of money must match finance to the cent
            .withColumn("amount", F.round(5 + F.pow(F.rand(seed + 8), 2) * 195, 2)
                        .cast("decimal(10,2)"))
            .withColumn("card_token", F.sha2(F.concat(F.lit("card"), F.col("id") % 2_000_000), 256)))

    cols = ["event_id", "store_id", "register_id", "event_time", "ingest_time",
            "n_items", "amount", "card_token"]
    dups = (base.filter(F.rand(seed + 9) < dup_rate)
            .withColumn("ingest_time", F.col("ingest_time") + F.expr("INTERVAL 30 SECONDS")))
    return base.select(cols).unionByName(dups.select(cols))


def generate(spark, rows, out, hot_factor=20.0, seed=42):
    t0 = time.perf_counter()
    stores_df(spark).write.mode("overwrite").parquet(str(DATA / "stores"))
    sales_df(spark, rows, hot_factor=hot_factor, seed=seed).write.mode("overwrite").parquet(str(out))
    elapsed = time.perf_counter() - t0

    df = spark.read.parquet(str(out))
    s = df.agg(F.count("*").alias("total_rows"),
               F.countDistinct("event_id").alias("unique_events"),
               F.sum((F.col("store_id") == 0).cast("int")).alias("hot_store_rows"),
               F.sum(((F.unix_timestamp("ingest_time") - F.unix_timestamp("event_time")) > 600)
                     .cast("int")).alias("late_rows")).first().asDict()
    s["duplicate_rows"] = s["total_rows"] - s["unique_events"]
    s["duplicate_pct"] = round(100 * s["duplicate_rows"] / s["unique_events"], 3)
    s["late_pct"] = round(100 * s["late_rows"] / s["total_rows"], 3)
    s["hot_vs_avg_store"] = round(s["hot_store_rows"] / ((s["total_rows"] - s["hot_store_rows"]) / (STORES - 1)), 2)
    s.update(rows_requested=rows, hot_factor=hot_factor, seed=seed, path=str(out),
             generate_seconds=round(elapsed, 2))
    write_json(f"{out}/_manifest.json", s)
    return s


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=10_000_000)
    ap.add_argument("--out", default=str(DATA / "bronze_10m"))
    ap.add_argument("--hot-factor", type=float, default=20.0)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--cores", type=int, default=8)
    a = ap.parse_args()
    spark = get_spark(a.cores, "generate")
    print(generate(spark, a.rows, a.out, a.hot_factor, a.seed))
    spark.stop()
