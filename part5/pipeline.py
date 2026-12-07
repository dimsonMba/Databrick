"""Bronze -> Silver -> Gold batch pipeline.

  Bronze : raw POS events as generated (duplicates and late rows included)
  Silver : deduplicated on event_id (shuffle #1), enriched with the store table
           through a broadcast join (no shuffle), invalid rows sent to quarantine
  Gold   : sales, revenue and items per store per 15-minute window (shuffle #2)

Locally the tables are Parquet; on Databricks the same code writes Delta
(`.format("delta")`), which adds ACID commits, MERGE for late data and time travel.

Usage:
  .venv/bin/python part5/pipeline.py --bronze data/bronze_10m --cores 8 --check
"""
import argparse
import time
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import functions as F

from common import DATA, get_spark


def valid():
    return F.col("amount").isNotNull() & (F.col("amount") > 0) & F.col("region").isNotNull()


def silver_enriched(spark, bronze_path, stores_path=DATA / "stores"):
    bronze = spark.read.parquet(str(bronze_path))
    stores = spark.read.parquet(str(stores_path))
    # dropDuplicates keeps one arbitrary copy per event_id; copies here differ only
    # in ingest_time, so totals are identical whichever copy survives.
    dedup = bronze.dropDuplicates(["event_id"])
    return dedup.join(F.broadcast(stores), "store_id", "left")


def gold(silver_df):
    return (silver_df
            .groupBy("store_id", "region", F.window("event_time", "15 minutes").alias("w"))
            .agg(F.count("*").alias("sales"),
                 F.sum("amount").alias("revenue"),          # DECIMAL sum: exact
                 F.sum("n_items").alias("items"))
            .select("store_id", "region",
                    F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "sales", "revenue", "items"))


def run(spark, bronze_path, out_dir, persist=True):
    """Run the whole pipeline once; return wall-clock seconds per layer."""
    out = Path(out_dir)
    t0 = time.perf_counter()
    enriched = silver_enriched(spark, bronze_path)
    if persist:
        # Both writes below share the dedup shuffle. Without persist, Spark (lazy)
        # re-scans Bronze and re-shuffles ~1 GB for the second write (Spark UI).
        enriched = enriched.persist(StorageLevel.MEMORY_AND_DISK)
    enriched.filter(valid()).write.mode("overwrite").parquet(str(out / "silver_sales"))
    enriched.filter(~valid()).write.mode("overwrite").parquet(str(out / "quarantine_sales"))
    if persist:
        enriched.unpersist()
    t1 = time.perf_counter()
    gold(spark.read.parquet(str(out / "silver_sales"))) \
        .write.mode("overwrite").parquet(str(out / "gold_store_15min"))
    t2 = time.perf_counter()
    return {"silver_s": round(t1 - t0, 3), "gold_s": round(t2 - t1, 3), "total_s": round(t2 - t0, 3)}


def check(spark, bronze_path, out_dir):
    """Correctness checks: no duplicates survive, no sale is lost, Gold == Silver."""
    out = Path(out_dir)
    b = spark.read.parquet(str(bronze_path))
    s = spark.read.parquet(str(out / "silver_sales"))
    q = spark.read.parquet(str(out / "quarantine_sales"))
    g = spark.read.parquet(str(out / "gold_store_15min"))
    unique = b.select("event_id").distinct().count()
    s_rows, q_rows = s.count(), q.count()
    s_rev = s.agg(F.sum("amount")).first()[0]
    g_rev, g_sales = g.agg(F.sum("revenue"), F.sum("sales")).first()
    res = {
        "bronze_rows": b.count(), "unique_event_ids": unique,
        "silver_rows": s_rows, "quarantine_rows": q_rows,
        "silver_has_no_duplicates": s.select("event_id").distinct().count() == s_rows,
        "no_sale_lost": s_rows + q_rows == unique,
        "gold_sales_match_silver": g_sales == s_rows,
        "gold_revenue_match_silver_exactly": g_rev == s_rev,
        "total_revenue": str(g_rev),
        "gold_rows": g.count(),
    }
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--bronze", default=str(DATA / "bronze_10m"))
    ap.add_argument("--out", default=str(DATA / "lake"))
    ap.add_argument("--cores", type=int, default=8)
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args()
    spark = get_spark(a.cores, "pipeline")
    print("timings:", run(spark, a.bronze, a.out))
    if a.check:
        print("checks:", check(spark, a.bronze, a.out))
    spark.stop()
