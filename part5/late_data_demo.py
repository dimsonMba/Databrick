"""Bonus demo: a late vendor record corrects a Gold total, exactly and only once.

Runs the J4 -> J5 path of the design (report/parts_2-4_draft.md, section 2.4) on
real Delta tables:

  1. Build Silver and Gold from 200k POS sales + 5,000 on-time vendor orders.
     Gold windows are labelled 'provisional'.
  2. A vendor batch arrives 2 h late: 200 new orders, one hand-made order for
     store 42 at 12:05 (149.99), that order sent twice, and 50 orders we already
     have (the vendor re-sends them).
  3. J4 MERGEs the batch into silver_vendor_sales, insert-only on order_id, so
     re-sent orders and the in-batch copy are dropped.
  4. J5 reads the Silver change data feed, finds the (store, 15-min window) keys
     that changed, recomputes only those windows from Silver and MERGEs them into Gold.
  5. Failure checks: J5 re-run from the same version (crash before it saved its
     checkpoint), and the whole late batch delivered again. Gold must not change.
  6. Daily close marks the day 'final'. A record 24 h late then restates one
     window ('restated'); every other window stays final.

Every claim is checked and written to results/bonus_late_data.json.

  .venv/bin/python part5/late_data_demo.py
"""
import json
import shutil
from decimal import Decimal

from pyspark.sql import functions as F

from common import DATA, RESULTS, ROOT, get_spark, write_json
from generate_data import DAY_START, OPEN_SECONDS, STORES, sales_df
from pipeline import silver_enriched, valid

LAKE = DATA / "demo_lake"
P = {name: str(LAKE / name) for name in
     ("bronze_pos", "silver_sales", "silver_vendor_sales", "gold_store_15min")}
KEY = ["store_id", "window_start"]
VALUES = ["sales", "revenue", "items"]
TARGET = {"store_id": 42, "window_start": "2026-12-24 12:00:00"}
LATE_ORDER = ("v-late-0042", 42, "2026-12-24 12:05:00", "2026-12-24 14:05:00", "149.99", 3)
VERY_LATE = ("v-vlate-0007", 7, "2026-12-24 21:40:00", "2026-12-25 22:00:00", "88.10", 2)

DELTA = {
    "spark.jars.packages": "io.delta:delta-spark_2.13:4.0.0",
    "spark.jars.ivy": str(ROOT / ".tmp" / "ivy"),
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    # every new table records row-level changes, so J5 can find what is new
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed": "true",
}


# --------------------------------------------------------------------------- data
def vendor_orders(spark, first_id, n, seed, late_s=None, avoid_store=None):
    """Vendor (online, picked up in store) orders; ingest 1 min-2 h after the sale,
    or exactly `late_s` seconds after it."""
    day0 = F.unix_timestamp(F.lit(DAY_START).cast("timestamp"))
    store = (F.col("id") * 7919 % STORES).cast("int")
    if avoid_store is not None:
        store = F.when(store == avoid_store, F.lit(avoid_store + 1)).otherwise(store)
    delay = F.lit(late_s) if late_s else 60 + F.floor(F.rand(seed + 1) * 7140)
    return (spark.range(first_id, first_id + n)
            .select(F.format_string("v-%07d", "id").alias("order_id"),
                    store.alias("store_id"),
                    F.timestamp_seconds(day0 + F.floor(F.rand(seed) * OPEN_SECONDS)).alias("event_time"),
                    F.round(10 + F.rand(seed + 2) * 290, 2).cast("decimal(10,2)").alias("amount"),
                    (1 + F.floor(F.rand(seed + 3) * 10)).cast("int").alias("n_items"))
            .withColumn("ingest_time", F.timestamp_seconds(F.unix_timestamp("event_time") + delay)))


def one_order(spark, row):
    oid, store, et, it, amount, items = row
    return spark.createDataFrame([(oid, store, et, it, amount, items)],
                                 "order_id string, store_id int, et string, it string, "
                                 "amount string, n_items int") \
        .select("order_id", "store_id", F.col("et").cast("timestamp").alias("event_time"),
                F.col("amount").cast("decimal(10,2)").alias("amount"), "n_items",
                F.col("it").cast("timestamp").alias("ingest_time"))


# --------------------------------------------------------------------------- jobs
def stores(spark):
    return spark.read.parquet(str(DATA / "stores")).select("store_id", "region")


def silver_union(spark, keys=None):
    """All exact sales (POS + vendor) with their 15-min window; optionally only `keys`."""
    pos = spark.read.format("delta").load(P["silver_sales"]) \
        .select("store_id", "event_time", "amount", "n_items")
    ven = spark.read.format("delta").load(P["silver_vendor_sales"]) \
        .select("store_id", "event_time", "amount", "n_items")
    df = pos.unionByName(ven).withColumn("window_start", F.window("event_time", "15 minutes").start)
    if keys is not None:
        df = df.join(F.broadcast(keys), KEY, "left_semi")       # only the touched windows
    return df


def aggregate(spark, df):
    return (df.groupBy(*KEY)
            .agg(F.count("*").alias("sales"), F.sum("amount").alias("revenue"),
                 F.sum("n_items").alias("items"))
            .join(F.broadcast(stores(spark)), "store_id")
            .withColumn("window_end", F.col("window_start") + F.expr("INTERVAL 15 MINUTES")))


def j4_merge_vendor(spark, batch):
    """J4: insert-only MERGE on order_id. Re-sent orders and in-batch copies are no-ops."""
    from delta.tables import DeltaTable
    (DeltaTable.forPath(spark, P["silver_vendor_sales"]).alias("t")
     .merge(batch.dropDuplicates(["order_id"]).alias("s"), "t.order_id = s.order_id")
     .whenNotMatchedInsertAll()
     .execute())
    return table_version(spark, P["silver_vendor_sales"])


def j5_reconcile(spark, since):
    """J5: windows touched by Silver inserts after version `since[table]` are recomputed
    from Silver and MERGEd into Gold. Returns (new checkpoint, touched keys, gold version)."""
    from delta.tables import DeltaTable
    touched, new_since = None, dict(since)
    for table, v in since.items():
        latest = table_version(spark, P[table])
        new_since[table] = latest
        if latest <= v:
            continue
        ch = (spark.read.format("delta").option("readChangeFeed", "true")
              .option("startingVersion", v + 1).option("endingVersion", latest).load(P[table])
              .filter(F.col("_change_type") == "insert")
              .select("store_id", F.window("event_time", "15 minutes").start.alias("window_start")))
        touched = ch if touched is None else touched.unionByName(ch)
    if touched is None:
        return new_since, 0, table_version(spark, P["gold_store_15min"])
    touched = touched.distinct().cache()
    n = touched.count()
    if n:
        fresh = aggregate(spark, silver_union(spark, touched))
        changed = " OR ".join(f"g.{c} <> u.{c}" for c in VALUES)
        (DeltaTable.forPath(spark, P["gold_store_15min"]).alias("g")
         .merge(fresh.alias("u"), "g.store_id = u.store_id AND g.window_start = u.window_start")
         .whenMatchedUpdate(condition=changed, set={
             **{c: f"u.{c}" for c in VALUES},
             "status": "CASE WHEN g.status = 'provisional' THEN 'provisional' ELSE 'restated' END",
             "updated_at": "current_timestamp()"})
         .whenNotMatchedInsert(values={
             **{c: f"u.{c}" for c in KEY + VALUES + ["region", "window_end"]},
             "status": "'provisional'", "updated_at": "current_timestamp()"})
         .execute())
    touched.unpersist()
    return new_since, n, table_version(spark, P["gold_store_15min"])


def daily_close(spark, day):
    from delta.tables import DeltaTable
    DeltaTable.forPath(spark, P["gold_store_15min"]).update(
        condition=F.to_date("window_start") == F.lit(day),
        set={"status": F.lit("final"), "updated_at": F.current_timestamp()})
    return table_version(spark, P["gold_store_15min"])


# --------------------------------------------------------------------------- helpers
def table_version(spark, path):
    return spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()["version"]


def gold_at(spark, version=None):
    r = spark.read.format("delta")
    if version is not None:
        r = r.option("versionAsOf", version)
    return r.load(P["gold_store_15min"])


def target_row(spark, version=None):
    row = (gold_at(spark, version)
           .filter((F.col("store_id") == TARGET["store_id"]) &
                   (F.col("window_start") == F.lit(TARGET["window_start"]).cast("timestamp")))
           .select(*VALUES, "status").first())
    return row.asDict() if row else None


def totals(df):
    r = df.agg(F.sum("sales").alias("sales"), F.sum("revenue").alias("revenue")).first()
    return r["sales"], r["revenue"]


def n_changed(spark, v_old, v_new):
    """Windows whose numbers differ between two Gold versions (both directions)."""
    a = gold_at(spark, v_old).select(*KEY, *VALUES)
    b = gold_at(spark, v_new).select(*KEY, *VALUES)
    return b.exceptAll(a).count(), a.exceptAll(b).count()


def same_as_full_recompute(spark):
    inc = gold_at(spark).select(*KEY, *VALUES)
    full = aggregate(spark, silver_union(spark)).select(*KEY, *VALUES)
    return inc.exceptAll(full).count() == 0 and full.exceptAll(inc).count() == 0


def show(label, row):
    print(f"  {label:<44} sales {row['sales']:>3}  revenue {str(row['revenue']):>9}  "
          f"items {row['items']:>4}  {row['status']}")


# --------------------------------------------------------------------------- demo
def main():
    spark = get_spark(4, "late-data-demo", extra=DELTA)
    shutil.rmtree(LAKE, ignore_errors=True)
    checks, log = {}, {}

    print("1. Build the lake: 200k POS sales + 5,000 on-time vendor orders")
    sales_df(spark, 200_000, files=8).write.parquet(P["bronze_pos"])
    pos = silver_enriched(spark, P["bronze_pos"]).filter(valid())
    pos.write.format("delta").save(P["silver_sales"])
    vendor_orders(spark, 0, 5000, seed=7).write.format("delta").save(P["silver_vendor_sales"])
    aggregate(spark, silver_union(spark)) \
        .withColumn("status", F.lit("provisional")).withColumn("updated_at", F.current_timestamp()) \
        .write.format("delta").save(P["gold_store_15min"])
    since = {t: table_version(spark, P[t]) for t in ("silver_sales", "silver_vendor_sales")}
    g0 = table_version(spark, P["gold_store_15min"])
    before = target_row(spark)
    s0, r0 = totals(gold_at(spark))
    vendor_rows0 = spark.read.format("delta").load(P["silver_vendor_sales"]).count()
    show(f"Gold v{g0}: store 42, 12:00-12:15", before)

    print("\n2. Late vendor batch (2 h late): 200 new + 1 store-42 order x2 + 50 re-sent")
    resent = vendor_orders(spark, 0, 50, seed=7) \
        .withColumn("ingest_time", F.col("ingest_time") + F.expr("INTERVAL 2 HOURS"))
    new = vendor_orders(spark, 5000, 200, seed=11, late_s=7200, avoid_store=42)
    mine = one_order(spark, LATE_ORDER)
    batch = new.unionByName(mine).unionByName(mine).unionByName(resent).cache()
    # what a correct system must add: orders in the batch that Silver does not have yet
    existing = spark.read.format("delta").load(P["silver_vendor_sales"]).select("order_id")
    really_new = batch.dropDuplicates(["order_id"]).join(existing, "order_id", "left_anti")
    exp_rows, exp_rev = really_new.agg(F.count("*"), F.sum("amount")).first()
    print(f"  batch rows {batch.count()}, new orders {exp_rows}, new revenue {exp_rev}")

    print("\n3. J4: insert-only MERGE into silver_vendor_sales")
    j4_merge_vendor(spark, batch)
    vendor_rows1 = spark.read.format("delta").load(P["silver_vendor_sales"]).count()
    checks["j4_inserted_only_new_orders"] = vendor_rows1 - vendor_rows0 == exp_rows
    print(f"  silver_vendor_sales: {vendor_rows0} -> {vendor_rows1} rows (+{vendor_rows1 - vendor_rows0})")

    print("\n4. J5: change feed -> touched windows -> recompute -> MERGE into Gold")
    since_before_j5 = dict(since)
    since, touched, g1 = j5_reconcile(spark, since)
    after = target_row(spark)
    s1, r1 = totals(gold_at(spark))
    added, removed = n_changed(spark, g0, g1)
    show(f"Gold v{g0} (before): store 42, 12:00-12:15", before)
    show(f"Gold v{g1} (after):  store 42, 12:00-12:15", after)
    print(f"  windows touched {touched}; windows changed {added} (of {gold_at(spark).count()})")
    print(f"  Gold total revenue {r0} -> {r1} (+{r1 - r0}); expected +{exp_rev}")
    checks.update({
        "target_window_revenue_up_by_exactly_149.99": after["revenue"] - before["revenue"] == Decimal("149.99"),
        "target_window_sales_up_by_1": after["sales"] - before["sales"] == 1,
        "gold_revenue_up_by_exactly_new_orders": r1 - r0 == exp_rev,
        "gold_sales_up_by_new_orders": s1 - s0 == exp_rows,
        "only_touched_windows_changed": added <= touched and removed <= touched,
        "gold_equals_full_recompute": same_as_full_recompute(spark),
    })

    print("\n5a. Crash before J5 saved its checkpoint: run J5 again from the old version")
    _, _, g2 = j5_reconcile(spark, since_before_j5)
    checks["j5_rerun_changes_nothing"] = n_changed(spark, g1, g2) == (0, 0)
    print(f"  Gold v{g1} -> v{g2}: changed windows {n_changed(spark, g1, g2)}")

    print("5b. Vendor re-sends the whole late batch")
    j4_merge_vendor(spark, batch)
    since, touched_b, g3 = j5_reconcile(spark, since)
    vendor_rows2 = spark.read.format("delta").load(P["silver_vendor_sales"]).count()
    checks["redelivery_adds_no_rows"] = vendor_rows2 == vendor_rows1
    checks["redelivery_touches_no_window"] = touched_b == 0 and n_changed(spark, g2, g3) == (0, 0)
    print(f"  silver_vendor_sales still {vendor_rows2} rows; windows touched {touched_b}")

    print("\n6. Daily close at 2026-12-25 02:00, then a record 24 h late")
    g4 = daily_close(spark, "2026-12-24")
    j4_merge_vendor(spark, one_order(spark, VERY_LATE))
    since, touched_c, g5 = j5_reconcile(spark, since)
    status = {r["status"]: r["count"] for r in gold_at(spark).groupBy("status").count().collect()}
    # format in Spark (UTC); collect() would shift timestamps to the laptop's time zone
    restated = (gold_at(spark).filter(F.col("status") == "restated")
                .withColumn("window_start", F.date_format("window_start", "yyyy-MM-dd HH:mm"))
                .select("store_id", "window_start", *VALUES, "status").first().asDict())
    print(f"  statuses after the restatement: {status}")
    print(f"  restated: store {restated['store_id']} {restated['window_start']} "
          f"revenue {restated['revenue']}")
    checks.update({
        "very_late_restates_exactly_one_window": status.get("restated") == 1 and restated["store_id"] == 7,
        "other_windows_stay_final": status.get("final") == sum(status.values()) - 1,
        "gold_equals_full_recompute_after_restatement": same_as_full_recompute(spark),
    })

    print("\n7. Audit: Delta time travel still shows every earlier answer")
    history = {f"v{v}": target_row(spark, v) for v in (g0, g1, g4)}
    checks["time_travel_shows_old_value"] = history[f"v{g0}"]["revenue"] == before["revenue"]
    for v, row in history.items():
        show(f"VERSION AS OF {v[1:]}: store 42, 12:00-12:15", row)
    hist = spark.sql(f"DESCRIBE HISTORY delta.`{P['gold_store_15min']}`") \
        .select("version", "operation", "operationMetrics").orderBy("version").collect()
    for h in hist:
        m = h["operationMetrics"] or {}
        print(f"  v{h['version']} {h['operation']:<7} updated {m.get('numTargetRowsUpdated', m.get('numUpdatedRows', '-')):>5}"
              f"  inserted {m.get('numTargetRowsInserted', m.get('numOutputRows', '-')):>6}")

    ok = all(checks.values())
    print("\nChecks:")
    for k, v in checks.items():
        print(f"  {'PASS' if v else 'FAIL'}  {k}")
    print("ALL PASS" if ok else "SOME CHECKS FAILED")

    def j(x):
        return json.loads(json.dumps(x, default=str))
    write_json(RESULTS / "bonus_late_data.json", j({
        "checks": checks, "all_pass": ok,
        "late_batch": {"rows": batch.count(), "new_orders": exp_rows, "new_revenue": exp_rev},
        "windows_touched": touched, "gold_windows": gold_at(spark).count(),
        "target_window": {"before": before, "after": after},
        "gold_total_revenue": {"before": r0, "after": r1},
        "statuses_after_restatement": status, "restated_window": restated,
        "gold_history": [{"version": h["version"], "operation": h["operation"],
                          "metrics": h["operationMetrics"]} for h in hist],
    }))
    spark.stop()
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
