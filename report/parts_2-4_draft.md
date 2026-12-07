# Parts 2–4: draft

> **Draft written with an AI assistant.** Rewrite it in your own words, cut it to fit your page budget (Parts 2–4 should take about 4–5 of the 8–10 pages), and be ready to defend every choice. Numbers come from `part1_sizing.py`, `design_numbers.py` and `results/`. Choices you may want to change are marked **[your call]**.

---

## Part 2: Architecture

**Design in one line:** two always-on hot paths read Kafka directly: a **live store aggregator** for dashboards and an **event-at-a-time fraud scorer**. A **medallion lakehouse** (Bronze → Silver → Gold on Delta Lake) is the exact system of record, and a **reconciler** MERGEs late data into Gold. Dashboards get a fast provisional number; finance gets an exact one. Both are labelled.

*Figure 1: `report/architecture.png`.* Each arrow shows burst throughput and that hop's latency budget. [P] marks a partitioning point.

### 2.1 Ingestion: Kafka

| Topic | Burst ev/s | MB/s | Partitions | Key | Why this key |
|---|---|---|---|---|---|
| pos.sales | 1,000 | 3.9 | 24 | store_id + register_id | 6,000 keys: the 20× store spreads over 12 keys; order kept per register |
| card.auth | 1,000 | 1.0 | 24 | card_token | fraud state is per card, so all of a card's swipes reach the same task |
| traffic.raw | 200 | 0.05 | 8 | store_id + entrance_id | resent readings land in the same partition |
| workforce | 12 | 0.01 | 3 | store_id + employee_id | |
| vendor.settled | 100 | 0.2 | 8 | order_id | |
| ref.cdc | few/min | – | 1, compacted | entity id | compaction keeps the latest version of each row |

**How the partition count is derived:** P = max(P_throughput, P_consumers) × growth.
- P_throughput = burst MB/s ÷ 1 MB/s planned per partition (conservative), which gives 4 for pos.sales.
- P_consumers = 8, one partition per core of the 8-core consumer job.
- Growth = 3×, applied only to topics where 3× the traffic would exceed one partition.

That gives 24 for pos.sales and card.auth and 8 for the small topics. The count is chosen up front because increasing it later remaps keys to partitions and breaks per-key ordering.

**Durability and retention:** RF = 3, `min.insync.replicas` = 2, `acks=all`, idempotent producers (so Kafka itself adds no duplicates). Retention is **7 days**, enough to replay a week for recovery or reprocessing, at 624 GB of broker disk including replication. Bronze holds the 2-year history.

### 2.2 Processing

| Job | Input → output | State | Trigger | Cluster |
|---|---|---|---|---|
| J1 Bronze ingest | all topics → bronze_* | none | 10 s | shared, 1–2 cores |
| J2 Live aggregator | pos, traffic, workforce → serving DB and Gold (provisional) | dedup on event_id within a 10-min watermark; 15-min windows; RocksDB with changelog checkpointing; **8 state partitions** | **1 s** | 2 workers × 4 cores, autoscale to 4 workers |
| J3 Fraud scorer | card.auth → fraud.alerts | per-card velocity, last 10 min | event-at-a-time | 2 nodes (Flink or Kafka Streams) **[your call]** |
| J4 Silver builder | bronze → silver_*, quarantine_* | none: dedup is a MERGE on event_id | 1 min | shared |
| J5 Reconciler | late Silver rows → Gold MERGE; nightly close | none | 5 min, plus nightly | job cluster |

**Processing rate exceeds burst arrival.** This was measured, not assumed (`results/e5b_trigger_tuning.csv`):
- With J2's settings (1 s trigger, 8 state partitions, changelog checkpointing), 8 local cores processed **44,914 rows/s at a 25,000 rows/s input**, against a burst arrival of 2,312 events/s. That is **19× headroom**. At the burst rate itself, the p95 batch took 0.48 s, under the 1 s trigger.
- Cloud vCPUs differ from the M4 laptop, which is why the design keeps this much headroom.

**Why a 1 s trigger and why 8 state partitions.** With the 5 s trigger from E5, waiting for the next batch alone is 4.75 s at p95, so the dashboard budget comes to 6.9 s, over the 5 s target. With a 1 s trigger and default settings, each batch took 0.92 s even when nearly empty, so it only barely kept up. Every state partition commits a checkpoint on every batch, so cutting from 16 to 8 partitions and turning on changelog checkpointing brought the batch down to 0.42 s. The trade-off: the state partition count is fixed when the job first starts, and it caps the stateful stage at 8 parallel tasks.

**Why J3 is not Spark micro-batch.** Even a 1 s trigger spends up to about 1 s just waiting for the next batch, which uses up the whole p99 1 s fraud budget. An event-at-a-time engine has no batch wait. Budget: 0.10 s processor→Kafka + 0.05 s poll + 0.10 s scoring + 0.15 s alert delivery = **0.40 s**.

### 2.3 Storage: medallion tables (Delta Lake)

| Layer | Tables | Layout | Written by | Read by |
|---|---|---|---|---|
| Bronze | bronze_<topic>: raw payload *string* plus Kafka topic, partition, offset and ingest time | cluster by ingest_date | J1 (append-only) | J4, replay, audit |
| Silver | silver_sales, silver_line_items, silver_traffic, silver_workforce, silver_vendor_sales; quarantine_<table> | liquid clustering (event_date, store_id) | J4 | J5, data science, ad-hoc BI |
| Gold | gold_store_15min (status: provisional / final), gold_store_daily (status: final / restated), gold_staffing_15min | liquid clustering (store_id, window_start) | J5 (exact), J2 (provisional) | dashboards, BI, finance |

All money columns are `DECIMAL(10,2)`. The prototype checks that Gold revenue equals Silver revenue to the cent (`pipeline.py --check`). Retention: 2 years in all layers. Compressed size is about 4.5 TB for 2 years (Part 1), so keeping Bronze for replay is affordable.

### 2.4 Serving and reconciliation

- **Fresh dashboards.** J2 upserts the store's open 15-minute windows (≤ 1,000 rows per batch) into a small Postgres table keyed by (store_id, window_start); Databricks Lakebase is one option **[your call]**. Dashboards poll it every second.
  - Budget: 0.20 s register→Kafka + 0.95 s batch wait + 0.48 s batch + 0.30 s upsert + 0.95 s poll wait + 0.20 s query = **3.1 s p95**, against the 5 s target.
  - That sum is conservative, because the p95s of separate hops rarely all happen at once.
- **Fast 90-day queries.** gold_store_15min for 90 days is only 500 × 56 × 90 = **2.5 M rows**, which a Databricks SQL warehouse scans in well under 3 s. Liquid clustering on store_id means a single-store query skips most files. Line-item questions go to pre-aggregated Gold tables, not Silver.
- **Late vendor data → exact daily totals.**
  - J5 runs every 5 minutes. It finds the (store, window) keys touched by Silver rows that arrived late (vendor rows, and POS rows past J2's watermark), recomputes those windows from Silver, and MERGEs them into Gold.
  - Worst-case visibility is 10 s (J1) + 1 min (J4) + 5 min (J5 trigger) + about 1 min (run) ≈ **7 min**, against the 15 min target.
  - Because each window is recomputed rather than incremented, re-running J5 gives the same result.
  - The daily close runs at D+1 02:00, after the normal 2 h vendor lateness. Totals are marked *final* and compared with the finance settlement file per store. The rare 24 h vendor record triggers a *restated* version.

### 2.5 Governance (Unity Catalog)

- **Card data.** Card numbers are tokenized by the processor and never enter the platform. If a full card number ever appears in a payload, J1 replaces it with a salted hash before writing Bronze, so it never reaches storage. Silver keeps `card_token` and `last4`. A **column mask** shows `last4` only to the fraud group.
- **Who sees what.**
  - A **row filter** on store_id limits store managers to their own stores, using a manager-to-stores mapping table.
  - Finance and leadership see all stores.
  - Only data engineers can read Bronze.
  - Fraud analysts get a separate schema.
- **Lineage.** Unity Catalog records table- and column-level lineage automatically for Spark and SQL workloads. For record-level lineage, every Silver row carries its Kafka topic, partition and offset from Bronze, so any Gold number can be traced back to source events.

### 2.6 Alternatives considered

| Design | Latency | Correctness | Complexity | Cost |
|---|---|---|---|---|
| **Chosen:** Kappa-style streaming plus Delta MERGE reconciliation | 3.1 s dashboards; 0.4 s fraud | exact (MERGE dedup, recomputed windows, DECIMAL) | medium: one codebase, 5 jobs | autoscaling, about 2,040 node-h/month |
| **Lambda:** nightly batch layer + separate speed layer | fast and slow paths similar to ours | exact after the nightly batch only; late data waits up to 24 h, failing the 15 min target | high: the same logic written twice, and the two results can drift | runs both layers |
| **Pure streaming with a 2 h watermark** | dashboards stay fast, but windows only become final after 2 h | can't handle the rare 24 h vendor record; one bad watermark loses data | low | state is 12× larger (about 1 GB vs 86 MB at burst) |
| **Warehouse micro-batch ELT** (scheduled SQL every 1–5 min) | 1–5 min, failing both the 5 s and 1 s targets | exact | low | low |

---

## Part 3: Correctness under failure

### 3.1 Late data

- **Event time, not processing time.** Every window is keyed by `event_time`, the time on the register. A sale from 14:59 belongs in the 14:45 window even if it arrives at 15:20.
- **Watermark sizing.** Normal delay is seconds; offline stores and the vendor feed are up to 2 h late. J2's watermark is **10 min**:

  | Watermark | Dedup state at burst (1,000 ev/s × 150 B) | Windows final after |
  |---|---|---|
  | 2 min | 17 MB | 2 min |
  | **10 min** | **86 MB** | **10 min** |
  | 30 min | 258 MB | 30 min |
  | 120 min | 1,030 MB | 2 h |

  Window state is negligible: 500 stores × ≤ 2 open windows ≈ 200 KB.

- **Records past the watermark are not lost.** Only J2's *provisional* aggregate drops them. J1 has no watermark, so every record reaches Bronze. J4 MERGEs it into Silver, and J5 recomputes its window in Gold within about 7 minutes. Replay comes from Kafka (7 days) or Bronze (2 years).
- **Backfill.** Rerun J5 over a date range. It recomputes and MERGEs, so it's safe to repeat.
- **Cost:** about 86 MB of state, plus one MERGE every 5 minutes touching a few hundred keys.

### 3.2 Duplicates and exactly-once

- **Unique key:** `event_id = store_id + register_id + register sequence number`, assigned *at the register*. A Kafka offset can't be the key, because a resent event gets a new offset.
- **Where duplicates are removed:**
  - Kafka idempotent producers remove producer-retry duplicates.
  - J2's `dropDuplicatesWithinWatermark` removes them for dashboards (provisional, bounded state).
  - J4's insert-only MERGE on event_id removes them exactly, with no time limit. The prototype generated 2.0% duplicates and Silver held exactly 10,000,000 unique events.
- **End-to-end exactly-once needs three pieces together:**
  1. A **replayable source.** Kafka offsets for each micro-batch are written to the checkpoint's offset log *before* processing.
  2. **Deterministic processing,** with state restored from the checkpoint for that batch.
  3. **Idempotent sinks.** The Delta sink records (query id, batch id) and skips a batch it has already committed. MERGE and the serving-DB upsert are keyed, so writing the same batch twice gives the same rows.

  Any worker can fail at any point: a batch is either replayed exactly or skipped as already committed.
- **Cost:** checkpoint I/O on every batch (measured 0.4–0.9 s per batch, Part 4), dedup state, and MERGE joins. That's why Silver is clustered on event_date.

### 3.3 Schema change: a sensor field changes from integer to decimal or NULL

- **Raw data is kept.** Bronze stores the payload as a string, so no reading is ever lost or misread.
- **Detection:**
  - A schema registry (BACKWARD compatibility) rejects or flags new producer schemas.
  - J4 parses with an explicit schema and keeps unexpected fields in `_rescued_data`.
  - Alert if quarantined or rescued rows exceed 0.5% per hour, or if a new `firmware_version` appears.
- **Handling:**
  - Silver's `people_count` column is `DECIMAL(10,2)` from day one, so integer → decimal is a widening change, not a breaking one.
  - `try_cast` handles both formats.
  - `NULL` is a valid reading (sensor offline). It's kept and flagged `is_missing`, not guessed at.
  - Non-numeric values go to `quarantine_traffic` with `reason_code = 'BAD_TYPE'`.
  - Nothing is dropped silently: Silver + quarantine = Bronze.

### 3.4 Failure traces

- **Executor crash during a J2 batch.**
  1. The driver sees the lost executor and re-runs its tasks elsewhere, recomputing any lost shuffle output from lineage.
  2. The batch's Kafka offsets are already in the offset log, so the same records are re-read.
  3. State loads from the last committed RocksDB checkpoint.
  4. The sink commit happens only after every task succeeds, so nothing partial is visible.
  
  Recovery takes seconds, with no loss or duplicates.
- **Driver restart.**
  1. The job restarts (Databricks job retry, about 1–3 min) and reads the checkpoint.
  2. Batch N is in the offset log but not the commit log, so it re-runs with exactly the same offsets.
  3. The Delta sink sees batch N's id. If N was already committed, it's skipped; otherwise it's written once.
  4. The backlog from the outage drains quickly (Part 4: a 5 min backlog takes 16 s).
  
  Total is under 5 min, meeting the recovery target.
- **A store reconnects after 30 minutes offline.**
  1. The registers buffered sales locally, each with its event_id and original event_time, and now upload about 360 sales (3,600 during a burst). That's trivial load.
  2. Sales from the last 10 minutes are inside J2's watermark and update the dashboard normally. Older ones are dropped by J2 only.
  3. J1, J4 and J5 bring them into Gold within about 7 minutes.
  4. If the upload is retried, event_id dedup makes it harmless.
  5. Meanwhile, a per-store heartbeat marks the store "offline" on dashboards, so managers don't read missing sales as zero sales.

---

## Part 4: Performance engineering

Each item names the bottleneck, the technique, and how it's measured.

### 4.1 Bursts
- **Bottleneck:** J2's batch duration compared with the trigger interval.
- **Techniques:**
  - **Buffering:** Kafka's 7-day retention absorbs any spike.
  - **Rate limit:** `maxOffsetsPerTrigger` = 20,000 per 1 s batch keeps each batch bounded. 25,000 rows took 0.55 s in E5b, so a backlog can't make one huge batch that blows the latency budget.
  - **Autoscaling:** add workers when consumer lag exceeds 30 s or batch duration exceeds 0.8 × the trigger for 3 batches in a row. Note that the stateful stage can't go past 8 parallel tasks because of the fixed state partitions; extra cores only help the stateless stages.
- **Drain time,** T = backlog ÷ (capacity − arrival):

  | Outage at burst | Backlog | Tuned 8 cores (44.9k/s) | Rate-limited 20k/s | 1 core (10k/s) |
  |---|---|---|---|---|
  | 1 min | 139 k | 3 s | 8 s | 18 s |
  | 5 min | 693 k | 16 s | 39 s | 90 s |
  | 30 min | 4.2 M | 98 s | 235 s | 541 s |

- **Measure:** `StreamingQueryProgress` (inputRowsPerSecond vs processedRowsPerSecond, durationMs, stateOperators.memoryUsedBytes) and Kafka consumer lag.

### 4.2 Skew
- **What it looks like in the Spark UI:** the 20× store's shuffle partition shows as one task whose max duration and shuffle-read size are far above the median, and one long bar in the event timeline.
  - E4 baseline: max 300 ms vs median 112 ms, a **2.68× ratio**.
- **Mitigations, measured** (same rows and revenue in all three):

  | Mode | Join tasks | Max / median | Runtime |
  |---|---|---|---|
  | Baseline | 64 | 2.68× | 5.34 s |
  | AQE skew join | 68 (hot partition split) | 2.07× | **4.21 s (−21%)** |
  | Salting, 16 salts | 64 | **1.41×** | 4.77 s (−11%) |

  Salting balances tasks best but runs slower than AQE: it copies the store table 16× and adds shuffle work. AQE needed no code changes, but its default thresholds (256 MB, 5×) are sized for production data and had to be lowered for the lab.
- **In the actual design,** skew barely matters:
  - The store join is a *broadcast*, so it has no shuffle.
  - Aggregation pre-aggregates within each task before the shuffle, so the hot store contributes one partial row per task.
  - The Kafka key spreads the hot store over 12 registers.

### 4.3 Joins
- **Broadcast** reference tables smaller than a few hundred MB that every task needs:
  - stores: 500 rows, about 30 KB
  - staffing plans
  - products: about 100k SKUs × 200 B ≈ 20 MB, an assumption
  
  Raise `autoBroadcastJoinThreshold` to 64 MB or use an explicit hint. Never broadcast tables that grow without limit, such as customers. Fact-to-fact joins (sales ↔ card auth) need a shuffle, or a stream-stream join with watermarks on both sides.
- **How AQE changes the plan at run time,** using real sizes measured at each stage boundary:
  1. It switches a sort-merge join to a broadcast join when a side turns out small after filtering.
  2. It merges tiny shuffle partitions. E3 shows why: with merging off, a fixed 2,000 partitions ran 3× slower than 32 (55.6 s vs 18.3 s, about 5–13 ms per extra task).
  3. It splits skewed partitions (E4: 64 → 68 tasks).
- **Measure:** `explain('formatted')` shows `AdaptiveSparkPlan isFinalPlan=true` and `BroadcastHashJoin`, and the SQL tab shows coalesced partitions.
- **Related finding, an unshared shuffle.** The Spark UI showed Bronze scanned twice and 1 GB shuffled twice, because two writes reused one lazy DataFrame. Persisting it cut the 8-core run from **32.3 s to 20.0 s**.

### 4.4 Layout
- **Gold is small** (about 28k rows/day). Partitioning by date would create 730 tiny partitions of about 1 MB each, the small-file problem. Instead, Gold uses **liquid clustering on (store_id, window_start)**.
- **Silver** (about 5 M sales and 40 M line items a day) uses liquid clustering on (event_date, store_id). Data skipping uses per-file min/max statistics, so a one-store, 90-day query reads only files whose store_id range includes that store.
- **Compaction.** The streaming jobs commit up to 1,440 times a day (J4) or more (J2), each adding small files. Turn on optimized writes and auto-compaction, run `OPTIMIZE` nightly, and `VACUUM` with 7-day retention.
- **Measure:** `DESCRIBE DETAIL` (numFiles, average file size) before and after, plus files pruned and bytes read in the query profile, and the 90-day query time against the 3 s target.

### 4.5 Cost

| Plan | Node-hours / month |
|---|---|
| Always on, sized for burst (4 workers + driver, 24×7) | 3,600 |
| **Autoscaling:** driver + 2 workers while open, 1 overnight, +2 during the 3 h burst | **2,040 (43% less)** |
| Plus fixed: fraud scorer (2 nodes) and Kafka (3 brokers) | 1,440 + 2,160 |

Multiply by a node price and state it **[your call:** Databricks DBU rate × DBU/h + VM price for your chosen instance type**]**. Peak and burst throughput (2,312 events/s) fit in 1–2 cores by measurement. The cluster is sized for **latency** (1 s trigger), **fault tolerance** (≥ 2 workers) and **drain time**, not raw throughput.

---

### Assumptions added in Parts 2–4 (list them in the report)
- 1 MB/s planned per Kafka partition
- 3× growth headroom
- 150 B per dedup state key
- 100k products at 200 B each
- Hop latencies that weren't measured: Kafka produce, upsert, poll, query, fraud scoring
- Store hours 14 h/day
- 30 burst days per year
- Laptop measurements standing in for cloud vCPUs, covered by ≥ 19× headroom

## Bonus: a late vendor record corrects a Gold total

`part5/late_data_demo.py` runs J4 and J5 from section 2.4 on real Delta tables (delta-spark 4.0, local). Output: `results/bonus_late_data.txt`; checks: `results/bonus_late_data.json`.

- **Setup.** Silver and Gold are built from 200k POS sales and 5,000 on-time vendor orders. Gold has 27,971 windows, all *provisional*.
- **The late batch (2 h late).** 252 rows: 200 new orders, one order for store 42 at 12:05 for $149.99 sent twice, and 50 orders Silver already has. Only 201 orders are new, worth $30,595.73.
- **J4** MERGEs insert-only on order_id: Silver grows by exactly 201 rows.
- **J5** reads the Silver change data feed, finds 200 touched (store, window) keys, recomputes only those from Silver and MERGEs them into Gold. 200 of 27,971 windows change.

| Store 42, 12:00–12:15 | sales | revenue | status |
|---|---|---|---|
| Gold v0, before the late batch | 7 | $543.30 | provisional |
| Gold v1, after J5 | 8 | $693.29 (+$149.99 exactly) | provisional |
| Gold v3, after the daily close | 8 | $693.29 | final |

- **Exactness.** Gold's total revenue rose by exactly $30,595.73 (DECIMAL arithmetic), and the reconciled Gold equals a full recompute from Silver, row for row.
- **Failure cases.**
  - J5 crashing before saving its checkpoint is simulated by re-running it from the old version. Gold doesn't change, because windows are recomputed, not incremented.
  - The vendor re-sending the whole batch adds no Silver rows and touches no window.
- **Restatement.** After the daily close marks every window *final*, a record 24 h late changes exactly one window (store 7, 21:30) to *restated*; the other 27,970 stay final.
- **Audit.** Delta time travel (`VERSION AS OF 0`) still returns $543.30, so finance can see what was reported before each correction.

All 14 checks pass.
