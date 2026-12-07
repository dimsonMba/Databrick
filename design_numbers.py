"""
Parts 2-4: every sizing number in the design, derived from Part 1 and Part 5.

    python3 design_numbers.py

Inputs marked MEASURED come from results/ (Part 5 on an Apple M4 laptop);
cloud vCPUs differ, so the design keeps large headroom on top of them.
"""
import math

MB = 1024 * 1024

# ------------------------------------------------------------ from Part 1 (part1_sizing.py)
BURST = {  # topic: (events/s at burst, bytes/event, Kafka key)
    "pos.sales":      (1000, 4096, "store_id|register_id"),
    "card.auth":      (1000, 1024, "card_token"),
    "traffic.raw":    (200,  256,  "store_id|entrance_id"),
    "workforce":      (11.6, 512,  "store_id|employee_id"),
    "vendor.settled": (100,  2048, "order_id"),
}
PEAK_FACTOR = 0.1             # peak = burst / 10 for sales-driven topics
OPEN_HOURS = 14
BURST_TOTAL = sum(v[0] for v in BURST.values())

# ------------------------------------------------------------ MEASURED in Part 5
E5_RATE_8C = 100_000          # highest tested rate 8 cores kept up with (5 s trigger)
E5_RATE_1C = 10_000
# results/e5b_trigger_tuning.csv: 1 s trigger, 8 state partitions, changelog checkpointing
TUNED_CAPACITY = 44_914       # processed rows/s at 25k/s input (10x burst), 8 cores
E5_BATCH_P95_S = 0.483        # p95 micro-batch duration at burst rate (2,500/s)
E3_BEST_PARTITIONS_8C = 32    # fastest shuffle partition count at 8 cores (batch)
STATE_PARTITIONS = 8          # streaming: each one commits a checkpoint every batch

# ------------------------------------------------------------ ASSUMPTIONS (state in report)
PARTITION_MBPS = 1.0          # conservative write throughput we plan per Kafka partition
GROWTH = 3                    # headroom: more stores, bigger bursts, more consumers later
REPLICATION = 3
KAFKA_RETENTION_DAYS = 7      # replay window for recovery and reprocessing
WATERMARK_MIN = 10            # live dashboard watermark (Part 3 justifies it)
STATE_BYTES_PER_KEY = 150     # RocksDB: event_id (~26 B) + timestamp + overhead
CLUSTER_CORES = 8             # 2 workers x 4 cores for the streaming jobs


def section(t):
    print("\n" + "=" * 78 + "\n" + t + "\n" + "=" * 78)


section("INGESTION: Kafka partitions and retention")
print(f"{'topic':<16}{'burst ev/s':>11}{'MB/s':>7}{'P_thru':>8}{'P_cons':>8}{'P final':>9}"
      f"{'7d disk GB (x3)':>17}  key")
total_disk = 0
for topic, (eps, size, key) in BURST.items():
    mbps = eps * size / MB
    p_thru = math.ceil(mbps / PARTITION_MBPS)                 # throughput bound
    p_cons = CLUSTER_CORES if eps >= 100 else 1               # one partition per consumer task
    grows = mbps * GROWTH > PARTITION_MBPS                    # only big topics need growth room
    p = max(3, max(p_thru, p_cons) * (GROWTH if grows else 1))  # >= 3 brokers, for balance
    # retention: peak rate over open hours, (burst rate is only 3 h)
    peak_bps = eps * size * (PEAK_FACTOR if topic not in ("traffic.raw", "workforce") else 1)
    disk = peak_bps * 3600 * OPEN_HOURS * KAFKA_RETENTION_DAYS * REPLICATION / 1e9
    total_disk += disk
    print(f"{topic:<16}{eps:>11.0f}{mbps:>7.2f}{p_thru:>8}{p_cons:>8}{p:>9}{disk:>17.1f}  {key}")
print(f"Total Kafka disk for {KAFKA_RETENTION_DAYS} days, RF={REPLICATION}: {total_disk:.0f} GB")
print(f"Total burst arrival: {BURST_TOTAL:,.0f} events/s")

section("PROCESSING: capacity vs burst arrival (must be > 1)")
for name, cap in (("8 cores, 5 s trigger (E5)", E5_RATE_8C), ("1 core, 5 s trigger (E5)", E5_RATE_1C),
                  ("8 cores, 1 s trigger, tuned", TUNED_CAPACITY)):
    print(f"{name:<28} capacity {cap:>8,} rows/s / arrival {BURST_TOTAL:>6,.0f} = "
          f"{cap / BURST_TOTAL:5.1f}x headroom")
print(f"State partitions: {STATE_PARTITIONS}. Fixed at first start (changing = new checkpoint + "
      f"replay), and they cap the stateful stage at {STATE_PARTITIONS} parallel tasks. "
      f"Batch jobs use {E3_BEST_PARTITIONS_8C} (E3 optimum, ~4 x cores).")

section("LATENCY BUDGET: store dashboard (target p95 <= 5 s)")
trigger = 1.0
hops = [("Register -> Kafka (acks=all)", 0.20),
        ("Wait for next micro-batch (p95 of 1 s trigger)", 0.95 * trigger),
        ("Micro-batch: dedup, join, window (E5b p95)", E5_BATCH_P95_S),
        ("Upsert to serving table", 0.30),
        ("Dashboard poll wait (p95 of 1 s poll)", 0.95),
        ("Dashboard query", 0.20)]
for h, s in hops:
    print(f"  {h:<50}{s:>6.2f} s")
print(f"  {'TOTAL (sum of p95s: conservative)':<50}{sum(s for _, s in hops):>6.2f} s")
print("  Same pipeline with a 5 s trigger: wait p95 4.75 s -> total "
      f"{sum(s for _, s in hops) - 0.95 + 4.75:.2f} s (misses target)")

section("LATENCY BUDGET: fraud alert (target p99 <= 1 s)")
fraud = [("Processor -> Kafka", 0.10), ("Consumer poll", 0.05),
         ("Per-card state lookup + rules/model", 0.10), ("Alert -> alerts topic -> app", 0.15)]
for h, s in fraud:
    print(f"  {h:<50}{s:>6.2f} s")
print(f"  {'TOTAL':<50}{sum(s for _, s in fraud):>6.2f} s   (no micro-batch wait: event-at-a-time)")

section("STATE MEMORY for dedup (Part 3)")
for wm in (2, 10, 30, 120):
    keys = BURST["pos.sales"][0] * wm * 60
    print(f"  watermark {wm:>4} min: {keys:>10,.0f} keys x {STATE_BYTES_PER_KEY} B = "
          f"{keys * STATE_BYTES_PER_KEY / MB:8.1f} MB at burst; finals delayed {wm} min")
windows = 500 * 2      # each store has <= 2 open 15-min windows with a 10-min watermark
print(f"  window state: {windows} open (store, window) groups x ~200 B = "
      f"{windows * 200 / 1024:.0f} KB (negligible)")

section("BURSTS: backlog drain time T = backlog / (capacity - arrival)  (Part 4)")
for outage_min in (1, 5, 30):
    backlog = BURST_TOTAL * outage_min * 60
    for name, cap in (("8 cores, tuned 1 s trigger", TUNED_CAPACITY), ("1 core", E5_RATE_1C),
                      ("8 cores, maxOffsetsPerTrigger 20k @1s", 20_000)):
        t = backlog / (cap - BURST_TOTAL)
        print(f"  {outage_min:>2} min outage at burst, {name:<38} backlog {backlog:>9,.0f} "
              f"-> drain {t:6.1f} s")

section("COST: compute node-hours per month (Part 4)")
days = 30
driver = 24 * days
always_on_burst_size = (4 + 1) * 24 * days     # sized for burst, never scales down
auto_open = 2 * OPEN_HOURS * days              # 2 workers while stores are open
auto_closed = 1 * (24 - OPEN_HOURS) * days     # 1 worker overnight (job must keep running)
auto_burst = 2 * 3 * days                      # +2 workers for the 3 h burst (holiday month)
auto = driver + auto_open + auto_closed + auto_burst
print(f"  Always-on, sized for burst (4 workers + driver, 24x7): {always_on_burst_size:,} node-h")
print(f"  Autoscaling (driver + 2 open / 1 closed / +2 in burst): {auto:,} node-h "
      f"({1 - auto / always_on_burst_size:.0%} less)")
print("  Multiply by your node price (state it; e.g. the Databricks DBU rate x DBU/h + VM price).")
