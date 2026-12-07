"""
Part 1 - Workload sizing and speedup prediction for ShopFast.

Every number in the Part 1 tables comes from this script, so if you change
an assumption, re-run it and the tables update:   python3 part1_sizing.py

Given by the assignment:      stores, registers, sales/register/hour, line items,
                              4 KB, 4 sensors every 10 s, 10x burst for 3 h,
                              2-year retention.
Everything marked ASSUMPTION is ours and must be stated in the report.
"""

KB = 1024
MB = 1024 * KB
GB = 1024 * MB
TB = 1024 * GB

# ---------------------------------------------------------------- given
STORES = 500
REGISTERS_PER_STORE = 12
SALES_PER_REGISTER_PER_HOUR = 60
LINE_ITEMS_PER_SALE = 8
SENSORS_PER_STORE = 4
SENSOR_PERIOD_S = 10
BURST_FACTOR = 10
BURST_HOURS = 3
RETENTION_YEARS = 2

# ---------------------------------------------------------------- assumptions
SALE_EVENT_BYTES = 4 * KB        # ASSUMPTION: 4 KB per sale event (8 line items inside)
CARD_SHARE = 1.0                 # ASSUMPTION: worst case, every sale is a card swipe
CARD_EVENT_BYTES = 1 * KB        # ASSUMPTION
SENSOR_EVENT_BYTES = 256         # ASSUMPTION: small JSON {store, entrance, ts, count}
EMPLOYEES_PER_STORE = 50         # ASSUMPTION
WORKFORCE_EVENTS_PER_EMP_DAY = 4  # ASSUMPTION: in, break start, break end, out
WORKFORCE_PEAK_FACTOR = 10       # ASSUMPTION: shift change packs events into ~1/10 of the day
WORKFORCE_EVENT_BYTES = 512      # ASSUMPTION
VENDOR_SHARE_OF_POS = 0.10       # ASSUMPTION: marketplace = 10% of POS volume
VENDOR_EVENT_BYTES = 2 * KB      # ASSUMPTION
OPEN_HOURS_PER_DAY = 14          # ASSUMPTION
HOLIDAY_BURST_DAYS = 30          # ASSUMPTION: days per year with a 3 h burst
COMPRESSION_RATIO = 5            # ASSUMPTION: JSON -> Parquet/Delta (zstd/snappy)


def per_second(sources_count, events_per_hour_each):
    return sources_count * events_per_hour_each / 3600


# events per second at normal peak
sales_eps = per_second(STORES * REGISTERS_PER_STORE, SALES_PER_REGISTER_PER_HOUR)
sources = {
    # name: (peak events/s, bytes/event, scales with burst?)
    "POS sales":   (sales_eps, SALE_EVENT_BYTES, True),
    "Card swipes": (sales_eps * CARD_SHARE, CARD_EVENT_BYTES, True),
    "Traffic IoT": (STORES * SENSORS_PER_STORE / SENSOR_PERIOD_S, SENSOR_EVENT_BYTES, False),
    "Workforce":   (STORES * EMPLOYEES_PER_STORE * WORKFORCE_EVENTS_PER_EMP_DAY
                    / 86400 * WORKFORCE_PEAK_FACTOR, WORKFORCE_EVENT_BYTES, False),
    "Vendor feed": (sales_eps * VENDOR_SHARE_OF_POS, VENDOR_EVENT_BYTES, True),
}

print("=" * 86)
print("1. SIZING  (peak = normal busiest hour, burst = 10x peak for sources driven by sales)")
print("=" * 86)
print(f"{'Source':<13}{'peak ev/s':>11}{'burst ev/s':>12}{'peak MB/s':>11}"
      f"{'burst MB/s':>12}{'raw TB/yr':>11}{'2-yr TB comp.':>15}")
tot = [0, 0, 0, 0, 0, 0]
for name, (eps, size, bursts) in sources.items():
    burst_eps = eps * BURST_FACTOR if bursts else eps
    # yearly bytes: open hours at peak (upper bound) + extra burst hours
    normal = eps * size * 3600 * OPEN_HOURS_PER_DAY * 365
    extra = (burst_eps - eps) * size * 3600 * BURST_HOURS * HOLIDAY_BURST_DAYS
    year = normal + extra
    two_yr_comp = year * RETENTION_YEARS / COMPRESSION_RATIO
    row = [eps, burst_eps, eps * size / MB, burst_eps * size / MB, year / TB, two_yr_comp / TB]
    tot = [a + b for a, b in zip(tot, row)]
    print(f"{name:<13}{row[0]:>11.1f}{row[1]:>12.1f}{row[2]:>11.3f}{row[3]:>12.3f}"
          f"{row[4]:>11.2f}{row[5]:>15.2f}")
print(f"{'TOTAL':<13}{tot[0]:>11.1f}{tot[1]:>12.1f}{tot[2]:>11.3f}{tot[3]:>12.3f}"
      f"{tot[4]:>11.2f}{tot[5]:>15.2f}")
print(f"Line items at burst: {sales_eps * BURST_FACTOR * LINE_ITEMS_PER_SALE:,.0f} rows/s "
      "if Silver explodes sales into line items")

# ---------------------------------------------------------------- hot store
print()
print("=" * 86)
print("2. PARTITION KEY - one store with 20x the traffic of an average store")
print("=" * 86)
HOT = 20
total_units = (STORES - 1) + HOT          # traffic measured in 'average stores'
share = HOT / total_units
print(f"Hot store share of all traffic: {HOT}/{total_units} = {share:.1%}")
for P in (8, 16, 32, 64, 128):
    avg = total_units / P
    hot_part = HOT + (STORES - 1) / P      # hot store + its fair share of others
    print(f"  P={P:>3}: avg partition = {avg:6.1f} units, hot partition = {hot_part:5.1f} "
          f"-> imbalance {hot_part / avg:4.2f}x, best speedup {total_units / hot_part:5.1f} (ideal {P})")
keys = STORES * REGISTERS_PER_STORE
print(f"Key store_id||register_id: {keys} keys, hot store's busiest key = "
      f"{HOT / REGISTERS_PER_STORE:.2f} units -> no single key dominates")

# ---------------------------------------------------------------- speedup
print()
print("=" * 86)
print("3. SPEEDUP PREDICTION")
print("=" * 86)
for s in (0.02, 0.05, 0.10):
    print(f"serial fraction s = {s:.2f}")
    print(f"  {'N':>4}{'Amdahl':>10}{'eff.':>8}{'Gustafson':>12}{'eff.':>8}")
    for N in (1, 4, 8, 16, 32, 64):
        amdahl = 1 / (s + (1 - s) / N)
        gustafson = N - s * (N - 1)
        print(f"  {N:>4}{amdahl:>10.2f}{amdahl / N:>8.0%}{gustafson:>12.2f}{gustafson / N:>8.0%}")
    print(f"  Amdahl ceiling (N -> inf) = 1/s = {1 / s:.0f}x")
