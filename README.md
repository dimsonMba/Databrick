# ShopFast real-time retail platform: Part 1 sizing and Part 5 prototype

CSCI 4330/6330 Parallel Processing: Databricks and HPC with Spark.

All data is synthetic. Spark runs in **local mode** (`local[N]`) so the number of cores is controlled exactly.

## Layout

| Path | What it is |
|---|---|
| `part1_sizing.py` | Part 1: event rates, MB/s, storage, hot-store partition analysis, Amdahl and Gustafson predictions |
| `design_numbers.py` | Parts 2-4: Kafka partitions and retention, latency budgets, state memory, drain times, cost |
| `report/report.tex` | The report (LaTeX); build with `tectonic report/report.tex` to get `report/report.pdf` (10 pages) |
| `report/architecture.dot` | Architecture diagram source; render with `dot -Tpdf report/architecture.dot -o report/architecture.pdf` (the report uses the PDF) |
| `report/parts_2-4_draft.md` | Draft text for Parts 2-4 |
| `results/e5b_trigger_tuning.csv` | 1 s trigger tuning: changelog checkpointing and state-partition count |
| `part5/generate_data.py` | Synthetic POS sales: 500 stores, one 20x hot store, ~2% duplicates, ~1% late events |
| `part5/pipeline.py` | Bronze -> Silver (dedup, broadcast join to stores, quarantine) -> Gold (sales per store per 15 min), plus correctness checks |
| `part5/experiments.py` | E1-E5; each run is a separate process with a fresh `local[N]` |
| `part5/late_data_demo.py` | Bonus: a late vendor batch corrects Gold through Delta MERGE (J4 insert-only dedup, J5 change-feed reconciliation, daily close, restatement, time travel); 14 checks |
| `part5/plots.py` | Figures in `results/figures/`, tables, Karp-Flatt and cores-at-burst in `results/summary.md` |
| `part5/common.py` | Spark session settings, task-time stats from the Spark UI REST API, hardware report |
| `results/` | CSVs, raw JSON (with per-stage task times) and `hardware_and_settings.json` |
| `data/` | Generated data (not committed; recreate with the commands below) |

## Setup (macOS)

Needs Java 17 or 21 and Python 3.10-3.12.

```bash
brew install openjdk@21
/opt/homebrew/bin/python3.12 -m venv .venv
.venv/bin/pip install pyspark==4.0.1 delta-spark==4.0.0 matplotlib pandas pyarrow tabulate
```

`part5/common.py` sets `JAVA_HOME` to Homebrew's openjdk@21 if it isn't already set. On another OS, set `JAVA_HOME` yourself.

## Run

```bash
python3 part1_sizing.py
.venv/bin/python part5/experiments.py all --quick     # ~5 min smoke test on 500k rows
.venv/bin/python part5/experiments.py all             # full run: 10M sales, ~45-60 min
.venv/bin/python part5/plots.py
```

Run one experiment with `experiments.py e1` (or e2 to e5). To build and check the lake on its own:

```bash
.venv/bin/python part5/generate_data.py --rows 10000000 --out data/bronze_10m
.venv/bin/python part5/pipeline.py --bronze data/bronze_10m --cores 8 --check
```

Bonus demo (about 1 minute; the first run downloads the Delta jars into `.tmp/ivy`):

```bash
.venv/bin/python part5/late_data_demo.py
```

It writes `results/bonus_late_data.txt` and `results/bonus_late_data.json`, and exits non-zero if any check fails.

`--check` confirms that no duplicates survive into Silver, no sale is lost (Silver + quarantine = unique events), and Gold sales and revenue equal Silver **exactly**. Money is stored as `DECIMAL(10,2)`, never as a float.

## Experiments

| # | What varies | Setup |
|---|---|---|
| E1 strong scaling | cores 1, 2, 4, 8 on fixed 10M data | 64 shuffle partitions, warm-up run + median of 3 |
| E2 weak scaling | 2.5M rows per core (2.5M to 20M) | same settings as E1 |
| E3 shuffle partitions | 16 (2N) to 2000 at 8 cores | AQE partition coalescing **off**, so the setting actually takes effect |
| E4 skew | baseline / AQE skew join / salting (16 salts) | broadcast disabled so the join on `store_id` shuffles; max vs median task time of the join stage |
| E5 streaming | input rate 2k to 1.6M rows/s, 1 and 8 cores | rate source -> watermark 10 min -> dedup -> broadcast join -> 15-min windows, 5 s trigger, RocksDB state |

E4 lowers AQE's skew thresholds (4 MB, 2x median) because the defaults (256 MB, 5x) are sized for production data. Say so when you report E4.

## Local vs. Databricks

Locally the tables are Parquet. On Databricks, write them as Delta (`.format("delta")`) to get ACID commits, `MERGE` for late vendor data, liquid clustering and time travel. The Spark logic is the same. Databricks Free Edition (serverless) doesn't let you choose the core count, which is why the scaling experiments run locally.
