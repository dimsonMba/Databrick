# Part 5 results

## Hardware and settings

- CPU: Apple M4 (10 cores: 4 performance + 6 efficiency), 16.0 GB RAM
- macOS-27.2.1-arm64-arm-64bit; Python 3.12.14; Spark 4.0.1; openjdk version "21.0.12.1" 2026-08-18
- Spark local[N], driver memory 6g, shuffle partitions 64 for E1/E2, AQE on unless stated
- Dataset: 10,200,571 Bronze rows = 10,000,000 unique sales + 200,571 duplicates (2.006%), 1.004% late, hot store = 20.02x an average store

## E1 Strong scaling

|   cores |   runtime_s |   speedup |   efficiency |   karp_flatt_e |   silver_s |   gold_s |   total_tasks |
|--------:|------------:|----------:|-------------:|---------------:|-----------:|---------:|--------------:|
|       1 |      58.162 |     1     |        1     |       nan      |     55.911 |    2.237 |            82 |
|       2 |      37.729 |     1.542 |        0.771 |         0.297  |     35.997 |    1.499 |            85 |
|       4 |      31.836 |     1.827 |        0.457 |         0.3965 |     30.811 |    1.051 |            91 |
|       8 |      32.317 |     1.8   |        0.225 |         0.4921 |     31.132 |    1.185 |           106 |

Mean Karp-Flatt e = **0.395** (Part 1 assumed 0.05). If e rises with N, overhead (scheduling, shuffle, memory bandwidth, efficiency cores) is growing, not just a fixed serial part.

## E2 Weak scaling

|   cores |    rows |   runtime_s |   weak_efficiency |   scaled_speedup |   rows_per_s_per_core |
|--------:|--------:|------------:|------------------:|-----------------:|----------------------:|
|       1 | 2.5e+06 |      14.908 |             1     |            1     |                167695 |
|       2 | 5e+06   |      16.515 |             0.903 |            1.805 |                151378 |
|       4 | 1e+07   |      26.676 |             0.559 |            2.235 |                 93717 |
|       8 | 2e+07   |      59.497 |             0.251 |            2.005 |                 42019 |

## E3 Shuffle partitions

|   shuffle_partitions |   runtime_s |   total_tasks |   mean_task_ms |   overhead_ms_per_extra_task |
|---------------------:|------------:|--------------:|---------------:|-----------------------------:|
|                   16 |      25.933 |            99 |         2067.6 |                       nan    |
|                   32 |      23.121 |           147 |         1062.5 |                         0    |
|                   64 |      24.291 |           245 |          692   |                         8.01 |
|                  128 |      27.195 |           439 |          408   |                        11.98 |
|                  200 |      31.982 |           657 |          339.4 |                        15.88 |
|                  500 |      45.683 |          1566 |          144.5 |                        15.38 |
|                 1000 |      44.379 |          3082 |           82.7 |                         7.13 |
|                 2000 |      61.444 |          6112 |           52.8 |                         6.37 |

## E4 Skew (one 20x store, sort-merge join on store_id)

| mode     |   runtime_s |   join_tasks |   task_ms_max |   task_ms_median |   max_over_median |     rows |     revenue |
|:---------|------------:|-------------:|--------------:|-----------------:|------------------:|---------:|------------:|
| baseline |     5.33869 |           64 |           300 |              112 |              2.68 | 10200571 | 7.14212e+08 |
| aqe      |     4.21228 |           68 |           310 |              150 |              2.07 | 10200571 | 7.14212e+08 |
| salting  |     4.76922 |           64 |           270 |              191 |              1.41 | 10200571 | 7.14212e+08 |

All three modes must give the same rows and revenue: salting and AQE change the plan, never the answer.

## E5 Streaming throughput

|   cores |   rate |   input_rows_per_s |   processed_rows_per_s |   batch_s_median |   batch_s_p95 |   batches | keeps_up   |
|--------:|-------:|-------------------:|-----------------------:|-----------------:|--------------:|----------:|:-----------|
|       1 |   2000 |               2000 |                  12061 |            0.838 |         0.877 |         7 | True       |
|       1 |  10000 |              10000 |                  25206 |            1.982 |         2.016 |         6 | True       |
|       1 |  50000 |              54401 |                  33577 |           14.891 |        14.891 |         1 | False      |
|       8 |   2000 |               2000 |                   9430 |            1.063 |         1.144 |         6 | True       |
|       8 |  10000 |               9999 |                  45767 |            1.082 |         1.169 |         6 | True       |
|       8 |  50000 |              49995 |                 117758 |            2.118 |         2.211 |         6 | True       |
|       8 | 100000 |             100010 |                 136426 |            3.652 |         3.797 |         6 | True       |
|       8 | 200000 |             190109 |                 147622 |           10.838 |        12.587 |         2 | False      |

## Cores ShopFast needs at burst

- 1 cores sustained **10,000 rows/s** (10,000 per core, a lower bound: the highest rate tested that kept up). Burst = 2,312 events/s x 2 headroom -> **1 core(s)**; at line-item grain (8,000/s) -> **2 core(s)**.
- 8 cores sustained **100,000 rows/s** (12,500 per core, a lower bound: the highest rate tested that kept up). Burst = 2,312 events/s x 2 headroom -> **1 core(s)**; at line-item grain (8,000/s) -> **2 core(s)**.

Throughput is not what sizes this cluster: latency (5 s trigger, 1 s fraud path), fault tolerance (at least 2 workers) and backlog drain time are.
