"""Plot E1-E5 and write results/summary.md (Karp-Flatt, cores needed at burst).

Usage: .venv/bin/python part5/plots.py
"""
import json
import math

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from common import RESULTS

S_PREDICTED = 0.05          # serial fraction assumed in Part 1 (part1_sizing.py)
BURST_EVENTS_PER_S = 2312   # Part 1 total at 10x burst (all sources)
BURST_LINE_ITEMS_PER_S = 8000
HEADROOM = 2.0              # 2x: absorb spikes and drain a recovery backlog
FIG = RESULTS / "figures"


def amdahl(n, s):
    return 1 / (s + (1 - s) / n)


def gustafson(n, s):
    return n - s * (n - 1)


def style(ax, title, xlabel, ylabel):
    ax.set_title(title, loc="left", fontsize=11, fontweight="bold")
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.grid(alpha=0.3)
    ax.spines[["top", "right"]].set_visible(False)


def load(name):
    p = RESULTS / f"{name}.csv"
    return pd.read_csv(p) if p.exists() else None


def main():
    FIG.mkdir(parents=True, exist_ok=True)
    md = ["# Part 5 results\n"]
    hw = json.loads((RESULTS / "hardware_and_settings.json").read_text())
    h, d = hw["hardware"], hw["dataset"]
    md += ["## Hardware and settings\n",
           f"- CPU: {h['cpu']} ({h['logical_cores']} cores: {h['performance_cores']} performance "
           f"+ {h['efficiency_cores']} efficiency), {h['memory_gb']} GB RAM",
           f"- {h['os']}; Python {h['python']}; Spark {h['spark']}; {h['java']}",
           f"- Spark local[N], driver memory {hw['driver_memory']}, shuffle partitions "
           f"{hw['e1_e2_shuffle_partitions']} for E1/E2, AQE on unless stated",
           f"- Dataset: {d['total_rows']:,} Bronze rows = {d['unique_events']:,} unique sales + "
           f"{d['duplicate_rows']:,} duplicates ({d['duplicate_pct']}%), {d['late_pct']}% late, "
           f"hot store = {d['hot_vs_avg_store']}x an average store\n"]

    # ---------------------------------------------------------------- E1
    e1 = load("e1_strong_scaling")
    if e1 is not None:
        n = e1["cores"].tolist()
        kf = e1["karp_flatt_e"].dropna()
        kf = kf[kf != ""].astype(float) if kf.dtype == object else kf
        s_meas = float(kf.mean()) if len(kf) else S_PREDICTED
        xs = [x / 4 for x in range(4, 4 * max(n) + 1)]
        fig, ax = plt.subplots(figsize=(6.5, 4.2))
        ax.plot(xs, xs, "--", color="#999", label="Ideal (S = N)")
        ax.plot(xs, [amdahl(x, S_PREDICTED) for x in xs], color="#4C72B0",
                label=f"Part 1 prediction, Amdahl s = {S_PREDICTED}")
        ax.plot(xs, [amdahl(x, s_meas) for x in xs], ":", color="#DD8452",
                label=f"Amdahl with measured s = {s_meas:.3f}")
        ax.plot(n, e1["speedup"], "o-", color="#C44E52", lw=2, label="Measured")
        style(ax, "E1 Strong scaling (fixed data)", "Cores N", "Speedup T1 / TN")
        ax.legend(frameon=False, fontsize=9)
        fig.tight_layout()
        fig.savefig(FIG / "e1_speedup.png", dpi=150)

        fig, ax = plt.subplots(figsize=(6.5, 3.6))
        sub = e1[e1["cores"] > 1]
        ax.plot(sub["cores"], sub["karp_flatt_e"].astype(float), "o-", color="#C44E52")
        ax.axhline(S_PREDICTED, ls="--", color="#4C72B0", label=f"Part 1 s = {S_PREDICTED}")
        style(ax, "E1 Karp-Flatt serial fraction e", "Cores N", "e = (1/S - 1/N) / (1 - 1/N)")
        ax.legend(frameon=False)
        fig.tight_layout()
        fig.savefig(FIG / "e1_karp_flatt.png", dpi=150)

        md += ["## E1 Strong scaling\n", e1.to_markdown(index=False), "",
               f"Mean Karp-Flatt e = **{s_meas:.3f}** (Part 1 assumed {S_PREDICTED}). "
               "If e rises with N, overhead (scheduling, shuffle, memory bandwidth, "
               "efficiency cores) is growing, not just a fixed serial part.\n"]

    # ---------------------------------------------------------------- E2
    e2 = load("e2_weak_scaling")
    if e2 is not None:
        fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 3.8))
        a1.plot(e2["cores"], e2["runtime_s"], "o-", color="#C44E52", label="Measured")
        a1.axhline(e2["runtime_s"].iloc[0], ls="--", color="#999", label="Ideal (flat)")
        style(a1, "E2 Weak scaling runtime", "Cores N (data = N x base)", "Runtime (s)")
        a1.set_ylim(bottom=0)
        a1.legend(frameon=False)
        ns = e2["cores"].tolist()
        a2.plot(ns, ns, "--", color="#999", label="Ideal")
        a2.plot(ns, [gustafson(x, S_PREDICTED) for x in ns], color="#4C72B0",
                label=f"Gustafson s = {S_PREDICTED}")
        a2.plot(ns, e2["scaled_speedup"], "o-", color="#C44E52", label="Measured")
        style(a2, "E2 Scaled speedup", "Cores N", "N x T1 / TN")
        a2.legend(frameon=False)
        fig.tight_layout()
        fig.savefig(FIG / "e2_weak_scaling.png", dpi=150)
        md += ["## E2 Weak scaling\n", e2.to_markdown(index=False), ""]

    # ---------------------------------------------------------------- E3
    e3 = load("e3_shuffle_partitions")
    if e3 is not None:
        fig, ax = plt.subplots(figsize=(6.5, 4))
        ax.plot(e3["shuffle_partitions"], e3["runtime_s"], "o-", color="#C44E52")
        ax.set_xscale("log")
        best = e3.loc[e3["runtime_s"].idxmin()]
        ax.annotate(f"best: {int(best['shuffle_partitions'])}",
                    (best["shuffle_partitions"], best["runtime_s"]),
                    textcoords="offset points", xytext=(0, 10), ha="center")
        style(ax, "E3 Shuffle partitions (8 cores, AQE coalescing off)",
              "spark.sql.shuffle.partitions (log)", "Runtime (s)")
        ax.set_ylim(bottom=0)
        fig.tight_layout()
        fig.savefig(FIG / "e3_shuffle_partitions.png", dpi=150)
        md += ["## E3 Shuffle partitions\n", e3.to_markdown(index=False), ""]

    # ---------------------------------------------------------------- E4
    e4 = load("e4_skew")
    if e4 is not None:
        fig, ax = plt.subplots(figsize=(6.5, 4))
        x = range(len(e4))
        ax.bar([i - 0.2 for i in x], e4["task_ms_max"], 0.4, label="Max task", color="#C44E52")
        ax.bar([i + 0.2 for i in x], e4["task_ms_median"], 0.4, label="Median task", color="#4C72B0")
        for i, r in e4.iterrows():
            ax.text(i, r["task_ms_max"], f"{r['max_over_median']}x", ha="center", va="bottom")
        ax.set_xticks(list(x), e4["mode"])
        ax.set_ylim(0, e4["task_ms_max"].max() * 1.3)
        style(ax, "E4 Skew: join stage task times (label = max / median)", "",
              "Task run time (ms)")
        ax.legend(frameon=False, ncol=2, loc="upper center")
        fig.tight_layout()
        fig.savefig(FIG / "e4_skew.png", dpi=150)
        md += ["## E4 Skew (one 20x store, sort-merge join on store_id)\n",
               e4.to_markdown(index=False), "",
               "All three modes must give the same rows and revenue: salting and AQE change "
               "the plan, never the answer.\n"]

    # ---------------------------------------------------------------- E5
    e5 = load("e5_streaming")
    if e5 is not None:
        fig, ax = plt.subplots(figsize=(6.5, 4.2))
        top = max(e5["rate"].max(), e5["processed_rows_per_s"].max())
        low = min(BURST_EVENTS_PER_S, e5["rate"].min()) / 2
        ax.plot([low, top * 1.5], [low, top * 1.5], "--", color="#999",
                label="processed = input (above = keeps up)")
        for c, g in e5.groupby("cores"):
            ax.plot(g["rate"], g["processed_rows_per_s"], "o-",
                    label=f"{c} core{'s' if c > 1 else ''}")
        ax.axvline(BURST_EVENTS_PER_S, color="#55A868", ls=":", label="ShopFast burst (Part 1)")
        ax.set_xscale("log")
        ax.set_yscale("log")
        style(ax, "E5 Streaming throughput (5 s trigger)", "Input rate (rows/s)",
              "Processing rate (rows/s)")
        ax.legend(frameon=False, fontsize=9)
        fig.tight_layout()
        fig.savefig(FIG / "e5_streaming.png", dpi=150)
        md += ["## E5 Streaming throughput\n", e5.to_markdown(index=False), ""]

        md += ["## Cores ShopFast needs at burst\n"]
        for c, g in e5.groupby("cores"):
            ok = g[g["keeps_up"]]
            if ok.empty:
                continue
            best = int(ok["rate"].max())
            per_core = best / c
            need = max(1, math.ceil(HEADROOM * BURST_EVENTS_PER_S / per_core))
            need_li = max(1, math.ceil(HEADROOM * BURST_LINE_ITEMS_PER_S / per_core))
            md.append(f"- {c} cores sustained **{best:,} rows/s** ({per_core:,.0f} per core, a "
                      f"lower bound: the highest rate tested that kept up). Burst = "
                      f"{BURST_EVENTS_PER_S:,} events/s x {HEADROOM:.0f} headroom -> "
                      f"**{need} core(s)**; at line-item grain ({BURST_LINE_ITEMS_PER_S:,}/s) "
                      f"-> **{need_li} core(s)**.")
        md += ["", "Throughput is not what sizes this cluster: latency (5 s trigger, 1 s fraud "
               "path), fault tolerance (at least 2 workers) and backlog drain time are.\n"]

    (RESULTS / "summary.md").write_text("\n".join(md))
    print("wrote", RESULTS / "summary.md", "and", FIG)


if __name__ == "__main__":
    main()
