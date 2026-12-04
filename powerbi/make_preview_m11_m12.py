"""Draw the four charts of Power BI page 2 ("Resilience and consistency", Milestones 11-12 extensions) with matplotlib from the same
result files Power BI reads, so the Power BI visuals can be checked against them.

Output: powerbi/preview/page2_chart_1..4_*.png, page2_dashboard_preview.png, page2_numbers.txt
Run:    python powerbi/make_preview_m11_m12.py
"""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
OUT = os.path.join(ROOT, "powerbi", "preview")
R = os.path.join(ROOT, "results")
os.makedirs(OUT, exist_ok=True)

BLUE, ORANGE, AQUA, YELLOW = "#257de0", "#f47230", "#00b894", "#f2a600"      # categorical slots 1-4 (validated: dataviz skill, light mode)
INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({"font.size": 10, "axes.edgecolor": GRID, "axes.labelcolor": MUTED, "xtick.color": MUTED, "ytick.color": MUTED,
                     "axes.titlecolor": INK, "axes.titleweight": "bold", "axes.titlesize": 11, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True, "legend.frameon": False})

chaos = pd.read_csv(os.path.join(R, "m12_chaos_timeline.csv"))
events = pd.read_csv(os.path.join(R, "m12_chaos_events.csv"))
storm = pd.read_csv(os.path.join(R, "m11_retry_storm_timeline.csv"))
storm_sum = pd.read_csv(os.path.join(R, "m11_retry_storm_summary.csv"))
ec = pd.read_csv(os.path.join(R, "m12_erasure_summary.csv"))
causal = pd.read_csv(os.path.join(R, "m11_causal.csv"))


def chart_chaos(a):
    for run, color, ls in (("control (no failures)", BLUE, "-"), ("chaos game day", ORANGE, "-")):
        d = chaos[chaos.run == run].dropna(subset=["archived_pct_of_log"])
        a.plot(d.t_s, d.archived_pct_of_log, color=color, lw=2, ls=ls, label=run)
    ev = events[(events.run == "chaos game day") & events.event.str.startswith(("kill", "restart"))]
    short = {"kill datanode dn1": "dn1 down", "kill datanode dn2": "dn2 down", "kill archiver": "archiver down", "restart archiver": "archiver up"}
    for i, (_, e) in enumerate(ev.iterrows()):
        a.axvline(e.t_s, color=MUTED, lw=0.8, ls=":")
        label = short.get(e.event, "leader down" if "leader" in e.event else "core back" if "dead core" in e.event else e.event)
        a.text(e.t_s + 0.12, 80, label, rotation=90, fontsize=7.5, color=MUTED, va="bottom")
    a.set_title("1  Share of the log safely archived: control vs chaos game day")
    a.set_xlabel("seconds")
    a.set_ylabel("% of the log committed by the archiver")
    a.set_ylim(0, 105)
    a.legend(loc="lower right", fontsize=8)


def chart_storm(a):
    cols = {"none": BLUE, "immediate": ORANGE, "backoff+jitter": AQUA, "backoff+jitter+budget": YELLOW}
    styles = {"none": ("-", None), "immediate": ("-", "o"), "backoff+jitter": ("--", "s"), "backoff+jitter+budget": ("-", "D")}
    for pol, color in cols.items():
        d = storm[storm.policy == pol]
        ls, mk = styles[pol]
        a.plot(d.t_s, d.goodput_per_s, color=color, lw=2, ls=ls, marker=mk, ms=3.5, markevery=3, label=pol)
    a.axvspan(6, 10, color="#f1f1f1", zorder=0)
    a.text(6.2, a.get_ylim()[1] * 0.92, "server at half capacity", fontsize=8, color=MUTED)
    a.text(12.5, 66, "no-retry and budget curves overlap after the dip", fontsize=8, color=MUTED)
    a.set_title("2  Successful calls per second after a 4 s slowdown: two policies never recover")
    a.set_xlabel("seconds")
    a.set_ylabel("calls that succeeded per second")
    a.legend(fontsize=8, loc="upper center", bbox_to_anchor=(0.5, -0.16), ncol=4)


def chart_ec(a):
    labels = list(ec.scheme)
    x = range(len(labels))
    w = 0.36
    b1 = a.bar([i - w / 2 for i in x], ec.storage_overhead_x, w, color=BLUE, label="storage used per byte stored (x)")
    b2 = a.bar([i + w / 2 for i in x], ec.repair_traffic_x_lost_data, w, color=ORANGE, label="repair traffic per byte lost (x)")
    for bars in (b1, b2):
        for b in bars:
            a.text(b.get_x() + b.get_width() / 2, b.get_height() + 0.06, f"{b.get_height():.2f}x", ha="center", fontsize=9, color=INK)
    a.set_xticks(list(x))
    a.set_xticklabels(labels)
    a.set_ylim(0, max(ec.storage_overhead_x.max(), ec.repair_traffic_x_lost_data.max()) * 1.2)
    a.set_title("3  Both survive any 2 lost nodes: erasure coding saves space, costs repair traffic")
    a.legend(fontsize=8, loc="upper left")


def chart_causal(a):
    d = causal.copy()
    d["link_short"] = d.link.map(lambda s: "one slow link (40 ms)" if "slowed" in s else "all links equal")
    modes = ["eventual", "causal", "strong"]
    links = ["one slow link (40 ms)", "all links equal"]
    w = 0.36
    for j, (lk, color) in enumerate(zip(links, (ORANGE, BLUE))):
        ys = [float(d[(d["mode"] == m) & (d.link_short == lk)].anomaly_pct.iloc[0]) for m in modes]
        bars = a.bar([i + (j - 0.5) * w for i in range(3)], ys, w, color=color, label=lk)
        for b, y in zip(bars, ys):
            a.text(b.get_x() + b.get_width() / 2, y + 1.5, f"{y:.0f}%", ha="center", fontsize=9, color=INK)
    a.set_xticks(range(3))
    a.set_xticklabels(modes)
    a.set_ylim(0, 110)
    a.set_ylabel("reads that saw the reply before the question (%)")
    a.set_title("4  Causality anomalies by consistency mode")
    a.legend(fontsize=8, loc="upper right")


charts = [("page2_chart_1_chaos_game_day", chart_chaos), ("page2_chart_2_retry_storm", chart_storm),
          ("page2_chart_3_erasure_vs_replication", chart_ec), ("page2_chart_4_causal_anomalies", chart_causal)]
fig, ax = plt.subplots(2, 2, figsize=(15, 9))
for k, (name, fn) in enumerate(charts):
    fn(ax[k // 2][k % 2])
    f1, a1 = plt.subplots(figsize=(7.5, 4.5))
    fn(a1)
    f1.tight_layout()
    f1.savefig(os.path.join(OUT, name + ".png"), dpi=130)
    plt.close(f1)
fig.suptitle("Resilience and consistency: Milestone 11 and 12 extensions (all numbers measured on the running system)", fontsize=13, color=INK)
fig.tight_layout()
fig.savefig(os.path.join(OUT, "page2_dashboard_preview.png"), dpi=130)

runs = pd.read_csv(os.path.join(R, "m12_chaos_runs.csv"))
lines = ["Chaos game day: rows lost per run = " + ", ".join(str(int(x)) for x in runs[runs.run == "chaos game day"].rows_lost) +
         f"; mean completion {runs[runs.run == 'chaos game day'].complete_s.mean():.1f} s vs control {runs[runs.run != 'chaos game day'].complete_s.mean():.1f} s"]
for _, r in storm_sum.iterrows():
    lines.append(f"Retry storm  {r.policy:22} recovered {r.recovered_runs}, goodput in the last 10 s {r.goodput_last_10s_per_s}/s (baseline {r.baseline_goodput_per_s}/s), attempts per call {r.attempts_per_call}")
for _, r in ec.iterrows():
    lines.append(f"Storage      {r.scheme:18} {r.storage_overhead_x}x storage, repair traffic {r.repair_traffic_x_lost_data}x, healthy after {r.seconds_until_healthy} s")
for _, r in causal.iterrows():
    lines.append(f"Causal       {r['mode']:9} {r.link:34} anomalies {r.anomaly_pct}%")
open(os.path.join(OUT, "page2_numbers.txt"), "w").write("\n".join(lines) + "\n")
print("\n".join(lines))
