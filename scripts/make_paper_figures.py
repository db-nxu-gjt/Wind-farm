# -*- coding: utf-8 -*-
"""Publication-quality figures for SR1 paper -> paper/figures/ (PDF + PNG 300dpi)."""
import os
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LogNorm
from matplotlib.patches import Patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LAKE = os.path.join(ROOT, "data", "lakehouse")
OUT = os.path.join(ROOT, "paper", "figures")
os.makedirs(OUT, exist_ok=True)

plt.rcParams.update({
    "font.family": "serif", "font.serif": ["Times New Roman", "DejaVu Serif"],
    "mathtext.fontset": "stix", "font.size": 8, "axes.labelsize": 8, "axes.titlesize": 8.5,
    "legend.fontsize": 6.8, "xtick.labelsize": 7, "ytick.labelsize": 7,
    "axes.linewidth": 0.6, "lines.linewidth": 1.2, "lines.markersize": 3.5,
    "xtick.major.width": 0.6, "ytick.major.width": 0.6,
    "savefig.dpi": 300, "savefig.bbox": "tight", "pdf.fonttype": 42, "ps.fonttype": 42,
})
C = {"blue": "#2166ac", "lblue": "#67a9cf", "red": "#b2182b", "lred": "#ef8a62",
     "green": "#1b7837", "lgreen": "#7fbf7b", "purple": "#762a83", "lpurple": "#af8dc3",
     "grey": "#8a8a8a", "orange": "#e08214"}
ENGINES = ["Trino\nfull recompute", "Trino\nprecached", "DuckDB\nfull scan", "DuckDB\nprecached",
           "Neo4j", "NebulaGraph", "TimescaleDB\nraw", "TimescaleDB\ncompressed"]
EC = [C["blue"], C["lblue"], C["green"], C["lgreen"], C["red"], C["lred"], C["purple"], C["lpurple"]]


def rd(name, **kw):
    return pd.read_csv(os.path.join(LAKE, name), encoding="utf-8-sig", **kw)


def save(fig, name):
    for ext in ("png", "pdf"):
        fig.savefig(os.path.join(OUT, f"{name}.{ext}"))
    plt.close(fig)
    print("saved", name)


def q(vals, k):  # bench convention: hot 10 runs -> P50=5th, P95=9th, P99=10th
    return sorted(vals)[k - 1]


# ---------- F1 replay quantiles ----------
def f1():
    pre = rd("_bench_replay_precache.csv")
    sc = list(pre.qid.unique())
    hot = lambda d, v: sorted(d[(d.variant == v) & (d.run >= 2)].elapsed_ms.tolist())
    base = {s: hot(pre[pre.qid == s], "baseline") for s in sc}
    prec = {s: hot(pre[pre.qid == s], "precached") for s in sc}
    # P1 precached keeps the original main-set values: the 117 ms P99 outlier is
    # shown as measured; the independent replication (_bench_replay_precache_P1.csv)
    # bounds the same statement at P99 = 61 ms (reported in the text).
    fig, ax = plt.subplots(figsize=(7.0, 2.6))
    x = np.arange(len(sc)); w = 0.2
    series = [(base, 0, "Baseline (no precomputation)", C["grey"], ""),
              (prec, 1, "Precached (evidence packets + topo index)", C["blue"], "")]
    for data, off, lab, col, _ in series:
        p50 = [q(v, 5) for v in data.values()]
        p99 = [q(v, 10) for v in data.values()]
        ax.bar(x - 1.5 * w + off * w, p50, w, color=col, alpha=0.95,
               label=f"{lab} — P50", edgecolor="white", linewidth=0.3)
        ax.bar(x - 0.5 * w + off * w, p99, w, color=col, alpha=0.5, hatch="//",
               label=f"{lab} — P99", edgecolor="white", linewidth=0.3)
    ax.axhline(100, color=C["red"], linestyle="--", linewidth=0.8)
    ax.text(len(sc) - 0.45, 112, "interactive budget (100 ms)", color=C["red"], fontsize=6.5, ha="right")
    ax.set_yscale("log")
    ax.set_ylim(20, 1200)
    ax.set_xticks(x, sc)
    ax.set_xlabel("Replay workload")
    ax.set_ylabel("Latency (ms, log scale)")
    ax.legend(ncol=2, frameon=False, loc="upper right")
    ax.spines[["top", "right"]].set_visible(False)
    save(fig, "fig1_replay_quantiles")


# ---------- F2 version explosion ----------
def f2():
    ve = pd.read_csv(os.path.join(LAKE, "_bench_version_explosion.csv"))
    cm = ve[ve.stage == "commit"]
    mi = ve[ve.stage == "milestone"]
    i = cm["i"].values; ms = cm["commit_ms"].values
    fig, ax = plt.subplots(figsize=(3.5, 2.5))
    ax.scatter(i, ms, s=1.5, color=C["grey"], alpha=0.25, rasterized=True, label="per-commit latency")
    cum_p50 = [np.median(ms[:k]) for k in mi["i"].values]
    ax.step(mi["i"].values, cum_p50, where="post", color=C["red"], linewidth=1.4,
            label="cumulative median")
    xs = np.linspace(100, 10000, 200)  # fixed-overhead + power-law fit (Section 5.4)
    ax.plot(xs, 51.4 + 0.275 * xs ** 0.69, ":", color="tab:green", linewidth=1.4,
            label=r"fit $51.4+0.275\,n^{0.69}$")
    ax2 = ax.twinx()
    ax2.plot(mi["i"].values, mi["bytes"].values / 1e9, color=C["blue"], linestyle="--",
             linewidth=1.2, label="lakehouse storage")
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.set_xlim(1, 2e4)
    ax.set_xlabel("Version number (Nessie commits, log)")
    ax.set_ylabel("Commit latency (ms, log)")
    ax2.set_ylabel("Storage (GB, log)", color=C["blue"])
    ax2.tick_params(axis="y", colors=C["blue"]); ax2.set_yscale("log")
    ax.annotate("58.6 ms @100", (100, cum_p50[0]), textcoords="offset points", xytext=(8, -12),
                fontsize=6.5, color=C["red"])
    ax.annotate("210.4 ms @10k", (10000, cum_p50[-1]), textcoords="offset points", xytext=(-72, 10),
                fontsize=6.5, color=C["red"])
    ax2.annotate("2.18 GB", (10000, 2.176), textcoords="offset points", xytext=(-52, -2),
                 fontsize=6.5, color=C["blue"])
    h1, l1 = ax.get_legend_handles_labels(); h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, frameon=False, loc="upper left")
    ax.spines[["top"]].set_visible(False); ax2.spines[["top"]].set_visible(False)
    save(fig, "fig2_version_explosion")


# ---------- F3 at-hash O(1) ----------
def f3():
    ve = pd.read_csv(os.path.join(LAKE, "_bench_version_explosion.csv"))
    rs = ve[ve.stage == "resolve"]
    depth = rs["i"].values.astype(int); res = rs["n_objects"].values
    fig, ax = plt.subplots(figsize=(3.5, 2.3))
    ax.bar([str(d) for d in depth], res, width=0.55, color=C["blue"], alpha=0.85)
    for x, y in zip(range(len(depth)), res):
        ax.text(x, y + 0.3, f"{y:.1f}", ha="center", fontsize=7)
    ax.set_xlabel("History depth (commits back, log scale)")
    ax.set_ylabel("at-hash resolve latency (ms)")
    ax.set_yscale("log"); ax.set_ylim(5, 30)
    ax.text(0.03, 0.92, "O(1): 9.1\u201312.4 ms across 3 decades of depth",
            transform=ax.transAxes, fontsize=7, va="top")
    ax.spines[["top", "right"]].set_visible(False)
    save(fig, "fig3_athash_o1")


# ---------- F4 ablation ----------
def f4():
    lines = open(os.path.join(LAKE, "_bench_ablation_incremental.csv"), encoding="utf-8-sig").read().splitlines()
    blocks, cur = [], []
    for ln in lines:
        s = ln.strip()
        if not s or s.startswith("#") or s.startswith('"#'):
            if cur: blocks.append(cur); cur = []
            continue
        cur.append(ln)
    if cur: blocks.append(cur)
    A = pd.read_csv(pd.io.common.StringIO("\n".join(blocks[0])))
    B = pd.read_csv(pd.io.common.StringIO("\n".join(blocks[1])))
    ve = pd.read_csv(os.path.join(LAKE, "_bench_version_explosion.csv"))
    commit10k = float(np.median(ve[ve.stage == "commit"]["commit_ms"].values))
    fig, axs = plt.subplots(1, 2, figsize=(7.0, 2.5), gridspec_kw={"width_ratios": [1.15, 1]})
    ax = axs[0]
    x = np.arange(len(A))
    ax.plot(x, A.full_rebuild_wall, "o-", color=C["red"], label="full recompute (wall)")
    ax.plot(x, A.delta_read_wall, "s-", color=C["orange"], label="delta read (wall)")
    ax.plot(x, A.index_query_wall, "^-", color=C["blue"], label="incremental index (wall)")
    ax.set_yscale("log")
    ax.set_xticks(x, A.n_versions.astype(int))
    ax.set_xlabel("History length N (versions)")
    ax.set_ylabel("Wall time (ms, log)")
    ax.set_title("(a) 10$^3$-version scale: 1.58M-claim TSG", fontsize=8)
    ax.legend(frameon=False, loc="center left")
    ax.text(0.03, 0.06, "delta read degenerates to full scan\nwithout version clustering",
            transform=ax.transAxes, fontsize=6.3, color=C["orange"])
    ax.spines[["top", "right"]].set_visible(False)
    ax = axs[1]
    names = ["Full recompute", "Delta read", "Incremental\ncommit (ref.)"]
    vals = [B[B.variant == "full_rebuild"].elapsed_ms.iloc[0], B[B.variant == "delta_read"].elapsed_ms.iloc[0], commit10k]
    bars = ax.bar(names, vals, width=0.55, color=[C["red"], C["orange"], C["blue"]], alpha=0.85)
    for b, v in zip(bars, vals):
        ax.text(b.get_x() + b.get_width() / 2, v * 1.05, f"{v:.0f}", ha="center", fontsize=7)
    ax.text(2, commit10k * 2.2, "12.5$\\times$ vs\nfull recompute", ha="center", fontsize=7, color=C["blue"])
    ax.annotate("elapsed 2299 ms,\nhot wall only 9 ms\n(metadata planning)", xy=(0.82, 1900), xytext=(0.5, 3600),
                fontsize=6.3, color=C["orange"], ha="center",
                arrowprops=dict(arrowstyle="-", color=C["orange"], linewidth=0.6))
    ax.set_yscale("log"); ax.set_ylim(100, 6000)
    ax.set_ylabel("Latency (ms, log)")
    ax.set_title("(b) 10$^4$-version scale: incremental maintenance", fontsize=8)
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout(w_pad=2.0)
    save(fig, "fig4_ablation")


# ---------- F5 P1 alignment ----------
def f5():
    p1 = rd("_bench_p1_alignment.csv")
    d = p1.delta_min.values; c = p1.semantic_consistency_C.values; lb = p1.theoretical_lower_bound.values
    fig, ax = plt.subplots(figsize=(3.5, 2.5))
    ax.plot(d, c, "o-", color=C["blue"], label="measured $C(\\delta)$")
    ax.plot(d, lb, "s--", color=C["red"], label="theoretical lower bound")
    ax.fill_between(d, lb, c, color=C["blue"], alpha=0.08)
    ax.axhline(0.85, color=C["grey"], linestyle=":", linewidth=0.8)
    ax.axhline(0.80, color=C["grey"], linestyle=":", linewidth=0.8)
    ax.text(58, 0.852, "$C\\geq0.85$", fontsize=6.5, color=C["grey"], ha="right", va="bottom")
    ax.text(58, 0.802, "$C\\geq0.80$", fontsize=6.5, color=C["grey"], ha="right", va="bottom")
    ax.annotate("$\\delta^*\\approx10$ min", xy=(10, 0.874), xytext=(16, 0.905),
                arrowprops=dict(arrowstyle="-", color=C["grey"], lw=0.6), fontsize=7)
    ax.annotate("$\\delta^*\\approx20$ min", xy=(20, 0.844), xytext=(28, 0.87),
                arrowprops=dict(arrowstyle="-", color=C["grey"], lw=0.6), fontsize=7)
    ax.set_xlabel("Injected misalignment $\\delta$ (min)")
    ax.set_ylabel("Semantic consistency $C(\\delta)$")
    ax.set_ylim(0.74, 0.93)
    ax.legend(frameon=False, loc="lower left")
    ax.spines[["top", "right"]].set_visible(False)
    save(fig, "fig5_p1_alignment")


# ---------- F6 P2 D-S fusion ----------
def f6():
    p2 = rd("_bench_p2_ds_fusion.csv")
    ev = p2[p2.event_id.apply(lambda x: str(x).isdigit())].copy()
    ev["event_id"] = pd.to_numeric(ev["event_id"], errors="coerce").astype(int)
    for c in ("s_mean", "bel_final", "rho_measured", "rho_theory"):
        ev[c] = pd.to_numeric(ev[c], errors="coerce")
    cf = p2[p2.event_id.apply(lambda x: "." in str(x) and str(x).replace(".", "", 1).isdigit())].iloc[:, :4].copy()
    cf.columns = ["conflict_frac", "bel_final", "monotonic_ratio", "bel_final_gated"]
    cf = cf.apply(pd.to_numeric, errors="coerce")
    fig, axs = plt.subplots(1, 2, figsize=(7.0, 2.5))
    ax = axs[0]
    x = np.arange(len(ev))
    lab = [f"ev{int(e)}" for e in ev.event_id]
    ax.bar(x, ev.s_mean, width=0.5, color=C["lblue"], label="mean evidence strength $\\bar{s}$")
    ax.scatter(x, [1.0] * len(ev), marker="_", s=220, color=C["blue"], label="fused belief $bel=1-\\prod(1-s_i)$")
    ax.set_ylim(0, 1.12)
    ax.set_xticks(x, lab)
    ax.set_xlabel("CARE site-A anomaly event")
    ax.set_ylabel("$\\bar{s}$ / fused belief")
    ax2 = ax.twinx()
    ax2.plot(x, ev.rho_measured, "o-", color=C["red"], label="$\\rho$ measured")
    ax2.plot(x, ev.rho_theory, "s--", color=C["orange"], label="$\\rho$ closed form")
    ax2.set_ylabel("normalized conflict $\\rho$", color=C["red"])
    ax2.tick_params(axis="y", colors=C["red"])
    ax2.set_ylim(0, 0.8)
    ax.text(0.02, 0.95, "closure error: mean 0.5%, max 1.0%", transform=ax.transAxes,
            fontsize=6.5, va="top")
    h1, l1 = ax.get_legend_handles_labels(); h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, frameon=False, loc="upper left", bbox_to_anchor=(0.0, 0.88))
    ax.set_title("(a) Monotone D-S fusion of power evidence", fontsize=8)
    ax.spines[["top"]].set_visible(False); ax2.spines[["top"]].set_visible(False)

    ax = axs[1]
    xf = np.arange(len(cf))
    ax.bar(xf - 0.18, cf.bel_final, 0.36, color=C["red"], alpha=0.8, label="fused belief $bel$")
    ax.bar(xf + 0.18, cf.bel_final_gated, 0.36, color=C["blue"], alpha=0.8, label="with conflict gating")
    ax2 = ax.twinx()
    ax2.plot(xf, cf.monotonic_ratio, "o--", color=C["grey"], label="monotonic pair ratio")
    ax2.set_ylabel("monotonic ratio", color=C["grey"])
    ax2.tick_params(axis="y", colors=C["grey"]); ax2.set_ylim(0, 1.05)
    for x_, y_ in zip(xf - 0.18, cf.bel_final):
        ax.text(x_, y_ + 0.02, f"{y_:.2f}", ha="center", fontsize=6.3)
    ax.set_xticks(xf, [f"{f:.0%}" for f in cf.conflict_frac])
    ax.set_xlabel("Contradictory evidence fraction")
    ax.set_ylabel("Fused belief")
    ax.set_ylim(0, 1.12)
    h1, l1 = ax.get_legend_handles_labels(); h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, frameon=False, loc="upper right")
    ax.set_title("(b) Conflict collapse and gating recovery", fontsize=8)
    ax.spines[["top"]].set_visible(False); ax2.spines[["top"]].set_visible(False)
    fig.tight_layout(w_pad=2.2)
    save(fig, "fig6_p2_fusion")


# ---------- F7 ERA5 alignment ----------
def f7():
    df = rd("_bench_era5_alignment.csv")
    e1a = df[df.exp == "E1a_asof"].reset_index(drop=True)
    e1b = df[df.exp == "E1b_hourly"].reset_index(drop=True)
    e2 = df[df.exp == "E2_lagscan"]
    e3 = df[df.exp == "E3_bilinear"].set_index("site")
    fig, axs = plt.subplots(1, 3, figsize=(7.2, 2.5), gridspec_kw={"width_ratios": [1.5, 1, 0.62]})
    ax = axs[0]
    x = np.arange(len(e1a)); w = 0.38
    ax.bar(x - w / 2, e1a["corr"], w, color=C["lblue"], label="E1a: 10-min as-of")
    ax.bar(x + w / 2, e1b["corr"], w, color=C["blue"], label="E1b: hourly mean")
    ax.axvline(5.5, color=C["grey"], linewidth=0.7, linestyle=":")
    ax.text(2.5, 0.805, "Kelmarsh", ha="center", fontsize=6.5)
    ax.text(13, 0.805, "Penmanshiel", ha="center", fontsize=6.5)
    ax.set_xticks(x[::2], [s.split("_")[-1] for s in e1a.scope][::2], rotation=45)
    ax.set_ylim(0.80, 0.95)
    ax.set_xlabel("Turbine (site_turbine index)")
    ax.set_ylabel("Pearson $r$ (SCADA vs ERA5 wind)")
    ax.legend(frameon=False, loc="upper right", fontsize=6)
    ax.set_title("(a) Per-turbine alignment", fontsize=8)
    ax.spines[["top", "right"]].set_visible(False)
    ax = axs[1]
    for site, col in [("kelmarsh", C["blue"]), ("penmanshiel", C["red"])]:
        g = e2[e2.site == site].sort_values("lag")
        ax.plot(g.lag, g["corr"], "o-", ms=2.8, color=col, label=site.capitalize())
        peak = g.loc[g["corr"].idxmax()]
        ax.annotate(f"peak {int(peak.lag):+d} h", xy=(peak.lag, peak["corr"]), xytext=(peak.lag + 1.2, peak["corr"]),
                    fontsize=6.3, color=col)
    ax.set_xlabel("Clock-shift hypothesis (h)")
    ax.set_ylabel("Pearson $r$")
    ax.legend(frameon=False, fontsize=6, loc="lower left")
    ax.set_title("(b) Lag scan: no clock bias", fontsize=8)
    ax.spines[["top", "right"]].set_visible(False)
    ax = axs[2]
    sites = ["kelmarsh", "penmanshiel"]
    e1b_site = [e1b[e1b.site == s]["corr"].mean() for s in sites]
    bil = [e3.loc[s, "corr"] for s in sites]
    x = np.arange(2); w = 0.36
    ax.bar(x - w / 2, e1b_site, w, color=C["grey"], alpha=0.7, label="nearest gridpoint\n(hourly, site mean)")
    ax.bar(x + w / 2, bil, w, color=C["green"], alpha=0.85, label="bilinear ($2\\times2$)")
    for x_, y_ in zip(x - w / 2, e1b_site):
        ax.text(x_, y_ + 0.003, f"{y_:.3f}", ha="center", fontsize=6)
    for x_, y_ in zip(x + w / 2, bil):
        ax.text(x_, y_ + 0.003, f"{y_:.3f}", ha="center", fontsize=6)
    ax.set_xticks(x, ["Kelmarsh", "Penman."])
    ax.set_ylim(0.84, 0.962)
    ax.set_ylabel("Pearson $r$")
    ax.legend(frameon=False, fontsize=5.8, loc="upper right")
    ax.set_title("(c) Interpolation gain", fontsize=8)
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout(w_pad=1.6)
    save(fig, "fig7_era5_alignment")


# ---------- F8 six-engine heatmap ----------
def f8():
    s4 = rd("_bench_step4_baselines.csv").iloc[:8].set_index("qid")
    neo = pd.read_csv(os.path.join(LAKE, "_bench_baselines_neo4j.csv"), encoding="utf-8-sig", nrows=8).set_index("qid")
    neb = pd.read_csv(os.path.join(LAKE, "_bench_baselines_nebula.csv"), encoding="utf-8-sig", nrows=8).set_index("qid")
    tsall = pd.read_csv(os.path.join(LAKE, "_bench_baselines_timescale.csv"), encoding="utf-8-sig",
                        skiprows=19, nrows=16)
    tsr = tsall[tsall.variant == "raw"].set_index("qid")
    tsc = tsall[tsall.variant == "compressed"].set_index("qid")
    qids = ["P1", "P2", "P3", "P4", "P5", "P6", "P7", "P8"]
    rows = ["P1\npacket CARE-A", "P2\npacket CARE-B", "P3\npacket CARE-C",
            "P4\nstate KEL.T01", "P5\nstate PEN.T05", "P6\nstate KEL.T03",
            "P7\ntopo v0-2", "P8\ntopo v500-504"]
    M = np.zeros((8, 8))
    for i, qid in enumerate(qids):
        M[i] = [s4.loc[qid, "trino_base_p99"], s4.loc[qid, "trino_pre_p99"],
                s4.loc[qid, "duck_base_p99"], s4.loc[qid, "duck_pre_p99"],
                neo.loc[qid, "neo4j_server_p99"], neb.loc[qid, "nebula_client_p99"],
                tsr.loc[qid, "client_p99"], tsc.loc[qid, "client_p99"]]
    fig, ax = plt.subplots(figsize=(7.0, 2.7))
    im = ax.imshow(M, cmap="YlGnBu", norm=LogNorm(vmin=2, vmax=800), aspect="auto")
    for i in range(8):
        for j in range(8):
            v = M[i, j]
            ax.text(j, i, f"{v:.0f}" if v >= 10 else f"{v:.1f}", ha="center", va="center",
                    fontsize=6.3, color="white" if v > 60 else "#222222")
    ax.set_xticks(range(8), ENGINES, fontsize=6.3)
    ax.set_yticks(range(8), rows, fontsize=6.5)
    cb = fig.colorbar(im, ax=ax, fraction=0.025, pad=0.01)
    cb.set_label("P99 latency (ms, log)", fontsize=7)
    cb.ax.tick_params(labelsize=6.5)
    ax.set_title("Replay workload P99 latency across six storage/query engines", fontsize=8)
    save(fig, "fig8_engine_heatmap")


if __name__ == "__main__":
    f1(); f2(); f3(); f4(); f5(); f6(); f7(); f8()
    print("all figures done")
