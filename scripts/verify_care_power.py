# -*- coding: utf-8 -*-
"""CARE A 场功率列核验 (P2 caveat: 事件窗功率≈0).

疑点: bench_p2_ds_fusion.pull_events 取 power_\\d+_avg 最小编号 = power_29_avg,
    而 feature_description.csv: power_29 = "Possible grid active power" (可用容量,
    非实际出力), power_30 = "Grid power" (实际有功 kW)。

核验内容:
  1) 全 22 张 A 场 datasets 表: power_29_avg / power_30_avg / sensor_50 分布
  2) 发电子集 (wind_speed_3_avg>=4) 两列量级 → 判定有效功率列与单位
  3) 事件窗 vs 非事件窗 (event_info 22 窗) 两列对比
  4) 按 P2 同公式 (pw>0 pooled P75 基线 + |pw-μ|/(4σ) 4σ 饱和) 换 power_30_avg
     复算异常事件 s̄, 对比原 power_29 结果 → 机制结论是否保持
产物: data/lakehouse/_verify_care_power.csv
"""
import csv
import glob
import os
import re
import statistics

import pandas as pd

BASE = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1"
A_DIR = os.path.join(BASE, "data", "extracted", "care", "Wind Farm A")
OUT = os.path.join(BASE, "data", "lakehouse", "_verify_care_power.csv")
COLS = ["time_stamp", "status_type_id", "wind_speed_3_avg",
        "power_29_avg", "power_29_max", "power_30_avg", "power_30_max", "sensor_50"]


def stats(xs):
    if not xs:
        return "n=0"
    xs = sorted(xs)
    n = len(xs)
    q = lambda p: xs[min(n - 1, int(p * n))]
    return (f"n={n} 非零率={sum(1 for x in xs if x != 0) / n:.2f} "
            f"P50={q(.5):.1f} P75={q(.75):.1f} P95={q(.95):.1f} max={xs[-1]:.1f}")


def main():
    ei = pd.read_csv(os.path.join(A_DIR, "event_info.csv"), sep=";")
    windows = [(int(r.event_id), str(r.event_label), str(r.event_start), str(r.event_end))
               for r in ei.itertuples()]

    files = sorted(glob.glob(os.path.join(A_DIR, "datasets", "*.csv")),
                   key=lambda p: int(re.search(r"(\d+)\.csv$", p).group(1)))
    print(f"A 场 datasets 表 {len(files)} 张, 事件窗 {len(windows)} 个", flush=True)

    per_file, all_p29, all_p30, win_rows = [], [], [], []
    for fp in files:
        fid = int(re.search(r"(\d+)\.csv$", fp).group(1))
        df = pd.read_csv(fp, sep=";", usecols=COLS, parse_dates=["time_stamp"])
        gen = df[df.wind_speed_3_avg >= 4.0]  # 发电子集 (超过典型切入风速)
        row = dict(
            file=fid, rows=len(df),
            p29_all=stats(df.power_29_avg.tolist()), p30_all=stats(df.power_30_avg.tolist()),
            p29_gen=stats(gen.power_29_avg.tolist()), p30_gen=stats(gen.power_30_avg.tolist()),
        )
        per_file.append(row)
        all_p29 += df.power_29_avg.dropna().tolist()
        all_p30 += df.power_30_avg.dropna().tolist()
        # 事件窗归属: dataset CSV 无 event_id 列, 但 CARE 官方按 event 切分 —
        # 用时间重叠近似: 事件窗内的时间戳样本
        for eid, label, t0, t1 in windows:
            m = df[(df.time_stamp >= t0) & (df.time_stamp <= t1)]
            if len(m):
                win_rows.append(dict(file=fid, eid=eid, label=label, n=len(m),
                                     p29_mean=m.power_29_avg.mean(), p30_mean=m.power_30_avg.mean(),
                                     p30_p50=m.power_30_avg.quantile(.5),
                                     p30_nz=float((m.power_30_avg != 0).mean()),
                                     ws_mean=m.wind_speed_3_avg.mean()))

    print("\n== 1) 全表分布 (22 张合并) ==", flush=True)
    print("power_29_avg:", stats(all_p29), flush=True)
    print("power_30_avg:", stats(all_p30), flush=True)
    print("\n== 2) 发电子集 (wind>=4m/s) 分文件 (前 8) ==", flush=True)
    for r in per_file[:8]:
        print(f"  #{r['file']:<3} rows={r['rows']:<6} p29_gen[{r['p29_gen']}]  p30_gen[{r['p30_gen']}]", flush=True)

    print("\n== 3) 事件窗功率均值 (按事件) ==", flush=True)
    by_ev = {}
    for w in win_rows:
        by_ev.setdefault((w["eid"], w["label"]), []).append(w)
    for (eid, label), ws in sorted(by_ev.items()):
        p30 = [w["p30_mean"] for w in ws]
        p29 = [w["p29_mean"] for w in ws]
        print(f"  ev{eid:<3} {label[:10]:<11} n_file={len(ws):<3} "
              f"p29_mean={statistics.mean(p29):>9.2f}  p30_mean={statistics.mean(p30):>9.2f}", flush=True)

    # 4) P2 同公式复算: power_30_avg
    def p2_recalc(col):
        pos = sorted(x for x in (all_p30 if col == "p30" else all_p29) if x > 0)
        if len(pos) < 100:
            return None
        q1, q2, q3 = statistics.quantiles(pos, n=4)
        mu, sd = q2, (q3 - q1) / 1.349
        out = []
        for (eid, label), ws in sorted(by_ev.items()):
            if "normal" in label.lower():
                continue
            vals = []
            for w in ws:
                vals.append(w["p30_mean"] if col == "p30" else w["p29_mean"])
            s = min(abs(statistics.mean(vals) - mu) / (4 * sd), 0.99)
            out.append((eid, label, s))
        return mu, sd, out

    print("\n== 4) P2 公式复算 (窗均值 vs pooled P75 基线) ==", flush=True)
    for col in ("p29", "p30"):
        r = p2_recalc(col)
        if r is None:
            print(f"  {col}: pw>0 样本不足, 基线不可用", flush=True)
            continue
        mu, sd, out = r
        ss = ", ".join(f"ev{e}={s:.3f}" for e, _, s in out)
        print(f"  {col}: μ(P75)={mu:.2f} σ(IQR)={sd:.2f} | {ss}", flush=True)

    with open(OUT, "w", newline="", encoding="utf-8") as f:
        wr = csv.writer(f)
        wr.writerow(["section", "a", "b", "c", "d", "e"])
        for r in per_file:
            wr.writerow(["per_file", r["file"], r["rows"], r["p29_gen"], r["p30_gen"], ""])
        for w in win_rows:
            wr.writerow(["window", w["file"], w["eid"], w["label"], w["p29_mean"], w["p30_mean"]])
    print(f"\nVERIFY DONE → {OUT}", flush=True)


if __name__ == "__main__":
    main()
