# -*- coding: utf-8 -*-
"""证据包回放 P99 扩展评测: 8 场景 x 2 变体 x (1 冷 + 60 热)。

动机: 原始评测 10 次热跑以 max 作为 P99 (保守口径), 样本量小;
本扩展以 60 次热跑提供线性插值分位数 (P50/P95/P99) 与 max 对照,
并给出同口径 P50/P99 加速比与行集一致性校验。
独立输出文件, 不覆盖原始 _bench_replay_precache.csv。

前置: live stack (SeaweedFS + Nessie + Iceberg + Trino@18180) 就绪。
输出: data/lakehouse/_bench_replay_precache_ext{N}_detail.csv   (逐次明细)
      data/lakehouse/_bench_replay_precache_ext{N}_summary.csv  (分位汇总)
用法: python bench_replay_p99_extended.py [--runs 60] [--only P1]
"""
import argparse
import os
import time

import pandas as pd

from bench_replay import SCENES, rowset
from build_tsg import LAKE, run_trino


def pct(sorted_vals, p):
    """线性插值分位 (与 numpy.quantile linear 口径一致), 输入须升序。"""
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    idx = p / 100.0 * (len(sorted_vals) - 1)
    lo = int(idx)
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = idx - lo
    return round(sorted_vals[lo] * (1 - frac) + sorted_vals[hi] * frac, 1)


def main(runs, only):
    scenes = [s for s in SCENES if not only or s["qid"] == only]
    tag = f"ext{runs}" + ("" if not only else f"_{only}")
    detail_out = os.path.join(LAKE, f"_bench_replay_precache_{tag}_detail.csv")
    summary_out = os.path.join(LAKE, f"_bench_replay_precache_{tag}_summary.csv")
    recs, summary = [], []
    for sc in scenes:
        first = {}
        base_stat = None
        for variant, sql in (("baseline", sc["base"]), ("precached", sc["pre"])):
            times = []
            for i in range(1, runs + 2):  # 1 冷 + runs 热
                t0 = time.time()
                _, rows, st = run_trino(sql)
                el = st.get("elapsedTimeMillis") or round((time.time() - t0) * 1000)
                times.append(el)
                if i == 1:
                    first[variant] = (len(rows), rowset(rows))
                recs.append(dict(qid=sc["qid"], label=sc["label"], variant=variant, run=i,
                                 elapsed_ms=el, client_ms=round((time.time() - t0) * 1000),
                                 rows_returned=len(rows)))
            hot = sorted(times[1:])
            stat = dict(p50=pct(hot, 50), p95=pct(hot, 95), p99=pct(hot, 99), mx=hot[-1])
            if variant == "baseline":
                base_stat = stat
            else:
                ok = "OK" if first["baseline"] == first["precached"] else "WARN(rowset diff)"
                sp50 = round(base_stat["p50"] / max(stat["p50"], 0.1), 1)
                sp99 = round(base_stat["p99"] / max(stat["p99"], 0.1), 1)
                summary.append(dict(qid=sc["qid"], label=sc["label"], hot_runs=runs,
                                    base_p50=base_stat["p50"], base_p99=base_stat["p99"],
                                    base_max=base_stat["mx"],
                                    pre_p50=stat["p50"], pre_p95=stat["p95"],
                                    pre_p99=stat["p99"], pre_max=stat["mx"],
                                    speedup_p50=sp50, speedup_p99=sp99, check=ok))
                print(f"[{sc['qid']}] baseline P50/P99={base_stat['p50']}/{base_stat['p99']}ms -> "
                      f"precached P50/P95/P99/max={stat['p50']}/{stat['p95']}/{stat['p99']}/{stat['mx']}ms "
                      f"加速(P50/P99)={sp50}/{sp99}x 校验={ok}", flush=True)
    pd.DataFrame(recs).to_csv(detail_out, index=False, encoding="utf-8-sig")
    pd.DataFrame(summary).to_csv(summary_out, index=False, encoding="utf-8-sig")
    if summary:
        worst = max(s["pre_p99"] for s in summary)
        verdict = "达标" if worst < 100 else "未达标"
        print(f"\n预物化全场景热 P99 (插值, n={runs}) 最大 = {worst}ms -> P99<100ms {verdict}", flush=True)
    print(f"明细: {detail_out}\n汇总: {summary_out}", flush=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=60, help="热跑次数 (默认 60)")
    ap.add_argument("--only", default=None, help="仅跑单个场景, 如 P1")
    a = ap.parse_args()
    main(a.runs, a.only)
