# -*- coding: utf-8 -*-
"""证据包回放评测 (Q1-2): 基线 (运行时 JOIN / 全表扫描) vs 预物化 (evidence_packets / topo_index 点查)。

负载: 8 场景 x 2 变体 x (1 冷 + 10 热); 热跑统计 P50/P95/P99
(10 次小样本近似: P50=第5, P95=第9, P99=第10=max, 保守)。
目标: 预物化后全场景热 P99 < 100ms (方案创新点2)。
输出: data/lakehouse/_bench_replay_precache.csv
"""
import os
import time

import pandas as pd

from build_tsg import LAKE, run_trino

RUNS = 11  # 1 冷 + 10 热

TS = "TIMESTAMP '{}'"


def q_packet_base(subject, pred, t0, t1):
    # 回放邻接语义与 evidence_packets 展开一致 (meets/overlaps/before)
    return f"""
SELECT c.claim_id, c.subject_id, c.object_value, c.valid_from, c.valid_to, r.relation
FROM iceberg.tsg.claims c
LEFT JOIN iceberg.tsg.allen_relations r
  ON r.left_claim_id = c.claim_id AND r.relation IN ('meets', 'overlaps', 'before')
WHERE c.subject_id = '{subject}' AND c.predicate = '{pred}'
  AND c.valid_from >= {TS.format(t0)} AND c.valid_from < {TS.format(t1)}
ORDER BY c.valid_from LIMIT 20"""


def q_packet_pre(subject, pred, t0, t1):
    return f"""
SELECT claim_id, subject_id, object_value, valid_from, valid_to, relation
FROM iceberg.tsg.evidence_packets
WHERE subject_id = '{subject}' AND predicate = '{pred}'
  AND valid_from >= {TS.format(t0)} AND valid_from < {TS.format(t1)}
ORDER BY valid_from LIMIT 20"""


def q_scan_base(subject, pred, t0, t1):
    # 状态声明无邻接: 基线为 claims 单表扫描 (无聚簇, 依赖逐行过滤)
    return f"""
SELECT claim_id, subject_id, object_value, valid_from, valid_to
FROM iceberg.tsg.claims
WHERE subject_id = '{subject}' AND predicate = '{pred}'
  AND valid_from >= {TS.format(t0)} AND valid_from < {TS.format(t1)}
ORDER BY valid_from LIMIT 20"""


def q_scan_pre(subject, pred, t0, t1):
    return f"""
SELECT claim_id, subject_id, object_value, valid_from, valid_to
FROM iceberg.tsg.evidence_packets
WHERE subject_id = '{subject}' AND predicate = '{pred}'
  AND valid_from >= {TS.format(t0)} AND valid_from < {TS.format(t1)}
ORDER BY valid_from LIMIT 20"""


def q_topo_base(a, b):
    return f"""
SELECT topo_version, count(*) AS n_claims,
       sum(CASE WHEN object_value = 'True' THEN 1 ELSE 0 END) AS n_closed
FROM iceberg.tsg.claims
WHERE predicate = 'cim:Breaker.closed' AND topo_version BETWEEN {a} AND {b}
GROUP BY topo_version ORDER BY topo_version"""


def q_topo_pre(a, b):
    return f"""
SELECT topo_version, n_claims, n_closed FROM iceberg.tsg.topo_index
WHERE topo_version BETWEEN {a} AND {b} ORDER BY topo_version"""


FAIL_EVT = "cim:Equipment.failureEvent"
STATE = "cim:Equipment.operatingState"
SCENES = [
    dict(qid="P1", label="证据包 CARE_A 2015Q3 故障+Allen 邻接",
         base=q_packet_base("SIM.CARE_A", FAIL_EVT, "2015-07-01 00:00:00", "2015-10-01 00:00:00"),
         pre=q_packet_pre("SIM.CARE_A", FAIL_EVT, "2015-07-01 00:00:00", "2015-10-01 00:00:00")),
    dict(qid="P2", label="证据包 CARE_B 全历史故障+邻接",
         base=q_packet_base("SIM.CARE_B", FAIL_EVT, "2000-01-01 00:00:00", "2030-01-01 00:00:00"),
         pre=q_packet_pre("SIM.CARE_B", FAIL_EVT, "2000-01-01 00:00:00", "2030-01-01 00:00:00")),
    dict(qid="P3", label="证据包 CARE_C 全历史故障+邻接",
         base=q_packet_base("SIM.CARE_C", FAIL_EVT, "2000-01-01 00:00:00", "2030-01-01 00:00:00"),
         pre=q_packet_pre("SIM.CARE_C", FAIL_EVT, "2000-01-01 00:00:00", "2030-01-01 00:00:00")),
    dict(qid="P4", label="状态区间 KEL.T01 2016 全年",
         base=q_scan_base("UK.KEL.T01", STATE, "2016-01-01 00:00:00", "2017-01-01 00:00:00"),
         pre=q_scan_pre("UK.KEL.T01", STATE, "2016-01-01 00:00:00", "2017-01-01 00:00:00")),
    dict(qid="P5", label="状态区间 PEN.T05 2021 全年",
         base=q_scan_base("UK.PEN.T05", STATE, "2021-01-01 00:00:00", "2022-01-01 00:00:00"),
         pre=q_scan_pre("UK.PEN.T05", STATE, "2021-01-01 00:00:00", "2022-01-01 00:00:00")),
    dict(qid="P6", label="状态区间 KEL.T03 2019-2020",
         base=q_scan_base("UK.KEL.T03", STATE, "2019-01-01 00:00:00", "2021-01-01 00:00:00"),
         pre=q_scan_pre("UK.KEL.T03", STATE, "2019-01-01 00:00:00", "2021-01-01 00:00:00")),
    dict(qid="P7", label="拓扑绑定 version 0-2 聚合",
         base=q_topo_base(0, 2), pre=q_topo_pre(0, 2)),
    dict(qid="P8", label="拓扑绑定 version 500-504 聚合",
         base=q_topo_base(500, 504), pre=q_topo_pre(500, 504)),
]


def rowset(rows):
    return sorted(str(r) for r in rows)


def main(only=None):
    scenes = [s for s in SCENES if not only or s["qid"] == only]
    out = os.path.join(LAKE, f"_bench_replay_precache{'_' + only if only else ''}.csv")
    recs, summary = [], []
    for sc in scenes:
        first = {}
        for variant, sql in (("baseline", sc["base"]), ("precached", sc["pre"])):
            times = []
            for i in range(1, RUNS + 1):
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
            p50, p95, p99 = hot[4], hot[8], hot[9]
            if variant == "baseline":
                base_stat = (p50, p99)
            else:
                ok = "OK" if first["baseline"] == first["precached"] else "WARN(行集差异)"
                speed = round(base_stat[1] / max(p99, 1), 1)
                summary.append(dict(qid=sc["qid"], label=sc["label"],
                                    base_p50=base_stat[0], base_p99=base_stat[1],
                                    pre_p50=p50, pre_p95=p95, pre_p99=p99,
                                    speedup=speed, check=ok))
                print(f"[{sc['qid']}] {sc['label']}: baseline P50/P99={base_stat[0]}/{base_stat[1]}ms "
                      f"-> precached P50/P95/P99={p50}/{p95}/{p99}ms 加速{speed}x 校验={ok}", flush=True)
    df = pd.DataFrame(recs)
    df.to_csv(out, index=False, encoding="utf-8-sig")
    worst = max(s["pre_p99"] for s in summary)
    verdict = "达标" if worst < 100 else "未达标"
    print(f"\n预物化全场景热 P99 最大 = {worst}ms -> P99<100ms {verdict}", flush=True)
    print(f"明细已写入 {out}", flush=True)


if __name__ == "__main__":
    import sys
    only = sys.argv[sys.argv.index("--only") + 1] if "--only" in sys.argv else None
    main(only)
