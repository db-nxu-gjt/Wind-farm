# -*- coding: utf-8 -*-
"""步骤 4 基线对比 (方案 §4.2/§4.4): 统一 8 场景回放负载, 三方对照:
  A. Trino 全量重算 (claims 扫描 + allen JOIN = "无预物化"消融)   ← 复用 _bench_replay_precache.csv
  B. Trino 预物化 (evidence_packets / topo_index 点查, 湖仓栈)    ← 同上
  C. DuckDB+Parquet 本地直扫 (嵌入式 OLAP 路线, 双变体同构改写)   ← 本脚本
口径: A/B 为 Trino 服务端 elapsedTimeMillis; C 为进程内 client wall (嵌入式无网络栈)。
产物: data/baseline_export/*.parquet (Iceberg 索引表导出) → data/lakehouse/_bench_step4_baselines.csv
"""
import csv
import os
import statistics
import time

import pyarrow.parquet as pq

from config import ICEBERG_S3_PROPS, NESSIE_ICEBERG_URI
from build_tsg import BASE, LAKE
from bench_replay import SCENES

RUNS = 11  # 1 冷 + 10 热
EXP = os.path.join(BASE, "data", "baseline_export")
OUT = os.path.join(LAKE, "_bench_step4_baselines.csv")
P = {n: os.path.join(EXP, n + ".parquet") for n in ("evidence_packets", "topo_index")}
P.update({n: os.path.join(LAKE, "tsg", n + ".parquet") for n in ("claims", "allen_relations")})

TS = "TIMESTAMP '{}'"


def export_tables():
    """Iceberg 索引表 → 本地 parquet (幂等, 已存在跳过)"""
    os.makedirs(EXP, exist_ok=True)
    from pyiceberg.catalog import load_catalog
    cat = load_catalog("sr1", **{
        "type": "rest", "uri": NESSIE_ICEBERG_URI,
        **ICEBERG_S3_PROPS,
        "s3.region": "us-east-1"})
    for n in ("evidence_packets", "topo_index"):
        if os.path.exists(P[n]):
            continue
        t = cat.load_table(f"tsg.{n}")
        tab = t.scan().to_arrow()
        pq.write_table(tab, P[n])
        print(f"导出 tsg.{n}: {tab.num_rows} 行 → {P[n]}", flush=True)
    for n in ("claims", "allen_relations"):
        if not os.path.exists(P[n]):
            print(f"警告: 本地 {P[n]} 不存在 (构建时产物)", flush=True)


def duck_scenes():
    """8 场景 × 2 变体的 DuckDB 同构改写 (语义与 bench_replay.SCENES 一致)"""
    C, A, E, T = (P["claims"], P["allen_relations"], P["evidence_packets"], P["topo_index"])

    def packet_base(sub, pred, t0, t1):
        return f"""SELECT c.claim_id, c.subject_id, c.object_value, c.valid_from, c.valid_to, r.relation
FROM read_parquet('{C}') c LEFT JOIN read_parquet('{A}') r
  ON r.left_claim_id = c.claim_id AND r.relation IN ('meets','overlaps','before')
WHERE c.subject_id = '{sub}' AND c.predicate = '{pred}'
  AND c.valid_from >= {TS.format(t0)} AND c.valid_from < {TS.format(t1)}
ORDER BY c.valid_from LIMIT 20"""

    def packet_pre(sub, pred, t0, t1):
        return f"""SELECT claim_id, subject_id, object_value, valid_from, valid_to, relation
FROM read_parquet('{E}') WHERE subject_id = '{sub}' AND predicate = '{pred}'
  AND valid_from >= {TS.format(t0)} AND c.valid_from < {TS.format(t1)}
ORDER BY valid_from LIMIT 20""".replace("c.valid_from", "valid_from")

    def scan_base(sub, pred, t0, t1):
        return f"""SELECT claim_id, subject_id, object_value, valid_from, valid_to
FROM read_parquet('{C}') WHERE subject_id = '{sub}' AND predicate = '{pred}'
  AND valid_from >= {TS.format(t0)} AND valid_from < {TS.format(t1)}
ORDER BY valid_from LIMIT 20"""

    def scan_pre(sub, pred, t0, t1):
        return f"""SELECT claim_id, subject_id, object_value, valid_from, valid_to
FROM read_parquet('{E}') WHERE subject_id = '{sub}' AND predicate = '{pred}'
  AND valid_from >= {TS.format(t0)} AND valid_from < {TS.format(t1)}
ORDER BY valid_from LIMIT 20"""

    def topo_base(a, b):
        return f"""SELECT topo_version, count(*) AS n_claims,
       sum(CASE WHEN object_value = 'True' THEN 1 ELSE 0 END) AS n_closed
FROM read_parquet('{C}') WHERE predicate = 'cim:Breaker.closed' AND topo_version BETWEEN {a} AND {b}
GROUP BY topo_version ORDER BY topo_version"""

    def topo_pre(a, b):
        return f"""SELECT topo_version, n_claims, n_closed FROM read_parquet('{T}')
WHERE topo_version BETWEEN {a} AND {b} ORDER BY topo_version"""

    # 8 场景参数 (与 bench_replay.SCENES 一致, 硬编码免解析)
    FAIL, STATE = "cim:Equipment.failureEvent", "cim:Equipment.operatingState"
    W = ("2000-01-01 00:00:00", "2030-01-01 00:00:00")
    ARGS = {
        "P1": ("packet", "SIM.CARE_A", FAIL, "2015-07-01 00:00:00", "2015-10-01 00:00:00"),
        "P2": ("packet", "SIM.CARE_B", FAIL, *W),
        "P3": ("packet", "SIM.CARE_C", FAIL, *W),
        "P4": ("scan", "UK.KEL.T01", STATE, "2016-01-01 00:00:00", "2017-01-01 00:00:00"),
        "P5": ("scan", "UK.PEN.T05", STATE, "2021-01-01 00:00:00", "2022-01-01 00:00:00"),
        "P6": ("scan", "UK.KEL.T03", STATE, "2019-01-01 00:00:00", "2021-01-01 00:00:00"),
        "P7": ("topo", 0, 2),
        "P8": ("topo", 500, 504),
    }
    out = []
    for sc in SCENES:
        kind = ARGS[sc["qid"]]
        if kind[0] == "packet":
            _, sub, pred, t0, t1 = kind
            out.append(dict(sc, d_base=packet_base(sub, pred, t0, t1), d_pre=packet_pre(sub, pred, t0, t1)))
        elif kind[0] == "scan":
            _, sub, pred, t0, t1 = kind
            out.append(dict(sc, d_base=scan_base(sub, pred, t0, t1), d_pre=scan_pre(sub, pred, t0, t1)))
        else:
            _, a, b = kind
            out.append(dict(sc, d_base=topo_base(a, b), d_pre=topo_pre(a, b)))
    return out


def run_duck(con, sql):
    t0 = time.perf_counter()
    rows = con.execute(sql).fetchall()
    return rows, round((time.perf_counter() - t0) * 1000)


def main():
    export_tables()
    import duckdb
    con = duckdb.connect()
    con.execute("SET threads TO 4")
    scenes = duck_scenes()
    tri_summary = {}
    tri_path = os.path.join(LAKE, "_bench_replay_precache.csv")
    if os.path.exists(tri_path):
        with open(tri_path, encoding="utf-8-sig") as f:
            for r in csv.DictReader(f):  # 明细行: qid,label,variant,run,elapsed_ms,...
                q, v = r.get("qid"), r.get("variant")
                if q and v and r.get("elapsed_ms"):
                    tri_summary.setdefault((q, v), []).append(float(r["elapsed_ms"]))
    rows_out = []
    print(f"{'qid':<4}{'DuckDB 基线 P50/P99':>24}{'DuckDB 预物化 P50/P99':>24}{'行集一致':>10}", flush=True)
    for sc in scenes:
        stat = {}
        first = {}
        for variant, sql in (("baseline", sc["d_base"]), ("precached", sc["d_pre"])):
            times = []
            for i in range(RUNS):
                rows, el = run_duck(con, sql)
                times.append(el)
                if i == 0:
                    first[variant] = sorted(str(r) for r in rows)
            hot = sorted(times[1:])
            stat[variant] = (hot[4], hot[8], hot[9])
            for i, el in enumerate(times, 1):
                rows_out.append(dict(qid=sc["qid"], label=sc["label"], variant=variant,
                                     engine="duckdb_local", run=i, elapsed_ms=el,
                                     rows_returned=len(rows)))
        ok = "OK" if first["baseline"] == first["precached"] else "WARN"
        print(f"{sc['qid']:<4}{stat['baseline'][0]:>11}/{stat['baseline'][2]:<12}"
              f"{stat['precached'][0]:>11}/{stat['precached'][2]:<12}{ok:>10}", flush=True)

    # 汇总三方矩阵
    print("\n== 步骤 4 三方基线矩阵 (热跑 ms) ==", flush=True)
    print(f"{'qid':<4}{'Trino全量重算':>16}{'Trino预物化':>16}{'Duck全量':>12}{'Duck预物化':>12}", flush=True)
    summ = []
    for sc in scenes:
        q = sc["qid"]
        db = [r["elapsed_ms"] for r in rows_out if r["qid"] == q and r["variant"] == "baseline"][1:]
        dp = [r["elapsed_ms"] for r in rows_out if r["qid"] == q and r["variant"] == "precached"][1:]
        def ps(xs):
            s = sorted(xs)
            return (s[len(s) // 2], s[-1]) if s else (None, None)
        b1, b2 = ps(tri_summary.get((q, "baseline"), []))
        p1, p2 = ps(tri_summary.get((q, "precached"), []))
        d1, d2 = ps(db)
        e1, e2 = ps(dp)
        summ.append(dict(qid=q, trino_base_p50=b1, trino_base_p99=b2, trino_pre_p50=p1,
                         trino_pre_p99=p2, duck_base_p50=d1, duck_base_p99=d2,
                         duck_pre_p50=e1, duck_pre_p99=e2))
        fmt = lambda x: f"{x:.0f}" if x is not None else "-"
        print(f"{q:<4}{fmt(b1):>8}/{fmt(b2):<8}{fmt(p1):>8}/{fmt(p2):<8}{fmt(d1):>6}/{fmt(d2):<7}{fmt(e1):>6}/{fmt(e2):<6}", flush=True)

    with open(OUT, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(list(summ[0].keys()))
        w.writerows([list(s.values()) for s in summ])
        w.writerow([])
        w.writerow(list(rows_out[0].keys()))
        w.writerows([list(r.values()) for r in rows_out])
    print(f"\nSTEP4 BASELINE BENCH DONE → {OUT}", flush=True)


if __name__ == "__main__":
    main()
