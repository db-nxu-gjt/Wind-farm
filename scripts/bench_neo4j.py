# -*- coding: utf-8 -*-
"""步骤 4 图基线: Neo4j 5-community (Docker sr1-neo4j) 上的 TSG 声明图回放负载。

bench_replay/bench_baselines 8 场景的 Cypher 同语义改写:
  证据包: (:Entity {entity_id})-[:HAS_CLAIM]->(:Claim) + OPTIONAL MATCH (c)-[:ALLEN]->()
          (WHERE r.relation IN [...] 即 LEFT JOIN 语义)
  状态扫描: Entity 邻接 + 谓词/时窗过滤 (ISO 字符串字典序比较)
  拓扑聚合: Claim(predicate, topo_version) 复合范围索引 + GROUP BY
口径: server_ms = result_available_after + result_consumed_after (与 Trino elapsedTimeMillis 同为服务端执行);
      client_ms = 进程内 wall (含 Bolt 往返)。RUNS=11 (1 冷 + 10 热), 热跑 P50/P95/P99 = 第 5/9/10 (保守)。
行集校验: 每场景与 DuckDB 参照实现 (claims/allen parquet) 归一化对比。
产物: data/lakehouse/_bench_baselines_neo4j.csv (摘要 + 明细)
"""
import csv
import os
import time

from config import NEO4J_PASSWORD, NEO4J_USER, NEO4J_URI

BASE = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1"
LAKE = os.path.join(BASE, "data", "lakehouse")
OUT = os.path.join(LAKE, "_bench_baselines_neo4j.csv")
STEP4 = os.path.join(LAKE, "_bench_step4_baselines.csv")
URI, AUTH = NEO4J_URI, (NEO4J_USER, NEO4J_PASSWORD)
RUNS = 11
FAIL, STATE = "cim:Equipment.failureEvent", "cim:Equipment.operatingState"

CY_PACKET = """
MATCH (e:Entity {entity_id:$sub})-[:HAS_CLAIM]->(c:Claim)
WHERE c.predicate = $pred AND c.valid_from >= $t0 AND c.valid_from < $t1
OPTIONAL MATCH (c)-[r:ALLEN]->(d:Claim) WHERE r.relation IN ['meets','overlaps','before']
RETURN c.claim_id AS claim_id, c.subject_id AS subject_id, c.object_value AS object_value,
       c.valid_from AS valid_from, c.valid_to AS valid_to, r.relation AS relation
ORDER BY c.valid_from LIMIT 20"""

CY_SCAN = """
MATCH (e:Entity {entity_id:$sub})-[:HAS_CLAIM]->(c:Claim)
WHERE c.predicate = $pred AND c.valid_from >= $t0 AND c.valid_from < $t1
RETURN c.claim_id AS claim_id, c.subject_id AS subject_id, c.object_value AS object_value,
       c.valid_from AS valid_from, c.valid_to AS valid_to
ORDER BY c.valid_from LIMIT 20"""

CY_TOPO = """
MATCH (c:Claim) WHERE c.predicate = 'cim:Breaker.closed'
  AND c.topo_version >= $a AND c.topo_version <= $b
RETURN c.topo_version AS topo_version, count(*) AS n_claims,
       sum(CASE WHEN c.object_value = 'True' THEN 1 ELSE 0 END) AS n_closed
ORDER BY topo_version"""

W = ("2000-01-01T00:00:00", "2030-01-01T00:00:00")
SCENES = [
    dict(qid="P1", label="证据包 CARE_A 2015Q3 故障+Allen 邻接", cy=CY_PACKET, kind="packet",
         params=dict(sub="SIM.CARE_A", pred=FAIL, t0="2015-07-01T00:00:00", t1="2015-10-01T00:00:00")),
    dict(qid="P2", label="证据包 CARE_B 全历史故障+邻接", cy=CY_PACKET, kind="packet",
         params=dict(sub="SIM.CARE_B", pred=FAIL, t0=W[0], t1=W[1])),
    dict(qid="P3", label="证据包 CARE_C 全历史故障+邻接", cy=CY_PACKET, kind="packet",
         params=dict(sub="SIM.CARE_C", pred=FAIL, t0=W[0], t1=W[1])),
    dict(qid="P4", label="状态区间 KEL.T01 2016 全年", cy=CY_SCAN, kind="scan",
         params=dict(sub="UK.KEL.T01", pred=STATE, t0="2016-01-01T00:00:00", t1="2017-01-01T00:00:00")),
    dict(qid="P5", label="状态区间 PEN.T05 2021 全年", cy=CY_SCAN, kind="scan",
         params=dict(sub="UK.PEN.T05", pred=STATE, t0="2021-01-01T00:00:00", t1="2022-01-01T00:00:00")),
    dict(qid="P6", label="状态区间 KEL.T03 2019-2020", cy=CY_SCAN, kind="scan",
         params=dict(sub="UK.KEL.T03", pred=STATE, t0="2019-01-01T00:00:00", t1="2021-01-01T00:00:00")),
    dict(qid="P7", label="拓扑绑定 version 0-2 聚合", cy=CY_TOPO, kind="topo", params=dict(a=0, b=2)),
    dict(qid="P8", label="拓扑绑定 version 500-504 聚合", cy=CY_TOPO, kind="topo", params=dict(a=500, b=504)),
]

INDEXES = [
    "CREATE INDEX entity_id_idx IF NOT EXISTS FOR (e:Entity) ON (e.entity_id)",
    "CREATE INDEX claim_pred_topo_idx IF NOT EXISTS FOR (c:Claim) ON (c.predicate, c.topo_version)",
    "CREATE INDEX claim_subj_pred_idx IF NOT EXISTS FOR (c:Claim) ON (c.subject_id, c.predicate)",
]


def norm_n4(rows, kind):
    if kind == "topo":
        return sorted((int(r["topo_version"]), int(r["n_claims"]), int(r["n_closed"])) for r in rows)
    key = ("claim_id", "valid_from") if kind == "scan" else ("claim_id", "valid_from", "relation")
    return sorted(tuple(str(r.get(k)) if k != "relation" else (r.get(k) or "") for k in key) for r in rows)


def duck_reference(sc):
    """DuckDB 参照实现 (基线语义, 与 bench_baselines.duck_scenes 同数据源)。
    注意: parquet valid_* 为 adjustedToUTC, DuckDB 会话时区 (+8) 会转本地墙钟 →
    SET TimeZone='UTC' + astimezone 归一, 与 Neo4j/Trino 的 UTC 字面值对齐。"""
    from datetime import timezone
    import duckdb

    def iso(dt):
        if dt is None:
            return ""
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt.strftime("%Y-%m-%dT%H:%M:%S")

    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    C = os.path.join(LAKE, "tsg", "claims.parquet").replace("\\", "/")
    A = os.path.join(LAKE, "tsg", "allen_relations.parquet").replace("\\", "/")
    p = {k: (v.replace("T", " ") if k in ("t0", "t1") else v) for k, v in sc["params"].items()}
    if sc["kind"] == "packet":
        sql = f"""SELECT c.claim_id, c.valid_from, r.relation FROM read_parquet('{C}') c
LEFT JOIN read_parquet('{A}') r ON r.left_claim_id = c.claim_id AND r.relation IN ('meets','overlaps','before')
WHERE c.subject_id = '{p['sub']}' AND c.predicate = '{p['pred']}'
  AND c.valid_from >= TIMESTAMP '{p['t0']}' AND c.valid_from < TIMESTAMP '{p['t1']}'
ORDER BY c.valid_from LIMIT 20"""
        return sorted((str(int(r[0])), iso(r[1]), r[2] or "")
                      for r in con.execute(sql).fetchall())
    if sc["kind"] == "scan":
        sql = f"""SELECT claim_id, valid_from FROM read_parquet('{C}')
WHERE subject_id = '{p['sub']}' AND predicate = '{p['pred']}'
  AND valid_from >= TIMESTAMP '{p['t0']}' AND valid_from < TIMESTAMP '{p['t1']}'
ORDER BY valid_from LIMIT 20"""
        return sorted((str(int(r[0])), iso(r[1]))
                      for r in con.execute(sql).fetchall())
    sql = f"""SELECT topo_version, count(*), sum(CASE WHEN object_value = 'True' THEN 1 ELSE 0 END)
FROM read_parquet('{C}') WHERE predicate = 'cim:Breaker.closed' AND topo_version BETWEEN {p['a']} AND {p['b']}
GROUP BY topo_version ORDER BY topo_version"""
    return sorted((int(r[0]), int(r[1]), int(r[2])) for r in con.execute(sql).fetchall())


def main():
    from neo4j import GraphDatabase
    drv = GraphDatabase.driver(URI, auth=AUTH)
    drv.verify_connectivity()
    with drv.session() as s:
        for idx in INDEXES:
            s.run(idx).consume()
        print("索引就绪:", ", ".join(i.split("ON")[1].strip(" ()") for i in INDEXES), flush=True)

        rows_out, summary = [], []
        print(f"{'qid':<4}{'Neo4j server P50/P95/P99':>28}{'client P99':>12}{'行集':>8}", flush=True)
        for sc in SCENES:
            times, walls, first = [], [], None
            for i in range(RUNS):
                t0 = time.perf_counter()
                res = s.run(sc["cy"], **sc["params"])
                rows = res.data()
                summ = res.consume()
                walls.append(round((time.perf_counter() - t0) * 1000, 1))
                times.append((summ.result_available_after or 0) + (summ.result_consumed_after or 0))
                if i == 0:
                    first = norm_n4(rows, sc["kind"])
            hot = sorted(times[1:])
            hotw = sorted(walls[1:])
            summary.append(dict(qid=sc["qid"], label=sc["label"], kind=sc["kind"],
                                neo4j_server_p50=hot[4], neo4j_server_p95=hot[8], neo4j_server_p99=hot[9],
                                neo4j_client_p50=hotw[4], neo4j_client_p99=hotw[9],
                                rows_returned=len(rows)))
            for i, (sv, cl) in enumerate(zip(times, walls), 1):
                rows_out.append(dict(qid=sc["qid"], engine="neo4j_graph", variant="baseline", run=i,
                                     server_ms=sv, client_ms=cl, rows_returned=len(rows)))
            ref = duck_reference(sc)
            ok = "OK" if ref == first else "MISMATCH"
            print(f"{sc['qid']:<4}{hot[4]:>13}/{hot[8]:>6}/{hot[9]:<8}{hotw[9]:>10.1f}{ok:>10}", flush=True)

    # 五方对照矩阵 (复用步骤 4 汇总)
    print("\n== 步骤 4 五方基线矩阵 (热跑 ms, P50/P99) ==", flush=True)
    print(f"{'qid':<4}{'Trino全量':>15}{'Trino预物化':>15}{'Duck全量':>13}{'Duck预物化':>13}{'Neo4j(server)':>15}", flush=True)
    with open(STEP4, encoding="utf-8-sig") as f:
        rd = csv.reader(f)
        header = next(rd)
        for row in rd:
            if not row:
                break
            d = dict(zip(header, row))
            q = d["qid"]
            n4 = next(x for x in summary if x["qid"] == q)
            print(f"{q:<4}{float(d['trino_base_p50']):>7.0f}/{float(d['trino_base_p99']):<7.0f}"
                  f"{float(d['trino_pre_p50']):>7.0f}/{float(d['trino_pre_p99']):<7.0f}"
                  f"{float(d['duck_base_p50']):>6.0f}/{float(d['duck_base_p99']):<6.0f}"
                  f"{float(d['duck_pre_p50']):>6.0f}/{float(d['duck_pre_p99']):<6.0f}"
                  f"{n4['neo4j_server_p50']:>7.0f}/{n4['neo4j_server_p99']:<7.0f}", flush=True)

    with open(OUT, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(list(summary[0].keys()))
        w.writerows([list(s.values()) for s in summary])
        w.writerow([])
        w.writerow(list(rows_out[0].keys()))
        w.writerows([list(r.values()) for r in rows_out])
    drv.close()
    print(f"\nNEO4J BASELINE BENCH DONE → {OUT}", flush=True)


if __name__ == "__main__":
    main()
