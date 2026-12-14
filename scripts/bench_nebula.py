# -*- coding: utf-8 -*-
"""步骤 4 图基线补充: NebulaGraph v3.8 分布式 (1 metad + 3 storaged 分片) 吞吐与时延对照。

与 bench_neo4j/bench_replay 同 8 场景语义的 nGQL 改写:
  证据包 P1-P3: 两段式组合 (nGQL 的 OPTIONAL MATCH 不支持 WHERE, 无法单语句表达
      Cypher "条件 LEFT JOIN"; 此为 nGQL 应用的自然实现形态, 合并计入时延):
      ① GO FROM <entity> OVER HAS_CLAIM + $$.Claim 谓词/时窗过滤 → 基础声明 (无 LIMIT)
      ② GO FROM <claim vids> OVER ALLEN WHERE ALLEN.relation IN [...] → Allen 邻接
      ③ 客户端按 claim_id==src LEFT JOIN 合并 (无匹配补 relation=NULL) + ORDER/LIMIT 20
  状态区间 P4-P6: GO FROM <vid> OVER HAS_CLAIM + $$.Claim 过滤 + pipe ORDER/LIMIT
  拓扑聚合 P7-P8: LOOKUP ON Claim WHERE predicate+topo_version 复合索引 (走 claim_pt_idx,
      ~5ms; MATCH 优化器未选索引全扫 1.58M 顶点 ~5.5s, 差 1000x) + 管道聚合,
      3.x 聚合管道 YIELD 后不支持 ORDER BY → 客户端排序
坑: 时间列按 string 存储 (str(datetime) 空格分隔), 模板字面量须 T→空格 同形化,
    否则同日时刻 ' ' < 'T' 字典序错判; 行集归一化再空格→T 对齐参照。
口径: client wall ms (nebula3-python 无服务端 elapsed 口径, 含网络与合并)。
吞吐: 混合负载 (8 场景轮转) × 并发 1/4/8 线程独立 session, 固定窗口测 QPS + 时延分位。
行集校验: 复用 bench_neo4j.duck_reference 归一化对比。
产物: data/lakehouse/_bench_baselines_nebula.csv (时延摘要 + 吞吐矩阵 + 明细)
"""
import csv
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from bench_neo4j import SCENES, duck_reference  # 复用场景参数与参照实现

BASE = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1"
LAKE = os.path.join(BASE, "data", "lakehouse")
OUT = os.path.join(LAKE, "_bench_baselines_nebula.csv")
NEO4J_CSV = os.path.join(LAKE, "_bench_baselines_neo4j.csv")
STEP4 = os.path.join(LAKE, "_bench_step4_baselines.csv")
HOST, PORT, USER, PWD = "127.0.0.1", 9669, "root", "nebula"
RUNS = 11  # 1 冷 + 10 热
QPS_WINDOW_S = 12  # 吞吐窗口
QPS_THREADS = (1, 4, 8)

NG_PACKET_BASE = """
GO FROM "{sub}" OVER HAS_CLAIM
WHERE $$.Claim.predicate == '{pred}'
  AND $$.Claim.valid_from >= '{t0}' AND $$.Claim.valid_from < '{t1}'
YIELD $$.Claim.claim_id AS claim_id, $$.Claim.subject_id AS subject_id,
      $$.Claim.object_value AS object_value, $$.Claim.valid_from AS valid_from,
      $$.Claim.valid_to AS valid_to"""

NG_PACKET_EDGE = """
GO FROM {vids} OVER ALLEN WHERE ALLEN.relation IN ["meets","overlaps","before"]
YIELD src(edge) AS src, ALLEN.relation AS relation"""

NG_SCAN = """
GO FROM "{sub}" OVER HAS_CLAIM
WHERE $$.Claim.predicate == '{pred}'
  AND $$.Claim.valid_from >= '{t0}' AND $$.Claim.valid_from < '{t1}'
YIELD $$.Claim.claim_id AS claim_id, $$.Claim.subject_id AS subject_id,
      $$.Claim.object_value AS object_value, $$.Claim.valid_from AS valid_from,
      $$.Claim.valid_to AS valid_to
| ORDER BY $-.valid_from | LIMIT 20"""

NG_TOPO = """
LOOKUP ON Claim WHERE Claim.predicate == 'cim:Breaker.closed'
  AND Claim.topo_version >= {a} AND Claim.topo_version <= {b}
YIELD Claim.topo_version AS tv, Claim.object_value AS ov
| YIELD $-.tv AS topo_version, count(*) AS n_claims,
        sum(CASE WHEN $-.ov == "True" THEN 1 ELSE 0 END) AS n_closed"""


def tfmt(p):
    """模板时间字面量 T→空格 (与存储 str(datetime) 同形, 保证字典序比较正确)"""
    return {k: (v.replace("T", " ") if k in ("t0", "t1") else v) for k, v in p.items()}


def run_packet(sess, sc):
    """证据包两段式: 基础声明 GO + Allen 邻接 GO + 客户端 LEFT JOIN 合并"""
    base = rows_of(sess.execute(NG_PACKET_BASE.format(**tfmt(sc["params"]))))
    vids = ",".join('"%s"' % r["claim_id"] for r in base)
    by_src = {}
    if vids:
        for e in rows_of(sess.execute(NG_PACKET_EDGE.format(vids=vids))):
            by_src.setdefault(str(e["src"]), []).append(str(e["relation"]))
    out = []
    for r in base:
        rels = by_src.get(str(r["claim_id"]))
        if rels:
            out.extend(dict(r, relation=rel) for rel in rels)
        else:
            out.append(dict(r, relation=None))
    out.sort(key=lambda x: x["valid_from"])
    return out[:20]


def ng_sql(sc):
    p = tfmt(sc["params"])
    if sc["kind"] == "scan":
        return NG_SCAN.format(**p)
    return NG_TOPO.format(**p)


def make_runner(sess, sc):
    """场景 → 无参可执行对象 (packet 两段式 / topo LOOKUP 管道+客户端排序, 其余单语句)"""
    if sc["kind"] == "packet":
        return lambda: run_packet(sess, sc)
    sql = ng_sql(sc)
    if sc["kind"] == "topo":
        # 3.x 聚合管道 YIELD 后不支持 ORDER BY, 排序在客户端 (行数 3-5, 代价可忽略)
        return lambda: sorted(rows_of(sess.execute(sql)), key=lambda r: r["topo_version"])
    return lambda: rows_of(sess.execute(sql))


def norm_n4(rows, kind):
    """与 bench_neo4j 同一归一化; valid_from 空格→T 对齐参照 ISO 形"""
    if kind == "topo":
        return sorted((int(r["topo_version"]), int(r["n_claims"]), int(r["n_closed"])) for r in rows)
    key = ("claim_id", "valid_from") if kind == "scan" else ("claim_id", "valid_from", "relation")

    def cell(r, k):
        v = r.get(k)
        if k == "relation":
            return v or ""
        if k == "valid_from":
            return str(v).replace(" ", "T")
        return str(v)

    return sorted(tuple(cell(r, k) for k in key) for r in rows)


def new_pool():
    from nebula3.gclient.net import ConnectionPool
    from nebula3.Config import Config
    cfg = Config()
    cfg.max_connection_pool_size = 24
    pool = ConnectionPool()
    assert pool.init([(HOST, PORT)], cfg), "Nebula 连接失败 (集群未启动?)"
    return pool


def rows_of(result):
    if not result.is_succeeded():
        raise RuntimeError(f"nGQL 失败: {result.error_msg()}")
    keys = result.keys()
    out = []
    for row in result:
        d = {}
        for k, v in zip(keys, row):
            d[k] = None if v.is_null() else (v.as_int() if v.is_int() else
                                             v.as_double() if v.is_double() else v.as_string())
        out.append(d)
    return out


def latency_bench(pool):
    sess = pool.get_session(USER, PWD)
    sess.execute("USE tsg")
    lat_rows, summary = [], []
    print(f"{'qid':<4}{'Nebula client P50/P95/P99':>28}{'行集':>10}", flush=True)
    for sc in SCENES:
        run = make_runner(sess, sc)
        times, first = [], None
        for i in range(RUNS):
            t0 = time.perf_counter()
            rows = run()
            times.append(round((time.perf_counter() - t0) * 1000, 1))
            if i == 0:
                first = norm_n4(rows, sc["kind"])
        hot = sorted(times[1:])
        summary.append(dict(qid=sc["qid"], label=sc["label"], kind=sc["kind"],
                            nebula_client_p50=hot[4], nebula_client_p95=hot[8], nebula_client_p99=hot[9],
                            rows_returned=len(rows)))
        for i, el in enumerate(times, 1):
            lat_rows.append(dict(qid=sc["qid"], engine="nebula_distributed", variant="baseline",
                                 run=i, client_ms=el, rows_returned=len(rows)))
        ref = duck_reference(sc)
        ok = "OK" if ref == first else "MISMATCH"
        print(f"{sc['qid']:<4}{hot[4]:>13}/{hot[8]:>6}/{hot[9]:<8}{ok:>10}", flush=True)
    sess.release()
    return summary, lat_rows


def throughput_bench(pool):
    """混合负载吞吐: 8 场景轮转 × 并发 N 线程 (独立 session), 固定窗口"""
    out = []
    print(f"\n== 吞吐 (混合 8 场景轮转, 窗口 {QPS_WINDOW_S}s) ==", flush=True)
    print(f"{'threads':>7}{'queries':>10}{'wall_s':>8}{'QPS':>8}{'P50':>8}{'P95':>8}{'P99':>8}", flush=True)
    for n_threads in QPS_THREADS:
        stop = time.perf_counter() + QPS_WINDOW_S
        lats, count = [], [0]
        lock = threading.Lock()

        def work(worker_id):
            s = pool.get_session(USER, PWD)
            s.execute("USE tsg")
            runners = [(sc["qid"], make_runner(s, sc)) for sc in SCENES]
            i = worker_id
            while time.perf_counter() < stop:
                qid, run = runners[i % len(runners)]
                i += 1
                t0 = time.perf_counter()
                try:
                    run()
                except RuntimeError as e:
                    print(f"  吞吐查询失败 [{qid}]: {e}", flush=True)
                    raise
                with lock:
                    lats.append((time.perf_counter() - t0) * 1000)
                    count[0] += 1
            s.release()

        with ThreadPoolExecutor(n_threads) as ex:
            list(ex.map(work, range(n_threads)))
        wall = QPS_WINDOW_S
        ls = sorted(lats)
        row = dict(threads=n_threads, queries=count[0], wall_s=round(wall, 1),
                   qps=round(count[0] / wall, 1), p50=round(ls[len(ls) // 2], 1),
                   p95=round(ls[int(len(ls) * 0.95)], 1), p99=round(ls[-1], 1))
        out.append(row)
        print(f"{n_threads:>7}{count[0]:>10}{row['wall_s']:>8}{row['qps']:>8}"
              f"{row['p50']:>8}{row['p95']:>8}{row['p99']:>8}", flush=True)
    return out


def print_matrix(summary):
    """六方对照矩阵: 步骤4 四方 + Neo4j + Nebula"""
    n4 = {}
    with open(NEO4J_CSV, encoding="utf-8-sig") as f:
        rd = csv.reader(f)
        header = next(rd)
        for row in rd:
            if not row:
                break
            d = dict(zip(header, row))
            n4[d["qid"]] = d
    print("\n== 步骤 4 六方基线矩阵 (热跑 ms, P50/P99) ==", flush=True)
    print(f"{'qid':<4}{'Trino全量':>15}{'Trino预物化':>15}{'Duck全量':>13}{'Duck预物化':>13}"
          f"{'Neo4j':>11}{'Nebula':>11}", flush=True)
    with open(STEP4, encoding="utf-8-sig") as f:
        rd = csv.reader(f)
        header = next(rd)
        for row in rd:
            if not row:
                break
            d = dict(zip(header, row))
            q = d["qid"]
            nb = next(x for x in summary if x["qid"] == q)
            print(f"{q:<4}{float(d['trino_base_p50']):>7.0f}/{float(d['trino_base_p99']):<7.0f}"
                  f"{float(d['trino_pre_p50']):>7.0f}/{float(d['trino_pre_p99']):<7.0f}"
                  f"{float(d['duck_base_p50']):>6.0f}/{float(d['duck_base_p99']):<6.0f}"
                  f"{float(d['duck_pre_p50']):>6.0f}/{float(d['duck_pre_p99']):<6.0f}"
                  f"{float(n4[q]['neo4j_server_p50']):>5.0f}/{float(n4[q]['neo4j_server_p99']):<5.0f}"
                  f"{nb['nebula_client_p50']:>5.0f}/{nb['nebula_client_p99']:<5.0f}", flush=True)


def main():
    pool = new_pool()
    try:
        s = pool.get_session(USER, PWD)
        assert s.execute("USE tsg").is_succeeded(), "space tsg 不存在 (先跑 import_nebula_tsg.py)"
        s.release()
        summary, lat_rows = latency_bench(pool)
        thr_rows = throughput_bench(pool)
        print_matrix(summary)
        with open(OUT, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(list(summary[0].keys()))
            w.writerows([list(x.values()) for x in summary])
            w.writerow([])
            w.writerow(list(thr_rows[0].keys()))
            w.writerows([list(x.values()) for x in thr_rows])
            w.writerow([])
            w.writerow(list(lat_rows[0].keys()))
            w.writerows([list(x.values()) for x in lat_rows])
        print(f"\nNEBULA BASELINE BENCH DONE → {OUT}", flush=True)
    finally:
        pool.close()


if __name__ == "__main__":
    main()
