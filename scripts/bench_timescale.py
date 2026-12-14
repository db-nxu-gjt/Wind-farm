# -*- coding: utf-8 -*-
"""步骤 4 时序层基线: TimescaleDB (Docker sr1-timescale, 宿主 5434) 上的 TSG 声明回放负载。

§4.2 口径: "高频测点存储与时点查询对照" — 测点级状态/风速声明(10min SCADA 声明化)落
hypertable(按 valid_from 3 个月 chunk), 与六方矩阵同一 8 场景同语义对照。

负载:
  claims 1,582,843 行 hypertable(2016-2022 SCADA + 2019-01-06 grid2op topo + CARE 事件 + ERA5)
  allen_relations 8,930 行普通表(packet 场景 LEFT JOIN)
变体: raw(裸 hypertable+索引) / compressed(启用 timescaledb 压缩后重测, 反映压缩读代价)
口径: client wall ms(与 NebulaGraph 同; psycopg2 无服务端 elapsed)。RUNS=11(1冷+10热),
      热跑 P50/P95/P99 = 第5/9/10(保守)。
行集校验: 与 DuckDB 参照实现(claims/allen parquet, UTC 归一)逐行对比。
产物: data/lakehouse/_bench_baselines_timescale.csv (metrics + summary + detail 三段)
"""
import csv
import os
import time
from datetime import timezone

from config import (TIMESCALE_DB, TIMESCALE_HOST, TIMESCALE_PASSWORD,
                    TIMESCALE_PORT, TIMESCALE_USER)

BASE = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1"
LAKE = os.path.join(BASE, "data", "lakehouse")
OUT = os.path.join(LAKE, "_bench_baselines_timescale.csv")
STEP4 = os.path.join(LAKE, "_bench_step4_baselines.csv")
DSN = dict(host=TIMESCALE_HOST, port=TIMESCALE_PORT, user=TIMESCALE_USER,
           password=TIMESCALE_PASSWORD, dbname=TIMESCALE_DB, options="-c timezone=UTC")
RUNS = 11
FAIL, STATE = "cim:Equipment.failureEvent", "cim:Equipment.operatingState"

SQL_PACKET = """SELECT c.claim_id, c.subject_id, c.object_value, c.valid_from, c.valid_to, r.relation
FROM claims c
LEFT JOIN allen_relations r ON r.left_claim_id = c.claim_id AND r.relation IN ('meets','overlaps','before')
WHERE c.subject_id = %s AND c.predicate = %s AND c.valid_from >= %s AND c.valid_from < %s
ORDER BY c.valid_from LIMIT 20"""

SQL_SCAN = """SELECT claim_id, subject_id, object_value, valid_from, valid_to FROM claims
WHERE subject_id = %s AND predicate = %s AND valid_from >= %s AND valid_from < %s
ORDER BY valid_from LIMIT 20"""

SQL_TOPO = """SELECT topo_version, count(*), sum(CASE WHEN object_value = 'True' THEN 1 ELSE 0 END)
FROM claims WHERE predicate = 'cim:Breaker.closed' AND topo_version BETWEEN %s AND %s
GROUP BY topo_version ORDER BY topo_version"""

W = ("2000-01-01 00:00:00+00", "2030-01-01 00:00:00+00")
SCENES = [
    dict(qid="P1", label="证据包 CARE_A 2015Q3 故障+Allen 邻接", sql=SQL_PACKET, kind="packet",
         params=("SIM.CARE_A", FAIL, "2015-07-01 00:00:00+00", "2015-10-01 00:00:00+00")),
    dict(qid="P2", label="证据包 CARE_B 全历史故障+邻接", sql=SQL_PACKET, kind="packet", params=("SIM.CARE_B", FAIL) + W),
    dict(qid="P3", label="证据包 CARE_C 全历史故障+邻接", sql=SQL_PACKET, kind="packet", params=("SIM.CARE_C", FAIL) + W),
    dict(qid="P4", label="状态区间 KEL.T01 2016 全年", sql=SQL_SCAN, kind="scan",
         params=("UK.KEL.T01", STATE, "2016-01-01 00:00:00+00", "2017-01-01 00:00:00+00")),
    dict(qid="P5", label="状态区间 PEN.T05 2021 全年", sql=SQL_SCAN, kind="scan",
         params=("UK.PEN.T05", STATE, "2021-01-01 00:00:00+00", "2022-01-01 00:00:00+00")),
    dict(qid="P6", label="状态区间 KEL.T03 2019-2020", sql=SQL_SCAN, kind="scan",
         params=("UK.KEL.T03", STATE, "2019-01-01 00:00:00+00", "2021-01-01 00:00:00+00")),
    dict(qid="P7", label="拓扑绑定 version 0-2 聚合", sql=SQL_TOPO, kind="topo", params=(0, 2)),
    dict(qid="P8", label="拓扑绑定 version 500-504 聚合", sql=SQL_TOPO, kind="topo", params=(500, 504)),
]


def iso(dt):
    if dt is None:
        return ""
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt.strftime("%Y-%m-%dT%H:%M:%S")


def norm_pg(rows, kind):
    if kind == "topo":
        return sorted((int(r[0]), int(r[1]), int(r[2])) for r in rows)
    if kind == "scan":
        return sorted((str(r[0]), iso(r[3])) for r in rows)
    return sorted((str(r[0]), iso(r[3]), r[5] or "") for r in rows)


def duck_reference(sc):
    """DuckDB 参照实现 (与 bench_baselines/bench_neo4j 同数据源与同语义)。
    parquet adjustedToUTC 下 DuckDB 会话时区(+8)会转本地墙钟 → SET TimeZone='UTC' + astimezone 归一。"""
    import duckdb

    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    C = os.path.join(LAKE, "tsg", "claims.parquet").replace("\\", "/")
    A = os.path.join(LAKE, "tsg", "allen_relations.parquet").replace("\\", "/")
    p = {k: (v.replace("T", " ") if k in ("t0", "t1") else v) for k, v in sc["params0"].items()}
    if sc["kind"] == "packet":
        sql = f"""SELECT c.claim_id, c.valid_from, r.relation FROM read_parquet('{C}') c
LEFT JOIN read_parquet('{A}') r ON r.left_claim_id = c.claim_id AND r.relation IN ('meets','overlaps','before')
WHERE c.subject_id = '{p['sub']}' AND c.predicate = '{p['pred']}'
  AND c.valid_from >= TIMESTAMP '{p['t0']}' AND c.valid_from < TIMESTAMP '{p['t1']}'
ORDER BY c.valid_from LIMIT 20"""
        return sorted((str(int(r[0])), iso(r[1]), r[2] or "") for r in con.execute(sql).fetchall())
    if sc["kind"] == "scan":
        sql = f"""SELECT claim_id, valid_from FROM read_parquet('{C}')
WHERE subject_id = '{p['sub']}' AND predicate = '{p['pred']}'
  AND valid_from >= TIMESTAMP '{p['t0']}' AND valid_from < TIMESTAMP '{p['t1']}'
ORDER BY valid_from LIMIT 20"""
        return sorted((str(int(r[0])), iso(r[1])) for r in con.execute(sql).fetchall())
    sql = f"""SELECT topo_version, count(*), sum(CASE WHEN object_value = 'True' THEN 1 ELSE 0 END)
FROM read_parquet('{C}') WHERE predicate = 'cim:Breaker.closed' AND topo_version BETWEEN {p['a']} AND {p['b']}
GROUP BY topo_version ORDER BY topo_version"""
    return sorted((int(r[0]), int(r[1]), int(r[2])) for r in con.execute(sql).fetchall())


# DuckDB 参照需要 dict 参数(与既有脚本同构), 在 SCENES 上补 params0
P0 = [
    dict(sub="SIM.CARE_A", pred=FAIL, t0="2015-07-01T00:00:00", t1="2015-10-01T00:00:00"),
    dict(sub="SIM.CARE_B", pred=FAIL, t0="2000-01-01T00:00:00", t1="2030-01-01T00:00:00"),
    dict(sub="SIM.CARE_C", pred=FAIL, t0="2000-01-01T00:00:00", t1="2030-01-01T00:00:00"),
    dict(sub="UK.KEL.T01", pred=STATE, t0="2016-01-01T00:00:00", t1="2017-01-01T00:00:00"),
    dict(sub="UK.PEN.T05", pred=STATE, t0="2021-01-01T00:00:00", t1="2022-01-01T00:00:00"),
    dict(sub="UK.KEL.T03", pred=STATE, t0="2019-01-01T00:00:00", t1="2021-01-01T00:00:00"),
    dict(a=0, b=2),
    dict(a=500, b=504),
]
for sc, p0 in zip(SCENES, P0):
    sc["params0"] = p0


def copy_parquet(cur, table, path, dt_cols_utc=()):
    r"""parquet → CSV(临时) → COPY, datetime 列统一 UTC aware ISO, NULL='\N'。"""
    import pandas as pd
    import pyarrow.parquet as pq

    tmp = path + ".copy.csv"
    n = 0
    with open(tmp, "w", encoding="utf-8", newline="") as f:
        for batch in pq.ParquetFile(path).iter_batches(batch_size=100000):
            df = batch.to_pandas()
            for c in dt_cols_utc:
                df[c] = pd.to_datetime(df[c], utc=True)
            df.to_csv(f, header=False, index=False, na_rep="\\N")
            n += len(df)
    with open(tmp, encoding="utf-8") as f:
        cur.copy_expert(f"COPY {table} FROM STDIN WITH (FORMAT csv, NULL '\\N')", f)
    os.remove(tmp)
    return n


def load(con):
    cur = con.cursor()
    cur.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
    cur.execute("DROP TABLE IF EXISTS allen_relations")
    cur.execute("DROP TABLE IF EXISTS claims")
    cur.execute("""CREATE TABLE claims (claim_id bigint, subject_id text, predicate text,
        object_kind text, object_value text, unit text, topo_version double precision,
        valid_from timestamptz, valid_to timestamptz, duration_min double precision,
        confidence double precision, q_completeness double precision, q_consistency double precision,
        q_timeliness double precision, q_accuracy double precision, evidence_ref text,
        source_dataset text, ingested_at timestamptz)""")
    cur.execute("SELECT create_hypertable('claims','valid_from', chunk_time_interval => INTERVAL '3 months')")
    cur.execute("CREATE TABLE allen_relations (left_claim_id bigint, right_claim_id bigint, relation text, pair_desc text)")
    con.commit()

    t0 = time.perf_counter()
    n1 = copy_parquet(cur, "claims", os.path.join(LAKE, "tsg", "claims.parquet"),
                      dt_cols_utc=("valid_from", "valid_to", "ingested_at"))
    n2 = copy_parquet(cur, "allen_relations", os.path.join(LAKE, "tsg", "allen_relations.parquet"))
    con.commit()
    load_s = time.perf_counter() - t0

    ti = time.perf_counter()
    cur.execute("CREATE INDEX idx_claims_sub_pred_vf ON claims (subject_id, predicate, valid_from)")
    cur.execute("CREATE INDEX idx_claims_pred_topo ON claims (predicate, topo_version)")
    con.commit()
    idx_s = time.perf_counter() - ti

    cur.execute("SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name='claims'")
    chunks = cur.fetchone()[0]
    cur.execute("SELECT table_bytes, index_bytes, toast_bytes, total_bytes FROM hypertable_detailed_size('claims')")
    r = cur.fetchone()
    parquet_b = os.path.getsize(os.path.join(LAKE, "tsg", "claims.parquet"))
    metrics = dict(load_rows=n1, load_seconds=round(load_s, 2),
                   load_rows_per_s=int(n1 / load_s), index_seconds=round(idx_s, 2),
                   chunks=chunks, heap_bytes=r[0], index_bytes=r[1], toast_bytes=r[2],
                   total_bytes=r[3], parquet_bytes=parquet_b)
    print(f"load: {n1} claims + {n2} allen in {load_s:.1f}s ({n1/load_s:,.0f} rows/s), "
          f"index {idx_s:.1f}s, chunks={chunks}, size={r[3]/1e6:.0f}MB vs parquet {parquet_b/1e6:.0f}MB", flush=True)
    return metrics


def bench(con, variant):
    cur = con.cursor()
    rows_out, summary = [], []
    print(f"\n-- variant={variant} --", flush=True)
    print(f"{'qid':<4}{'client P50/P95/P99':>24}{'行集':>8}", flush=True)
    for sc in SCENES:
        times, first = [], None
        for i in range(RUNS):
            t0 = time.perf_counter()
            cur.execute(sc["sql"], sc["params"])
            rows = cur.fetchall()
            times.append(round((time.perf_counter() - t0) * 1000, 1))
            if i == 0:
                first = norm_pg(rows, sc["kind"])
        hot = sorted(times[1:])
        summary.append(dict(qid=sc["qid"], label=sc["label"], kind=sc["kind"], variant=variant,
                            client_p50=hot[4], client_p95=hot[8], client_p99=hot[9],
                            rows_returned=len(rows)))
        for i, t in enumerate(times, 1):
            rows_out.append(dict(qid=sc["qid"], engine="timescale_hts", variant=variant,
                                 run=i, client_ms=t, rows_returned=len(rows)))
        ref = duck_reference(sc)
        ok = "OK" if ref == first else "MISMATCH"
        print(f"{sc['qid']:<4}{hot[4]:>9.1f}/{hot[8]:>6.1f}/{hot[9]:<7.1f}{ok:>10}", flush=True)
    return summary, rows_out


def compress(con):
    cur = con.cursor()
    cur.execute("ALTER TABLE claims SET (timescaledb.compress, "
                "timescaledb.compress_segmentby='subject_id,predicate', "
                "timescaledb.compress_orderby='valid_from')")
    t0 = time.perf_counter()
    cur.execute("SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('claims') c")
    n = cur.fetchone()[0]
    con.commit()
    comp_s = time.perf_counter() - t0
    cur.execute("SELECT table_bytes, index_bytes, toast_bytes, total_bytes FROM hypertable_detailed_size('claims')")
    r = cur.fetchone()
    print(f"\ncompress: {n} chunks in {comp_s:.1f}s, size {r[3]/1e6:.0f}MB (heap {r[0]/1e6:.0f}MB)",
          flush=True)
    return dict(compress_seconds=round(comp_s, 2), compressed_chunks=n,
                comp_heap_bytes=r[0], comp_index_bytes=r[1], comp_toast_bytes=r[2], comp_total_bytes=r[3])


def main():
    import psycopg2

    con = psycopg2.connect(**DSN)
    metrics = load(con)

    sum_raw, det_raw = bench(con, "raw")
    cmet = compress(con)
    sum_c, det_c = bench(con, "compressed")
    con.close()

    with open(OUT, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["# metrics"])
        for k, v in {**metrics, **cmet}.items():
            w.writerow([k, v])
        w.writerow([])
        w.writerow(["# summary"])
        w.writerow(list(sum_raw[0].keys()))
        w.writerows([list(s.values()) for s in sum_raw])
        w.writerows([list(s.values()) for s in sum_c])
        w.writerow([])
        w.writerow(["# detail"])
        w.writerow(list(det_raw[0].keys()))
        w.writerows([list(r.values()) for r in det_raw + det_c])

    # 六方矩阵复用步骤 4 汇总
    print("\n== 步骤 4 基线矩阵 (热跑 ms, P50/P99) ==", flush=True)
    print(f"{'qid':<4}{'Trino全量':>15}{'Trino预物化':>15}{'Duck全量':>13}{'Duck预物化':>13}{'Timescale raw':>15}{'Timescale压缩':>15}", flush=True)
    with open(STEP4, encoding="utf-8-sig") as f:
        rd = csv.reader(f)
        header = next(rd)
        for row in rd:
            if not row:
                break
            d = dict(zip(header, row))
            q = d["qid"]
            sr = next(x for x in sum_raw if x["qid"] == q)
            sc = next(x for x in sum_c if x["qid"] == q)
            print(f"{q:<4}{float(d['trino_base_p50']):>7.0f}/{float(d['trino_base_p99']):<7.0f}"
                  f"{float(d['trino_pre_p50']):>7.0f}/{float(d['trino_pre_p99']):<7.0f}"
                  f"{float(d['duck_base_p50']):>6.0f}/{float(d['duck_base_p99']):<6.0f}"
                  f"{float(d['duck_pre_p50']):>6.0f}/{float(d['duck_pre_p99']):<6.0f}"
                  f"{sr['client_p50']:>7.0f}/{sr['client_p99']:<7.0f}"
                  f"{sc['client_p50']:>7.0f}/{sc['client_p99']:<7.0f}", flush=True)
    print(f"\nTIMESCALE BASELINE BENCH DONE → {OUT}", flush=True)


if __name__ == "__main__":
    main()
