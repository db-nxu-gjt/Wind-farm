# -*- coding: utf-8 -*-
# Trino 跨数据集 JOIN 基准
#   J1 等值 JOIN  : kelmarsh_1 x penmanshiel_01 (2022) 按时间戳（跨数据集同构宽表）
#   J2 聚合JOIN   : 两场各6台 UNION ALL -> 小时聚合 -> shuffle JOIN（跨数据集）
#   J3 范围JOIN   : kelmarsh turbine_data x status 时间窗（同数据集对照）
#   J4 语义JOIN   : CARE 故障标签 x 23张 datasets 表 UNION（单列分号串 schema-on-read 拆分）
# 每条跑 REPEATS 次，记录 Trino stats，结果写 data/lakehouse/_bench_trino_join.csv
import csv
import json
import statistics
import time
import urllib.request

from config import TRINO_STATEMENT_URL

SERVER = TRINO_STATEMENT_URL
OUT = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1\data\lakehouse\_bench_trino_join.csv"
REPEATS = 3


def run(sql, timeout=900):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    req = urllib.request.Request(SERVER, data=sql.encode("utf-8"),
                                 headers={"X-Trino-User": "sr1-bench", "Content-Type": "text/plain"})
    cols, rows, stats = None, [], {}
    while True:
        d = json.load(opener.open(req, timeout=timeout))
        if d.get("error"):
            raise RuntimeError(d["error"].get("message", str(d["error"])))
        if d.get("columns") and cols is None:
            cols = [c["name"] for c in d["columns"]]
        rows.extend(d.get("data", []))
        if d.get("stats"):
            stats = d["stats"]  # 末页为最终统计
        uri = d.get("nextUri")
        if not uri:
            return cols, rows, stats
        req = urllib.request.Request(uri, headers={"X-Trino-User": "sr1-bench"})


def columns_of(schema, table):
    _, rows, _ = run(f"SELECT column_name FROM iceberg.information_schema.columns "
                     f"WHERE table_schema = '{schema}' AND table_name = '{table}'")
    return [r[0] for r in rows]


def col_of(schema, table, candidates):
    cols = set(columns_of(schema, table))
    for c in candidates:
        if c in cols:
            return c
    raise RuntimeError(f"{schema}.{table} 缺少候选列 {candidates}")


def care_check():
    """CARE datasets 完整性检查（修复验证：non_null_rows 应等于 total_rows）"""
    ds_col = columns_of("care", "wind_farm_a_datasets_0")[0]
    return (f"SELECT count(*) AS total_rows, count(\"{ds_col}\") AS non_null_rows "
            f"FROM iceberg.care.wind_farm_a_datasets_0")


def care_range_join():
    """J5: CARE 故障标签 × 全部 datasets SCADA 范围 JOIN
    三场 schema 不同 (A=86/B=257/C=957 列), 风速/功率列按场动态解析 (取最小编号列)"""
    import re
    _, care_rows, _ = run("SHOW TABLES FROM iceberg.care LIKE 'wind_farm_%_datasets_%'")
    care_tables = sorted(r[0] for r in care_rows)
    probes = {"a": "wind_farm_a_datasets_0", "b": "wind_farm_b_datasets_2", "c": "wind_farm_c_datasets_1"}
    farm_col = {}
    for farm, probe in probes.items():
        cols = columns_of("care", probe)
        ws = sorted((c for c in cols if re.fullmatch(r"wind_speed_\d+_avg", c)),
                    key=lambda c: int(re.search(r"\d+", c).group()))
        pw = sorted((c for c in cols if re.fullmatch(r"power_\d+_avg", c)),
                    key=lambda c: int(re.search(r"\d+", c).group()))
        if ws and pw:
            farm_col[farm] = (ws[0], pw[0])
    print(f"J5 列解析: {farm_col}", flush=True)
    ds_parts = []
    for t in care_tables:
        farm = t.split("_")[2]
        if farm not in farm_col:
            continue
        wsc, pwc = farm_col[farm]
        ds_parts.append(
            f"SELECT '{farm}' AS farm, \"time_stamp\" AS ts, \"{wsc}\" AS ws, "
            f"\"{pwc}\" AS pw FROM iceberg.care.{t}"
        )
    ev_parts = []
    for farm in "abc":
        cols = columns_of("care", f"wind_farm_{farm}_event_info")
        if not cols:
            print(f"警告: wind_farm_{farm}_event_info 不可读，J5 覆盖 {farm} 场缺失", flush=True)
            continue
        ev_parts.append(
            f"SELECT '{farm}' AS farm, \"event_id\" AS eid, \"event_label\" AS label, "
            f"cast(\"event_start\" AS timestamp) AS t0, cast(\"event_end\" AS timestamp) AS t1, "
            f"\"event_description\" AS descr FROM iceberg.care.wind_farm_{farm}_event_info"
        )
    print(f"J5: {len(care_tables)} 张 datasets 表 x {len(ev_parts)} 场 event_info", flush=True)
    ds_u = "\nUNION ALL\n".join(ds_parts)
    ev_u = "\nUNION ALL\n".join(ev_parts)
    return (f"WITH ds AS ({ds_u}),\n"
            f"ev AS ({ev_u})\n"
            "SELECT e.farm, e.eid, e.label, e.descr, count(d.ts) AS samples,\n"
            "       round(avg(d.pw), 1) AS avg_pw_kw, round(avg(d.ws), 3) AS avg_ws\n"
            "FROM ev e LEFT JOIN ds d ON d.farm = e.farm AND d.ts BETWEEN e.t0 AND e.t1\n"
            "GROUP BY 1, 2, 3, 4 ORDER BY 1, 2")


def farm_union_2022():
    """kelmarsh 1-6 + penmanshiel 实际存在 2022 表 UNION ALL（farm, ts, ws, pw）
    注：penmanshiel 风机 03 无 turbine_data 表，需动态枚举"""
    parts = []
    for i in range(1, 7):
        parts.append(
            f"SELECT 'kelmarsh' AS farm, \"date and time\" AS ts, \"wind speed (m/s)\" AS ws, "
            f"\"power (kw)\" AS pw FROM iceberg.kelmarsh.turbine_data_kelmarsh_{i}_2022_01_01_2023_01_01_{227 + i}"
        )
    _, rows, _ = run("SHOW TABLES FROM iceberg.penmanshiel LIKE 'turbine_data_penmanshiel_%_2022_01_01_2023_01_01_%'")
    pn_tables = sorted(r[0] for r in rows)
    print(f"penmanshiel 2022 年 turbine_data 表: {len(pn_tables)} 张", flush=True)
    for t in pn_tables:
        parts.append(
            f"SELECT 'penmanshiel' AS farm, \"date and time\" AS ts, \"wind speed (m/s)\" AS ws, "
            f"\"power (kw)\" AS pw FROM iceberg.penmanshiel.{t}"
        )
    return "\nUNION ALL\n".join(parts)


def build_queries():
    # 列名校验（kelmarsh/penmanshiel 两场 Greenbyte 同构导出）
    col_of("kelmarsh", "turbine_data_kelmarsh_1_2022_01_01_2023_01_01_228",
           ["date and time", "wind speed (m/s)", "power (kw)"])
    col_of("penmanshiel", "turbine_data_penmanshiel_01_2022_01_01_2023_01_01_1042",
           ["date and time", "wind speed (m/s)", "power (kw)"])

    j4b = care_check()
    j5 = care_range_join()

    src = farm_union_2022()
    qs = []

    qs.append(dict(
        qid="J1", label="跨数据集等值JOIN 小x小 (kelmarsh_1 x penmanshiel_01, 2022)",
        sql="""
SELECT count(*) AS matched_10min, round(avg(a.ws - b.ws), 4) AS mean_ws_diff
FROM (SELECT "date and time" AS ts, "wind speed (m/s)" AS ws
      FROM iceberg.kelmarsh.turbine_data_kelmarsh_1_2022_01_01_2023_01_01_228) a
JOIN (SELECT "date and time" AS ts, "wind speed (m/s)" AS ws
      FROM iceberg.penmanshiel.turbine_data_penmanshiel_01_2022_01_01_2023_01_01_1042) b
  ON a.ts = b.ts
"""))

    qs.append(dict(
        qid="J2", label="跨数据集 12表UNION 小时聚合 shuffle JOIN",
        sql=f"""
WITH src AS ({src}),
k AS (SELECT date_trunc('hour', ts) AS h, avg(ws) AS aws, sum(pw) AS spw
      FROM src WHERE farm = 'kelmarsh' AND ts IS NOT NULL GROUP BY 1),
p AS (SELECT date_trunc('hour', ts) AS h, avg(ws) AS aws, sum(pw) AS spw
      FROM src WHERE farm = 'penmanshiel' AND ts IS NOT NULL GROUP BY 1)
SELECT count(*) AS hours_matched, round(avg(k.aws - p.aws), 4) AS mean_ws_diff,
       round(avg(k.spw - p.spw), 1) AS mean_pw_diff
FROM k JOIN p ON k.h = p.h
"""))

    qs.append(dict(
        qid="J3", label="范围JOIN 对照 turbine_data x status 时间窗 (kelmarsh_1, 2022)",
        sql="""
SELECT count(*) AS scada_rows_in_status, count(DISTINCT s.code) AS distinct_codes
FROM iceberg.kelmarsh.turbine_data_kelmarsh_1_2022_01_01_2023_01_01_228 t
JOIN iceberg.kelmarsh.status_kelmarsh_1_2022_01_01_2023_01_01_228 s
  ON t."date and time" >= s."timestamp start"
 AND t."date and time" <= try_cast(s."timestamp end" AS timestamp)
"""))

    qs.append(dict(
        qid="J4b", label="CARE datasets 完整性检查（修复验证）",
        sql=j4b))

    qs.append(dict(
        qid="J5", label="CARE 故障标签 x 全部datasets 范围JOIN（修复后真列）",
        sql=j5))
    return qs


def st_get(st, keys):
    for k in keys:
        if st.get(k) is not None:
            return st[k]
    return None


def main():
    qs = build_queries()
    keys_dumped = False
    results = []
    for q in qs:
        for i in range(1, REPEATS + 1):
            t0 = time.time()
            cols, rows, st = run(q["sql"])
            client_s = round((time.time() - t0) * 1000)
            if not keys_dumped:
                print("stats keys:", sorted(st.keys()), flush=True)
                keys_dumped = True
            rec = dict(qid=q["qid"], label=q["label"], run=i,
                       elapsed_ms=st.get("elapsedTimeMillis"),  # 端到端（wallTimeMillis 是 split 累计墙钟）
                       wall_ms=st.get("wallTimeMillis"),
                       queued_ms=st.get("queuedTimeMillis"),
                       proc_rows=st.get("processedRows"),
                       proc_bytes=st.get("processedBytes"),
                       physical_bytes=st.get("physicalInputBytes"),
                       peak_mb=round((st_get(st, ["peakMemoryBytes", "peakTaskTotalMemory"]) or 0) / 1048576, 1),
                       client_ms=client_s,
                       result=(" | ".join(f"{c}={v}" for c, v in zip(cols, rows[0])) if rows else "(空)"))
            results.append(rec)
            print(f"[{rec['qid']} #{i}] elapsed={rec['elapsed_ms']}ms client={client_s}ms "
                  f"rows={rec['proc_rows']} scan={(rec['physical_bytes'] or 0) / 1048576:.1f}MB :: {rec['result']}",
                  flush=True)

    with open(OUT, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(results[0].keys()))
        w.writeheader()
        w.writerows(results)

    print("\n==== 汇总（每条 REPEATS 次） ====")
    for q in qs:
        es = [r["elapsed_ms"] for r in results if r["qid"] == q["qid"]]
        pb = next(r["physical_bytes"] for r in results if r["qid"] == q["qid"])
        res = next(r["result"] for r in results if r["qid"] == q["qid"])
        print(f"{q['qid']}: elapsed median={statistics.median(es):.0f}ms min={min(es)}ms "
              f"scan={(pb or 0) / 1048576:.1f}MB :: {res}")
    print(f"\n结果已写入 {OUT}")


if __name__ == "__main__":
    main()
