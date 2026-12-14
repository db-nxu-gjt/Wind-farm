# -*- coding: utf-8 -*-
"""SR1 时态声明图（Temporal Claim Graph, TSG）构建脚本。

模型（doc/SR1 方案 创新点1）: 每条声明 = 五元组
  <主体, 谓词, 客体, 生效条件(拓扑版本 T + 时段 τ), 置信度+质量四维+证据链>

产出 (data/lakehouse/tsg/):
  entities.parquet        五级编码主体注册 (场站-机组-系统-部件-测点)
  ontology.parquet        CIM/IEC 61970 谓词词汇子集
  claims.parquet          声明主表 (grid2op 拓扑 + kelmarsh/penmanshiel 状态 + CARE 故障事件)
  allen_relations.parquet CARE 事件对 13 种 Allen 区间关系 (创新点4: 区间对齐原语)

用法: python build_tsg.py            # 构建 + Trino 验证查询计时
"""
import glob
import os
import time

import pandas as pd
import pyarrow.parquet as pq

from config import ICEBERG_S3_PROPS, NESSIE_ICEBERG_URI, TRINO_STATEMENT_URL

BASE = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1"
LAKE = os.path.join(BASE, "data", "lakehouse")
TSG = os.path.join(LAKE, "tsg")
NOW = pd.Timestamp.utcnow().tz_localize(None)

COLUMNS = ["claim_id", "subject_id", "predicate", "object_kind", "object_value", "unit",
           "topo_version", "valid_from", "valid_to", "duration_min",
           "confidence", "q_completeness", "q_consistency", "q_timeliness", "q_accuracy",
           "evidence_ref", "source_dataset", "ingested_at"]


# ---------- entities / ontology ----------
def build_entities():
    rows = []
    # kelmarsh / penmanshiel 机组 (从 status 表名提取, 源即真相)
    for ds, site in (("kelmarsh", "UK.KEL"), ("penmanshiel", "UK.PEN")):
        for f in glob.glob(os.path.join(LAKE, ds, "Status_*.parquet")):
            stem = os.path.basename(f)[len("Status_"):]
            parts = stem.split("_")
            if not parts[1].isdigit():  # 跳过 Status_Grid_* 等场站级表
                continue
            num = int(parts[1])
            eid = f"{site}.T{num:02d}"
            if not any(r["entity_id"] == eid for r in rows):
                rows.append(dict(entity_id=eid, l1_site=site, l2_unit=eid.split(".")[2],
                                 l3_system="TURBINE", l4_component="", l5_point="",
                                 entity_class="cim:WindGeneratingUnit", source=ds,
                                 name=f"{ds} turbine {int(num)}"))
    # CARE 场站
    for farm, code in (("A", "CARE_A"), ("B", "CARE_B"), ("C", "CARE_C")):
        rows.append(dict(entity_id=f"SIM.{code}", l1_site=f"SIM.{code}", l2_unit="",
                         l3_system="", l4_component="", l5_point="",
                         entity_class="cim:EnergySource", source="care", name=f"Wind Farm {farm}"))
    # grid2op 元件 (14 母线 + 20 线路)
    for b in range(1, 15):
        rows.append(dict(entity_id=f"SIM.L2RPN.BUS{b:02d}", l1_site="SIM.L2RPN", l2_unit="GRID",
                         l3_system="TOPOLOGY", l4_component=f"BUS{b:02d}", l5_point="",
                         entity_class="cim:BusbarSection", source="grid2op", name=f"bus {b}"))
    # grid2op 线路 0 基 (0-19, 对齐源数据 object_local_id; 母线 1 基 1-14)。
    # 2026-10-25 修复悬空主体缺陷: 原 1 基注册 (LINE01-20) 致 LINE00 悬空 8,080 声明 / LINE20 幽灵实体
    for l in range(0, 20):
        rows.append(dict(entity_id=f"SIM.L2RPN.LINE{l:02d}", l1_site="SIM.L2RPN", l2_unit="GRID",
                         l3_system="TOPOLOGY", l4_component=f"LINE{l:02d}", l5_point="",
                         entity_class="cim:ACLineSegment", source="grid2op", name=f"line {l}"))
    df = pd.DataFrame(rows).drop_duplicates("entity_id")
    return df


def build_ontology():
    terms = [
        ("cim:Terminal.connected", "cim:Terminal", "拓扑连通状态 (grid2op 拓扑版本声明)"),
        ("cim:Breaker.closed", "cim:ProtectedSwitch", "线路开关合闸状态 (grid2op)"),
        ("cim:Equipment.operatingState", "cim:Equipment", "机组运行状态区间 (SCADA status)"),
        ("cim:Equipment.statusCode", "cim:Equipment", "状态码细分"),
        ("cim:Equipment.failureEvent", "cim:Equipment", "故障/异常事件区间 (CARE 标注)"),
        ("cim:WindGeneratingUnit", "cim:GeneratingUnit", "风电机组实体类"),
        ("cim:BusbarSection", "cim:ConductingEquipment", "母线段实体类"),
        ("cim:ACLineSegment", "cim:ConductingEquipment", "交流线路实体类"),
        ("cim:EnergySource", "cim:EquivalentInjection", "外部场站等值源实体类"),
        ("cim:Substation", "cim:EquipmentContainer", "场站实体类"),
        ("tsg:validDuring", "tsg:TemporalCondition", "声明生效时段 τ (一等属性)"),
        ("tsg:topoVersion", "tsg:VersionCondition", "声明生效拓扑版本 T (一等属性)"),
        ("tsg:qualityLabel", "tsg:Annotation", "质量四维标签 (完整性/一致性/时效性/准确性)"),
        ("tsg:evidenceRef", "tsg:Provenance", "证据链引用 (湖仓表/Nessie 版本层)"),
        ("allen:before", "tsg:AllenRelation", "a 完全在 b 之前"),
        ("allen:meets", "tsg:AllenRelation", "a 结束即 b 开始"),
        ("allen:overlaps", "tsg:AllenRelation", "a 与 b 部分交叠 (a 先始)"),
        ("allen:during", "tsg:AllenRelation", "a 完全在 b 内"),
        ("allen:equals", "tsg:AllenRelation", "a 与 b 区间相同"),
    ]
    return pd.DataFrame(terms, columns=["term", "parent", "description"])


# ---------- claims ----------
def claim_frame(df):
    df["ingested_at"] = NOW
    cols = [c for c in COLUMNS if c in df.columns]  # claim_id 由 main 在 concat 后统一赋值
    return df[cols]


def claims_grid2op():
    """grid2op 拓扑版本声明: 每版本每元件一条, topo_version 一等属性"""
    from pyiceberg.catalog import load_catalog
    cat = load_catalog("sr1", **{
        "type": "rest", "uri": NESSIE_ICEBERG_URI,
        **ICEBERG_S3_PROPS,
        "s3.region": "us-east-1"})
    tv = cat.load_table("grid2op.topology_versions").scan().to_arrow().to_pandas()
    is_bus = tv["object_type"].astype(str).str.contains("bus", case=False, na=False)
    subj = pd.Series(index=tv.index, dtype=object)
    subj[is_bus] = "SIM.L2RPN.BUS" + tv.loc[is_bus, "object_local_id"].astype(int).astype(str).str.zfill(2)
    subj[~is_bus] = "SIM.L2RPN.LINE" + tv.loc[~is_bus, "object_local_id"].astype(int).astype(str).str.zfill(2)
    pred = pd.Series("cim:Breaker.closed", index=tv.index)
    pred[is_bus] = "cim:Terminal.connected"
    val = tv["line_connected"].where(~is_bus, tv["topo_bus"])
    comp = val.notna().mean()
    df = pd.DataFrame({
        "subject_id": subj, "predicate": pred,
        "object_kind": "literal", "object_value": val.astype(str), "unit": "",
        "topo_version": tv["version_id"].astype("int64"),
        "valid_from": pd.to_datetime(tv["ts"], errors="coerce"), "valid_to": pd.NaT,
        "duration_min": None,
        "confidence": 1.0, "q_completeness": round(comp, 4), "q_consistency": 1.0,
        "q_timeliness": 1.0, "q_accuracy": 1.0,
        # 证据锚定 Nessie 版本层 (version_id -> commit hash 可解析)
        "evidence_ref": "nessie://grid2op.topology_versions#version_id=" + tv["version_id"].astype(str),
        "source_dataset": "grid2op"})
    return claim_frame(df)


def claims_status(ds, site):
    """SCADA status 区间声明: kelmarsh/penmanshiel"""
    parts = []
    for f in sorted(glob.glob(os.path.join(LAKE, ds, "Status_*.parquet"))):
        stem = os.path.basename(f)[len("Status_"):]
        seg = stem.split("_")
        if not seg[1].isdigit():  # 跳过场站级表
            continue
        num = int(seg[1])
        t = pq.read_table(f, columns=["Timestamp start", "Timestamp end", "Status", "Code", "Message"])
        d = t.to_pandas()
        d.columns = [c.lower().replace(" ", "_") for c in d.columns]
        d["subject_id"] = f"{site}.T{num:02d}"
        d["src"] = os.path.relpath(f, LAKE).replace("\\", "/")
        parts.append(d)
    d = pd.concat(parts, ignore_index=True)
    vf = pd.to_datetime(d["timestamp_start"], errors="coerce")
    vt = pd.to_datetime(d["timestamp_end"], errors="coerce")
    # 质量四维 (组级计算)
    comp = d["code"].notna().mean()
    # 一致性: 同机组时间区间重叠比例 (排序后与前一行比较)
    ovl = 0
    for uid, g in d.assign(vf=vf, vt=vt).groupby("subject_id"):
        g = g.sort_values("vf")
        ovl += int((g["vf"].shift(-1) < g["vt"]).sum())
    cons = 1.0 - ovl / max(len(d), 1)
    tim = float(vt.notna().mean())
    df = pd.DataFrame({
        "subject_id": d["subject_id"], "predicate": "cim:Equipment.operatingState",
        "object_kind": "literal", "object_value": d["status"].astype(str) + "|" + d["code"].astype(str),
        "unit": "", "topo_version": None,
        "valid_from": vf, "valid_to": vt,
        "duration_min": (vt - vf).dt.total_seconds() / 60.0,
        "confidence": 0.95, "q_completeness": round(comp, 4), "q_consistency": round(cons, 4),
        "q_timeliness": round(tim, 4), "q_accuracy": 1.0,
        "evidence_ref": "lakehouse://" + d["src"] + "#timestamp_start=" + vf.dt.strftime("%Y-%m-%d %H:%M:%S"),
        "source_dataset": ds})
    return claim_frame(df)


def claims_care():
    """CARE 故障事件区间声明 (前兆-故障-处置-恢复 Allen 对齐素材)"""
    parts = []
    for farm in ("A", "B", "C"):
        f = os.path.join(LAKE, "care", f"Wind Farm {farm}", "event_info.parquet")
        d = pq.read_table(f).to_pandas()
        d.columns = [c.lower() for c in d.columns]
        d["farm"] = farm
        parts.append(d)
    d = pd.concat(parts, ignore_index=True)
    vf = pd.to_datetime(d["event_start"], errors="coerce")
    vt = pd.to_datetime(d["event_end"], errors="coerce")
    val = d["event_label"].fillna("") + "|" + d["event_description"].fillna("")
    df = pd.DataFrame({
        "subject_id": "SIM.CARE_" + d["farm"], "predicate": "cim:Equipment.failureEvent",
        "object_kind": "literal", "object_value": val, "unit": "",
        "topo_version": None, "valid_from": vf, "valid_to": vt,
        "duration_min": (vt - vf).dt.total_seconds() / 60.0,
        "confidence": 0.9, "q_completeness": round(float(d["event_label"].notna().mean()), 4),
        "q_consistency": 1.0, "q_timeliness": round(float(vt.notna().mean()), 4), "q_accuracy": 1.0,
        "evidence_ref": ("lakehouse://care/Wind Farm " + d["farm"] + "/event_info.parquet#event_id="
                         + d["event_id"].astype(str) + " ; scada:=care wind_farm_"
                         + d["farm"].str.lower() + "_datasets_*"),
        "source_dataset": "care"})
    return claim_frame(df)


# ---------- Allen 区间关系 ----------
def allen(a0, a1, b0, b1):
    """a 与 b 的 13 种 Allen 区间关系判定"""
    if pd.isna(a0) or pd.isna(a1) or pd.isna(b0) or pd.isna(b1):
        return None
    if a1 < b0:
        return "before"
    if b1 < a0:
        return "after"
    if a1 == b0:
        return "meets"
    if b1 == a0:
        return "met_by"
    if a0 == b0 and a1 == b1:
        return "equals"
    if a0 == b0:
        return "starts" if a1 < b1 else "started_by"
    if a1 == b1:
        return "finishes" if a0 > b0 else "finished_by"
    if a0 < b0 and a1 > b1:
        return "contains"
    if b0 < a0 and a1 < b1:
        return "during"
    if a0 < b0 < a1 < b1:
        return "overlaps"
    return "overlapped_by"


def allen_pairs(claims):
    """CARE 故障事件两两 Allen 对齐 (创新点4: 前兆-故障-处置-恢复区间原语)"""
    care = claims[claims["predicate"] == "cim:Equipment.failureEvent"].reset_index(drop=True)
    rows = []
    arr = care[["claim_id", "subject_id", "valid_from", "valid_to", "object_value"]].values
    for i in range(len(arr)):
        for j in range(len(arr)):
            if i == j:
                continue
            li, lj, lf, lt, lv = arr[i]
            rj, rf, rt, rv = arr[j][0], arr[j][2], arr[j][3], arr[j][4]
            rel = allen(lf, lt, rf, rt)
            if rel:
                rows.append((li, rj, rel, f"{lv} -> {rv}"))
    return pd.DataFrame(rows, columns=["left_claim_id", "right_claim_id", "relation", "pair_desc"])


# ---------- Trino 验证 ----------
def run_trino(sql, timeout=300):
    import json
    import urllib.request
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    req = urllib.request.Request(TRINO_STATEMENT_URL, data=sql.encode("utf-8"),
                                 headers={"X-Trino-User": "sr1-tsg", "Content-Type": "text/plain"})
    cols, rows, stats = None, [], {}
    while True:
        d = json.load(opener.open(req, timeout=timeout))
        if d.get("error"):
            raise RuntimeError(d["error"].get("message", str(d["error"])))
        if d.get("columns") and cols is None:
            cols = [c["name"] for c in d["columns"]]
        rows.extend(d.get("data", []))
        if d.get("stats"):
            stats = d["stats"]
        uri = d.get("nextUri")
        if not uri:
            return cols, rows, stats
        req = urllib.request.Request(uri, headers={"X-Trino-User": "sr1-tsg"})


def verify():
    """证据回放查询初测 (Q1-2: 证据包查询 P99<100ms 打底) — 3 查询 x 3 次"""
    qs = [
        ("V1_replay", "证据包: CARE A 场 2015-07 窗口内故障声明 + Allen 邻接",
         """
SELECT c.claim_id, c.subject_id, c.object_value, c.valid_from, c.valid_to,
       r.relation, r.pair_desc
FROM iceberg.tsg.claims c
LEFT JOIN iceberg.tsg.allen_relations r ON r.left_claim_id = c.claim_id AND r.relation IN ('meets', 'overlaps', 'before')
WHERE c.subject_id = 'SIM.CARE_A'
  AND c.predicate = 'cim:Equipment.failureEvent'
  AND c.valid_from >= TIMESTAMP '2015-07-01 00:00:00'
  AND c.valid_from <  TIMESTAMP '2015-10-01 00:00:00'
ORDER BY c.valid_from LIMIT 20
"""),
        ("V2_allen", "Allen 算子: 全部 meets/contains/during 事件对",
         """
SELECT relation, count(*) AS pairs FROM iceberg.tsg.allen_relations
WHERE relation IN ('meets', 'contains', 'during', 'equals', 'overlaps')
GROUP BY relation ORDER BY pairs DESC
"""),
        ("V3_topo", "拓扑版本绑定: version 0-2 的开关状态声明 (一等属性查询)",
         """
SELECT topo_version, count(*) AS n_claims,
       sum(CASE WHEN object_value = 'True' THEN 1 ELSE 0 END) AS closed
FROM iceberg.tsg.claims WHERE predicate = 'cim:Breaker.closed' AND topo_version <= 2
GROUP BY topo_version ORDER BY topo_version
"""),
    ]
    out = os.path.join(LAKE, "_bench_tsg_replay.csv")
    recs = []
    for qid, label, sql in qs:
        for i in range(1, 4):
            t0 = time.time()
            cols, rows, st = run_trino(sql)
            ms = round((time.time() - t0) * 1000)
            rec = dict(qid=qid, label=label, run=i, elapsed_ms=st.get("elapsedTimeMillis"),
                       client_ms=ms, rows_returned=len(rows),
                       sample=" | ".join(str(v) for v in rows[0]) if rows else "(空)")
            recs.append(rec)
            print(f"[{qid} #{i}] {rec['elapsed_ms']}ms rows={len(rows)} :: {rec['sample'][:110]}", flush=True)
    pd.DataFrame(recs).to_csv(out, index=False, encoding="utf-8-sig")
    print(f"回放查询计时已写入 {out}", flush=True)


def main():
    os.makedirs(TSG, exist_ok=True)
    t0 = time.time()
    ent = build_entities()
    ont = build_ontology()
    print(f"entities={len(ent)} ontology={len(ont)}", flush=True)

    print("claims: grid2op (pyiceberg 读回)...", flush=True)
    c1 = claims_grid2op()
    print(f"  grid2op: {len(c1)}", flush=True)
    print("claims: kelmarsh status...", flush=True)
    c2 = claims_status("kelmarsh", "UK.KEL")
    print(f"  kelmarsh: {len(c2)}", flush=True)
    print("claims: penmanshiel status...", flush=True)
    c3 = claims_status("penmanshiel", "UK.PEN")
    print(f"  penmanshiel: {len(c3)}", flush=True)
    print("claims: care events...", flush=True)
    c4 = claims_care()
    print(f"  care: {len(c4)}", flush=True)

    claims = pd.concat([c1, c2, c3, c4], ignore_index=True)
    claims["claim_id"] = range(1, len(claims) + 1)
    claims = claims[COLUMNS]
    print(f"claims total={len(claims)} ({time.time()-t0:.0f}s)", flush=True)

    print("allen pairs (CARE 事件两两)...", flush=True)
    al = allen_pairs(claims)
    print(f"allen_relations={len(al)}", flush=True)

    for name, df in (("entities", ent), ("ontology", ont), ("claims", claims), ("allen_relations", al)):
        df.to_parquet(os.path.join(TSG, f"{name}.parquet"), compression="snappy", index=False)
        print(f"  wrote {name}.parquet rows={len(df)}", flush=True)

    print("\n== 声明分布 ==")
    print(claims.groupby(["source_dataset", "predicate"]).size().to_string())
    print(f"\n构建完成 {time.time()-t0:.0f}s", flush=True)

    if "--no-verify" not in __import__("sys").argv:
        print("\n== Trino 验证 (需先注册并上传) ==")
        try:
            verify()
        except Exception as e:
            print(f"验证跳过: {e}", flush=True)


if __name__ == "__main__":
    import sys
    if "--verify-only" in sys.argv:
        verify()
    else:
        main()
