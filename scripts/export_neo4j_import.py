# -*- coding: utf-8 -*-
"""TSG parquet → Neo4j bulk import CSV (neo4j-admin database import full).

图建模: (:Entity {entity_id})-[:HAS_CLAIM]->(:Claim {claim_id, 五元组, 质量四维...})
        Claim 之间 (:Claim)-[:ALLEN {relation}]->(:Claim) (CARE 事件对)
产物: tools/neo4j/import/{entities,claims,rel_has_claim,rel_allen}.csv
注意: CSV 不入 data/lakehouse (避免被 register_iceberg_tables 误注册)。
"""
import csv
import os

import pyarrow as pa
import pyarrow.parquet as pq

BASE = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1"
TSG = os.path.join(BASE, "data", "lakehouse", "tsg")
OUT = os.path.join(BASE, "tools", "neo4j", "import")


def kind_of(dtype):
    if pa.types.is_timestamp(dtype):
        return "ts"
    if pa.types.is_integer(dtype):
        return "int"
    if pa.types.is_floating(dtype):
        return "float"
    if pa.types.is_boolean(dtype):
        return "bool"
    return "str"


def fmt(v, kind):
    if v is None:
        return ""
    if kind == "ts":
        return v.strftime("%Y-%m-%dT%H:%M:%S")
    if kind == "bool":
        return "true" if v else "false"
    if kind == "float":
        f = float(v)
        if f != f:  # NaN → null
            return ""
        return str(int(f)) if f.is_integer() else repr(f)
    s = str(v)
    return "" if s == "nan" else s.replace("\r", " ").replace("\n", " ")


def write_csv(name, header, columns, rows_iter):
    path = os.path.join(OUT, name)
    n = 0
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        for row in rows_iter:
            w.writerow(row)
            n += 1
            if n % 500_000 == 0:
                print(f"  {name}: {n} rows...", flush=True)
    sz = os.path.getsize(path) >> 20
    print(f"{name}: {n} rows, {sz} MB", flush=True)
    return n


def main():
    os.makedirs(OUT, exist_ok=True)
    ent = pq.read_table(os.path.join(TSG, "entities.parquet"))
    clm = pq.read_table(os.path.join(TSG, "claims.parquet"))
    aln = pq.read_table(os.path.join(TSG, "allen_relations.parquet"))
    print(f"entities={ent.num_rows} claims={clm.num_rows} allen={aln.num_rows}", flush=True)

    # 一致性: 全部 subject 必须有 Entity 节点 (否则 bulk import 悬空关系报错)。
    # 悬空主体缺陷已于 2026-10-25 修复 (实体注册 0 基对齐 grid2op, 见 fix_dangling_subjects.py);
    # 此逻辑保留为防御路径, 当前 missing 应为空。
    ents = set(ent.column("entity_id").to_pylist())
    subs = set(clm.column("subject_id").to_pylist())
    missing = sorted(subs - ents)
    if missing:
        print(f"补注册悬空主体: {missing}", flush=True)

    # entities.csv (含悬空主体补注册行)
    ecols = [c for c in ent.column_names if c != "entity_id"]
    ehead = ["entity_id:ID(EntityId)"] + [f"{c}:string" for c in ecols]
    ekinds = [kind_of(ent.schema.field(c).type) for c in ecols]
    ecols_all, ekinds_all = ["entity_id"] + ecols, ["str"] + ekinds
    ecols_py = [ent.column(c).to_pylist() for c in ecols_all]
    extra = {c: "" for c in ecols_all}
    for m in missing:
        comp = m.split(".")
        extra = dict.fromkeys(ecols_all, "")
        extra.update(entity_id=m, l1_site=".".join(comp[:2]), l2_unit="GRID",
                     l3_system="TOPOLOGY", l4_component=comp[-1],
                     entity_class="cim:ACLineSegment" if "LINE" in m else "cim:BusbarSection",
                     source="grid2op", name=f"auto-registered {m}")
        ecols_py = [col + [extra[c]] for col, c in zip(ecols_py, ecols_all)]
    write_csv("entities.csv", ehead, None,
              ([fmt(v, k) for v, k in zip(r, ekinds_all)] for r in zip(*ecols_py)))

    # claims.csv (claim_id 作 ID 兼属性)
    ccols = list(clm.column_names)
    chead, ckinds = [], []
    for c in ccols:
        k = kind_of(clm.schema.field(c).type)
        ckinds.append(k)
        chead.append(f"{c}:ID(ClaimId)" if c == "claim_id" else f"{c}:{'string' if k in ('str', 'ts') else 'long' if k == 'int' else 'double' if k == 'float' else 'boolean'}")
    ccols_py = [clm.column(c).to_pylist() for c in ccols]
    write_csv("claims.csv", chead, None,
              ([fmt(v, k) for v, k in zip(r, ckinds)] for r in zip(*ccols_py)))

    # rel_has_claim.csv
    subj = clm.column("subject_id").to_pylist()
    cid = [str(v) for v in clm.column("claim_id").to_pylist()]
    write_csv("rel_has_claim.csv", [":START_ID(EntityId)", ":END_ID(ClaimId)"], None,
              ((s, c) for s, c in zip(subj, cid)))

    # rel_allen.csv (left/right + 其余列作关系属性)
    acols = [c for c in aln.column_names if c not in ("left_claim_id", "right_claim_id")]
    ahead = [":START_ID(ClaimId)", ":END_ID(ClaimId)"] + [
        f"{c}:{'string' if kind_of(aln.schema.field(c).type) in ('str', 'ts') else 'long' if kind_of(aln.schema.field(c).type) == 'int' else 'double' if kind_of(aln.schema.field(c).type) == 'float' else 'boolean'}"
        for c in acols]
    akinds = [kind_of(aln.schema.field(c).type) for c in acols]
    lft = [str(v) for v in aln.column("left_claim_id").to_pylist()]
    rgt = [str(v) for v in aln.column("right_claim_id").to_pylist()]
    acols_py = [aln.column(c).to_pylist() for c in acols]
    write_csv("rel_allen.csv", ahead, None,
              ((l, r_) + tuple(fmt(v, k) for v, k in zip(rest, akinds))
               for l, r_, *rest in zip(lft, rgt, *acols_py)))

    print(f"\nEXPORT DONE → {OUT}", flush=True)


if __name__ == "__main__":
    main()
