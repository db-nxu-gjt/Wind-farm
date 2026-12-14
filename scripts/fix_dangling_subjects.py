# -*- coding: utf-8 -*-
"""修复 TSG 悬空主体缺陷 (2026-10-25, Neo4j 导入期暴露)。

根因: build_tsg.py claims_grid2op 用源数据 object_local_id 生成 subject——grid2op 线路
0 基 (LINE00-19) / 母线 1 基 (BUS01-14), 而 build_entities 线路注册用 1 基 (LINE01-20)
→ LINE00 悬空 8,080 声明 / LINE20 幽灵空实体 / LINE01-19 元数据语义错位。

修复方向: 实体注册改 0 基对齐 grid2op 原生 id (claims 忠实于源数据, 不动)。
claims/allen_relations/evidence_packets/topo_index/claim_id 全部不受影响。
层级: 本地 entities.parquet → Iceberg tsg.entities overwrite → Neo4j 实体同步 → Trino 验证。
"""
import os

import pyarrow as pa
import pyarrow.parquet as pq

from config import (ICEBERG_S3_PROPS, NESSIE_ICEBERG_URI, NEO4J_PASSWORD,
                    NEO4J_USER, NEO4J_URI)

BASE = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1"
TSG = os.path.join(BASE, "data", "lakehouse", "tsg")

CAT = {"type": "rest", "uri": NESSIE_ICEBERG_URI,
       **ICEBERG_S3_PROPS,
       "s3.region": "us-east-1"}


def rename_local():
    """本地 entities.parquet: LINE{l:02d} → LINE{l-1:02d} (l=1..20 → 0..19)"""
    path = os.path.join(TSG, "entities.parquet")
    ent = pq.read_table(path)
    df = ent.to_pandas()
    mask = df["entity_id"].str.match(r"^SIM\.L2RPN\.LINE\d+$")
    assert mask.sum() == 20, f"线路实体行数异常: {mask.sum()}"
    l = df.loc[mask, "entity_id"].str[-2:].astype(int)
    df.loc[mask, "entity_id"] = ("SIM.L2RPN.LINE" + (l - 1).astype(str).str.zfill(2))
    df.loc[mask, "l4_component"] = "LINE" + (l - 1).astype(str).str.zfill(2)
    df.loc[mask, "name"] = "line " + (l - 1).astype(str)
    ids = set(df["entity_id"])
    assert len(ids) == len(df), "改名后 entity_id 重复"
    assert "SIM.L2RPN.LINE00" in ids and "SIM.L2RPN.LINE20" not in ids
    out = pa.Table.from_pandas(df, schema=ent.schema, preserve_index=False)
    pq.write_table(out, path)
    print(f"本地 parquet: 20 行线路实体改 0 基 (LINE00-19), 共 {len(df)} 行 → {path}", flush=True)
    return df


def overwrite_iceberg(df):
    """Iceberg tsg.entities 全表 overwrite (新快照)"""
    from pyiceberg.catalog import load_catalog
    cat = load_catalog("sr1", **CAT)
    tab = cat.load_table("tsg.entities")
    target = tab.schema().as_arrow()
    arrow = pa.Table.from_pandas(df[list(target.names)], schema=target, preserve_index=False)
    tab.overwrite(arrow)
    n = tab.scan().count()
    print(f"Iceberg tsg.entities overwrite 完成, 现 {n} 行 (快照 {tab.current_snapshot().snapshot_id})", flush=True)


def sync_neo4j():
    """Neo4j 同步: 删幽灵 LINE20 + LINE00 补注册节点元数据补齐 (LINE01-19 与新表恰好一致, 无需动)。
    图中每个 claim 已指向 entity_id==subject_id 的实体, 无需重导。"""
    from neo4j import GraphDatabase
    drv = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))
    with drv.session() as s:
        s.run("""MATCH (e:Entity {entity_id:'SIM.L2RPN.LINE20'})
                 WHERE NOT (e)--() DETACH DELETE e""").consume()
        s.run("""MATCH (e:Entity {entity_id:'SIM.L2RPN.LINE00'})
                 SET e.l1_site='SIM.L2RPN', e.l2_unit='GRID', e.l3_system='TOPOLOGY',
                     e.l4_component='LINE00', e.l5_point='', e.entity_class='cim:ACLineSegment',
                     e.source='grid2op', e.name='line 0'""").consume()
        dangling = s.run("""MATCH (c:Claim) WHERE NOT EXISTS {
                 MATCH (:Entity)-[:HAS_CLAIM]->(c) } RETURN count(c) AS n""").single()["n"]
        n_line = s.run("""MATCH (e:Entity) WHERE e.entity_id STARTS WITH 'SIM.L2RPN.LINE'
                 RETURN count(e) AS n""").single()["n"]
        print(f"Neo4j: LINE20 已删, LINE00 元数据补齐; 线路实体 {n_line} 个, 悬空声明 {dangling} 条", flush=True)
        assert dangling == 0 and n_line == 20
    drv.close()


def trino_verify():
    from build_tsg import run_trino
    checks = {
        "entities 行数 (=59)": "SELECT count(*) FROM iceberg.tsg.entities",
        "悬空声明数 (=0)": """SELECT count(*) FROM iceberg.tsg.claims c
            LEFT JOIN iceberg.tsg.entities e ON c.subject_id = e.entity_id
            WHERE e.entity_id IS NULL""",
        "LINE00/LINE20 存在数 (=1)": """SELECT count(*) FROM iceberg.tsg.entities
            WHERE entity_id IN ('SIM.L2RPN.LINE00', 'SIM.L2RPN.LINE20')""",
    }
    for label, sql in checks.items():
        _, rows, _ = run_trino(sql)
        print(f"Trino {label}: {rows[0][0]}", flush=True)
        yield label, rows[0][0]


def main():
    df = rename_local()
    overwrite_iceberg(df)
    sync_neo4j()
    for label, v in trino_verify():
        assert ("=59" in label and v == 59) or ("=0" in label and v == 0) or ("=1" in label and v == 1), \
            f"校验失败: {label} = {v}"
    print("\nFIX DONE: TSG 悬空主体缺陷已修复 (实体注册 0 基对齐 grid2op id)", flush=True)


if __name__ == "__main__":
    main()
