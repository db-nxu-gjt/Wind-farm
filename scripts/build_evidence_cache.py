# -*- coding: utf-8 -*-
"""证据包预物化原型 (方案创新点2 / §4.4 步骤3 首项): 冲击回放查询 P99<100ms。

物化两表 (tsg namespace):
- tsg.evidence_packets: claims 与回放邻接 (Allen meets/overlaps/before) 的 LEFT 展开宽表,
  按 subject_id 分文件 append -> 每个 data file 的 min/max 即单实体, Trino 文件级剪枝后
  证据包回放退化为单表点查 (无需运行时 JOIN)
- tsg.topo_index: Breaker.closed 声明按 topo_version 聚合索引 (每版本一行),
  版本区间查询点查化; 增量索引语义: 新拓扑版本仅 append 一行, 不重算历史

全量 Allen 关系 (13 种) 仍走 tsg.allen_relations; 本表只物化回放负载用子集, 行集与
基线 LEFT JOIN 严格一致 (有邻接 -> 邻接行, 无 -> 自身行 relation=NULL)。
评测脚本: bench_replay.py
"""
import os
import time

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog

from config import ICEBERG_S3_PROPS, NESSIE_ICEBERG_URI

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TSG = os.path.join(BASE, "data", "lakehouse", "tsg")
REPLAY_RELATIONS = ("meets", "overlaps", "before")

catalog = load_catalog("sr1", **{
    "type": "rest", "uri": NESSIE_ICEBERG_URI,
    **ICEBERG_S3_PROPS,
    "s3.region": "us-east-1"})


def ns_to_us(t):
    return pa.timestamp("us", tz=t.tz) if getattr(t, "unit", None) == "ns" else t


def rebuild(name, schema):
    ident = f"tsg.{name}"
    try:
        catalog.drop_table(ident)
    except Exception:
        pass
    return catalog.create_table(ident, schema=schema)


def to_arrow(df, schema):
    """逐列构造 (float 存储的整型列先转 Int64, 避免 schema cast 失败)。"""
    arrays = []
    for fld in schema:
        s = df[fld.name]
        if pa.types.is_integer(fld.type) and s.dtype.kind == "f":
            s = s.astype("Int64")
        arrays.append(pa.array(s, type=fld.type, from_pandas=True))
    return pa.Table.from_arrays(arrays, schema=schema)


def build_packets():
    claims_path = os.path.join(TSG, "claims.parquet")
    claims = pq.read_table(claims_path).to_pandas()
    allen = pq.read_table(os.path.join(TSG, "allen_relations.parquet")).to_pandas()
    adj = allen[allen["relation"].isin(REPLAY_RELATIONS)][
        ["left_claim_id", "right_claim_id", "relation", "pair_desc"]]
    exp = claims.merge(adj, left_on="claim_id", right_on="left_claim_id", how="left")
    exp = exp.drop(columns=["left_claim_id"]).rename(
        columns={"right_claim_id": "neighbor_claim_id"})
    exp = exp.sort_values(["subject_id", "valid_from"], na_position="last").reset_index(drop=True)

    fields = [pa.field(f.name, ns_to_us(f.type), nullable=f.nullable)
              for f in pq.read_schema(claims_path)]
    fields += [pa.field("neighbor_claim_id", pa.int64()),
               pa.field("relation", pa.string()), pa.field("pair_desc", pa.string())]
    schema = pa.schema(fields)

    table = rebuild("evidence_packets", schema)
    groups = list(exp.groupby("subject_id", sort=False))
    for _, g in groups:  # 每实体一个 data file -> 文件级 min/max 剪枝
        table.append(to_arrow(g, schema))
    print(f"evidence_packets: rows={len(exp)} files={len(groups)} (per-subject append)", flush=True)


def build_topo_index():
    claims = pq.read_table(os.path.join(TSG, "claims.parquet"),
                           columns=["predicate", "object_value", "topo_version"]).to_pandas()
    g = claims[claims["predicate"] == "cim:Breaker.closed"]
    n = g.groupby("topo_version").size().astype("int64")
    closed = (g["object_value"] == "True").groupby(g["topo_version"]).sum().astype("int64")
    idx = pd.DataFrame({"topo_version": n.index.astype("float64"), "n_claims": n.values,
                        "n_closed": closed.values, "n_open": (n - closed).values})
    idx = idx.sort_values("topo_version").reset_index(drop=True)
    schema = pa.schema([pa.field("topo_version", pa.float64()), pa.field("n_claims", pa.int64()),
                        pa.field("n_closed", pa.int64()), pa.field("n_open", pa.int64())])
    table = rebuild("topo_index", schema)
    table.append(to_arrow(idx, schema))
    print(f"topo_index: rows={len(idx)} versions[{idx['topo_version'].min()}-"
          f"{idx['topo_version'].max()}]", flush=True)


if __name__ == "__main__":
    import sys
    t0 = time.time()
    if "--topo-only" not in sys.argv:
        build_packets()
    build_topo_index()
    print(f"PRECACHE DONE elapsed={time.time() - t0:.0f}s", flush=True)
