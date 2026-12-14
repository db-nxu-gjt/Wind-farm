# -*- coding: utf-8 -*-
"""Iceberg REST catalog (Nessie:19120) + SeaweedFS S3 (9000) 湖仓闭环验证。

流程: 建库 power -> 建 kelmarsh_scada 表 -> 写入 parquet -> 快照查询 -> 行数校验
Nessie 自带 git 式分支/提交管理, REST API 兼容 Iceberg REST 协议 (URI = /api/catalog)
"""
import glob
import os

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog

from config import ICEBERG_S3_PROPS, NESSIE_ICEBERG_URI

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

catalog = load_catalog("sr1", **{
    "type": "rest",
    "uri": NESSIE_ICEBERG_URI,
    **ICEBERG_S3_PROPS,
    "s3.region": "us-east-1",
})

# 1. namespace
try:
    catalog.create_namespace("power")
    print("namespace power created")
except Exception as e:
    print("namespace power:", e)

# 2. 建表 (schema 取自 Kelmarsh Device_Data parquet, ns 时间戳降精度为 us)
srcs = sorted(f for f in glob.glob(os.path.join(BASE, "data", "lakehouse", "kelmarsh", "*.parquet"))
              if "Device_Data" in os.path.basename(f))
src = srcs[0]
def ns_to_us(t):
    return pa.timestamp("us", tz=t.tz) if getattr(t, "unit", None) == "ns" else t

schema = pa.schema([pa.field(f.name, ns_to_us(f.type), nullable=f.nullable) for f in pq.read_schema(src)])

name = "power.kelmarsh_scada"
try:
    table = catalog.create_table(name, schema=schema)
    print(f"table {name} created at {table.location()}")
except Exception as e:
    print(f"table {name}: {e}")
    table = catalog.load_table(name)

# 3. 写入 (同样做 ns->us 转换)
arrow = pq.read_table(src)
cast = arrow.cast(schema)
table.append(cast)
print(f"appended {cast.num_rows} rows, {cast.num_columns} cols from {os.path.basename(src)}")

# 4. 读回
out = table.scan().to_arrow()
print(f"scan rows={out.num_rows}, cols={out.num_columns}")
assert out.num_rows == cast.num_rows, "row count mismatch!"
print("current snapshot:", table.current_snapshot().snapshot_id)
print("metadata location:", table.metadata_location)
print("ICEBERG LOOP OK")
