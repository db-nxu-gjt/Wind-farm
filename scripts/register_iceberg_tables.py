# -*- coding: utf-8 -*-
"""批量注册 lakehouse Parquet 为 Iceberg 表 (Nessie REST + SeaweedFS S3)。

- namespace = 数据集目录名 (kelmarsh/penmanshiel/care/l2rpn_wcci/tep)
- 表名 = 相对路径去扩展名, 非法字符转 '_' (care 需带子目录前缀)
- 幂等: 已存在的表跳过; 逐表 try/except, 失败清单最后汇总
"""
import glob
import os
import re
import sys
import time

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog

from config import ICEBERG_S3_PROPS, NESSIE_ICEBERG_URI

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LAKE = os.path.join(BASE, "data", "lakehouse")
DATASETS = ["kelmarsh", "penmanshiel", "care", "l2rpn_wcci", "tep", "tsg"]

catalog = load_catalog("sr1", **{
    "type": "rest",
    "uri": NESSIE_ICEBERG_URI,
    **ICEBERG_S3_PROPS,
    "s3.region": "us-east-1",
})


def ns_to_us(t):
    return pa.timestamp("us", tz=t.tz) if getattr(t, "unit", None) == "ns" else t


def sanitize(rel):
    name = re.sub(r"[^0-9A-Za-z]+", "_", rel[:-7] if rel.endswith(".parquet") else rel)
    name = name.strip("_").lower()
    return ("t" + name) if name[:1].isdigit() else name


def find_existing(ns):
    try:
        # list_tables 返回 Identifier 元组 (ns, name)
        return {(t[-1] if isinstance(t, tuple) else str(t).split(".")[-1]) for t in catalog.list_tables(ns)}
    except Exception:
        return set()


grand_rows = 0
grand_files = 0
failures = []
t0 = time.time()

# --drop ns1,ns2: 注册前先删除这些 namespace 的全部旧表 (用于 schema 重构后重建)
drop_ns = [s for s in (sys.argv[sys.argv.index("--drop") + 1].split(",")
                       if "--drop" in sys.argv else []) if s.strip()]
for ns in drop_ns:
    try:
        tbls = list(catalog.list_tables(ns))
    except Exception:
        tbls = []
    for t in tbls:
        try:
            catalog.drop_table(t)
            print(f"dropped {t}", flush=True)
        except Exception as e:
            print(f"drop fail {t}: {e}", flush=True)

for ds in DATASETS:
    try:
        catalog.create_namespace(ds)
    except Exception:
        pass
    files = sorted(glob.glob(os.path.join(LAKE, ds, "**", "*.parquet"), recursive=True))
    existing = find_existing(ds)
    ds_rows = 0
    print(f"[{ds}] {len(files)} parquet, {len(existing)} already registered", flush=True)
    for i, p in enumerate(files, 1):
        rel = os.path.relpath(p, os.path.join(LAKE, ds)).replace("\\", "/")
        name = sanitize(rel)
        if name in existing:
            grand_files += 1
            continue
        try:
            src_schema = pq.read_schema(p)
            schema = pa.schema([pa.field(f.name, ns_to_us(f.type), nullable=f.nullable)
                                for f in src_schema])
            try:
                table = catalog.create_table(f"{ds}.{name}", schema=schema)
            except Exception:
                table = catalog.load_table(f"{ds}.{name}")
                # schema 为 pa.Schema (无 .fields 属性), pyiceberg Schema 用 .fields
                if len(table.schema().fields) != len(schema):
                    raise RuntimeError("schema field-count mismatch with existing table")
            arrow = pq.read_table(p).cast(schema)
            table.append(arrow)
            ds_rows += arrow.num_rows
            grand_files += 1
        except Exception as e:
            failures.append((ds, name, str(e)[:180]))
        if i % 10 == 0 or i == len(files):
            el = time.time() - t0
            print(f"  [{ds}] {i}/{len(files)} rows+={ds_rows} elapsed={el:.0f}s", flush=True)
    grand_rows += ds_rows

print(f"DONE files_ok={grand_files} rows_total={grand_rows} failures={len(failures)} "
      f"elapsed={time.time()-t0:.0f}s", flush=True)
for f in failures:
    print("FAIL:", *f, flush=True)
sys.exit(1 if failures else 0)
