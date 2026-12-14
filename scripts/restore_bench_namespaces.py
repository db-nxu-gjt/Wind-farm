# -*- coding: utf-8 -*-
"""SR1 湖仓 IN_MEMORY catalog 重启后最小化重建四个 bench/aux namespace。

背景：Nessie version store = IN_MEMORY（start_nessie.ps1 无持久化参数），
容器删除/重启后 catalog 全空。主数据表由 register_iceberg_tables.py 重建
（500 表全量恢复）；era5/grid2op/power/tsg_bench 四个 namespace 由各实验
脚本生成，本脚本按最小可行规模恢复，使 SR2 回归测试（test_wp0
TestLakehouse::test_namespaces）恢复一致——bench 历史数据不重放（10000
commits 级），如需完整基准数据请重跑各原始脚本。

规模：
- power      : iceberg_loop.py 闭环（kelmarsh_scada 一张真实表）
- era5       : era5_to_lakehouse.py（本地 .nc 全量）
- grid2op    : grid2op_version_burst.py --versions 20（原默认 2000）
- tsg_bench  : topo_versions_load 表（同 schema）+ 10 版本 × 少量行
"""
import random
import subprocess
import sys

import pyarrow as pa
from pyiceberg.catalog import load_catalog

from config import ICEBERG_S3_PROPS, NESSIE_ICEBERG_URI

BASE = r"D:\WORKSPACE\PERSONAL\research\SCIENCE\SR1"
PY = sys.executable

catalog = load_catalog("sr1", **{
    "type": "rest", "uri": NESSIE_ICEBERG_URI,
    **ICEBERG_S3_PROPS, "s3.region": "us-east-1"})


def run(script, extra=()):
    print(f"=== {script} {' '.join(extra)}", flush=True)
    r = subprocess.run([PY, rf"{BASE}\scripts\{script}", *extra],
                       capture_output=True, text=True, cwd=BASE)
    tail = (r.stdout + r.stderr).strip().splitlines()[-6:]
    print("\n".join(tail), flush=True)
    assert r.returncode == 0, f"{script} 失败"


# 1. power —— 湖仓闭环验证脚本（真实 kelmarsh parquet 一张表）
run("iceberg_loop.py")

# 2. era5 —— 本地 .nc 全量入库
run("era5_to_lakehouse.py")

# 3. grid2op —— 最小 20 版本（原基准 2000，见 docstring）
run("grid2op_version_burst.py", ["--versions", "20", "--seed", "42"])

# 4. tsg_bench —— 同 schema 最小表（原基准 10000 commits，不重放）
print("=== tsg_bench 最小表", flush=True)
try:
    catalog.create_namespace("tsg_bench")
except Exception:
    pass
SCHEMA = pa.schema([
    pa.field("version_id", pa.int64()),
    pa.field("subject_id", pa.string()),
    pa.field("predicate", pa.string()),
    pa.field("object_value", pa.string()),
])
try:
    catalog.drop_table("tsg_bench.topo_versions_load")
except Exception:
    pass
table = catalog.create_table("tsg_bench.topo_versions_load", schema=SCHEMA)
random.seed(42)
subjects = [f"cim:Breaker_{i}" for i in range(20)]
for vid in range(1, 11):
    rows = [{"version_id": vid, "subject_id": s,
             "predicate": "cim:Breaker.closed",
             "object_value": random.choice(["True", "False"])}
            for s in subjects]
    table.append(pa.Table.from_pylist(rows, schema=SCHEMA))
print(f"tsg_bench.topo_versions_load: 10 commits x {len(subjects)} rows", flush=True)

# 验证四 namespace 可见
ns = sorted({t[0] if isinstance(t, tuple) else str(t).split(".")[0]
             for n in catalog.list_namespaces() for t in [n]})
print(f"namespaces: {ns}", flush=True)
print("RESTORE_BENCH_NS_DONE", flush=True)
