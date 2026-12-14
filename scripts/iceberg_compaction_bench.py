# -*- coding: utf-8 -*-
"""Compaction 前后 time-travel 扫描对比。

流程:
  1. HEAD: 数据文件数 / 行数 / 全表扫描时延 (compaction 前)
  2. 原地 compaction: 115k 行重写为 4 个大文件, 经 _OverwriteFiles 单快照提交
  3. HEAD: 文件数 / 行数(须相等) / 扫描时延 (compaction 后)
  4. 旧 commit(-1000) at-hash 解析 + 历史态扫描 (预期不变: 老快照仍引用旧小文件)

输出: 控制台 + data/lakehouse/_bench_compaction.csv
"""
import json
import statistics as st
import tempfile
import time
import urllib.request

import boto3
from pyiceberg.catalog import load_catalog
from pyiceberg.io.pyarrow import _dataframe_to_data_files
from pyiceberg.table import StaticTable
from pyiceberg.table.snapshots import Operation
from pyiceberg.table.update.snapshot import _OverwriteFiles

from config import (ICEBERG_S3_PROPS, NESSIE_API_V2, NESSIE_ICEBERG_URI,
                    S3_ACCESS_KEY, S3_ENDPOINT, S3_SECRET_KEY)

NESSIE = NESSIE_API_V2
TABLE = "grid2op.topology_versions"
BUCKET = "sr1-lakehouse"
CATALOG = {
    "type": "rest", "uri": NESSIE_ICEBERG_URI,
    **ICEBERG_S3_PROPS,
    "s3.region": "us-east-1"}
OUT = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1\data\lakehouse\_bench_compaction.csv"
N_FILES_AFTER = 4

op = urllib.request.build_opener(urllib.request.ProxyHandler({}))
s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT,
                  aws_access_key_id=S3_ACCESS_KEY, aws_secret_access_key=S3_SECRET_KEY,
                  region_name="us-east-1")
cat = load_catalog("sr1", **CATALOG)
tbl = cat.load_table(TABLE)
CAT_IO = tbl.io


def head_stats(tag):
    t0 = time.perf_counter()
    tasks = list(tbl.scan().plan_files())
    t1 = time.perf_counter()
    arrow = tbl.scan().to_arrow()
    t2 = time.perf_counter()
    print(f"[{tag}] files={len(tasks)} rows={arrow.num_rows} "
          f"plan={ (t1-t0)*1000:.0f}ms scan={(t2-t1)*1000:.0f}ms", flush=True)
    return len(tasks), arrow.num_rows, (t2 - t1) * 1000


def compact(n_files):
    old_files = [t.file for t in tbl.scan().plan_files()]
    arrow = tbl.scan().to_arrow()
    step = max(1, arrow.num_rows // n_files)
    new_files = []
    for i in range(0, arrow.num_rows, step):
        chunk = arrow.slice(i, step)
        for df in _dataframe_to_data_files(table_metadata=tbl.metadata, df=chunk, io=CAT_IO):
            new_files.append(df)
    tx = tbl.transaction()
    ow = _OverwriteFiles(Operation.OVERWRITE, tx, CAT_IO)
    for f in old_files:
        ow.delete_data_file(f)
    for f in new_files:
        ow.append_data_file(f)
    ow.commit()
    tx.commit_transaction()
    return len(old_files), len(new_files)


def old_hash_state(pick):
    hs, tok = [], None
    while len(hs) <= pick:
        d = json.load(op.open(NESSIE + "/trees/main/history" + (f"?page-token={tok}" if tok else ""), timeout=15))
        hs += [e["commitMeta"]["hash"] for e in d["logEntries"]]
        tok = d.get("token")
        if not tok:
            break
    h = hs[pick]
    t0 = time.perf_counter()
    d = json.load(op.open(f"{NESSIE}/trees/main@{h}/entries?content=true", timeout=15))
    loc = next(e["content"]["metadataLocation"] for e in d["entries"]
               if e.get("type") == "ICEBERG_TABLE" and "topology_versions" in str(e.get("name", {}).get("elements", [])))
    key = loc.split(BUCKET + "/", 1)[1]
    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    t1 = time.perf_counter()
    with tempfile.NamedTemporaryFile("wb", suffix=".metadata.json", delete=False) as f:
        f.write(body)
        path = f.name
    stt = StaticTable.from_metadata(path)
    stt.io = CAT_IO
    n = stt.scan().to_arrow().num_rows
    t2 = time.perf_counter()
    print(f"[old@-{pick}] hash={h[:8]} resolve+meta={(t1-t0)*1000:.0f}ms "
          f"scan={(t2-t1)*1000:.0f}ms rows={n}", flush=True)
    return (t1 - t0) * 1000, (t2 - t1) * 1000, n


def main():
    f_b, r_b, t_b = head_stats("HEAD before")
    of, nf = compact(N_FILES_AFTER)
    print(f"compaction: {of} data files -> {nf} data files", flush=True)
    time.sleep(1)
    tbl.refresh()
    f_a, r_a, t_a = head_stats("HEAD after ")
    assert r_a == r_b, f"rows changed: {r_b} -> {r_a}"
    ro, so, rows_old = old_hash_state(1000)

    with open(OUT, "w", encoding="utf-8") as f:
        f.write("stage,files,rows,scan_ms,resolve_ms\n")
        f.write(f"head_before,{f_b},{r_b},{t_b:.0f},\n")
        f.write(f"head_after,{f_a},{r_a},{t_a:.0f},\n")
        f.write(f"old_minus1000,,{rows_old},{so:.0f},{ro:.0f}\n")
    print("saved:", OUT)


if __name__ == "__main__":
    main()
