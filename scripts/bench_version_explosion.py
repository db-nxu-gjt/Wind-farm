# -*- coding: utf-8 -*-
"""Grid2Op 程序化版本变更负载测试 (方案 §4.4 步骤3 后半段 / §4.3 规模维度)。

模拟拓扑版本爆炸: 每次拓扑变更 = 翻转 1-3 个开关状态 + 全量 57 元件声明 append
(即 1 次 Nessie commit), 连续 10^4 版本, 测:
  S1 版本切换 (commit) 开销: 时延序列 + 里程碑分段统计 + 吞吐 (commits/s)
  S2 at-hash 解析代价 vs 版本深度 (O(1) 验证, 复用 nessie_timetravel_bench 的 v2 API)
  S3 存储开销: S3 对象数/字节 vs 版本数 (含 Iceberg metadata 膨胀观测)
负载表: tsg_bench.topo_versions_load (独立于主数据, main 分支 +10^4 commits)
输出: data/lakehouse/_bench_version_explosion.csv (每 500 commit flush, 可中断)
"""
import json
import random
import statistics
import time
import urllib.parse
import urllib.request

import boto3
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import In

from config import (ICEBERG_S3_PROPS, NESSIE_API_V2, NESSIE_ICEBERG_URI,
                    S3_ACCESS_KEY, S3_ENDPOINT, S3_SECRET_KEY)

NESSIE = NESSIE_API_V2
N_VERSIONS = 10000
MILESTONES = (100, 500, 1000, 2000, 5000, 10000)
DEPTHS = (10, 100, 1000, 5000, 9999)
OUT = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1\data\lakehouse\_bench_version_explosion.csv"

op = urllib.request.build_opener(urllib.request.ProxyHandler({}))
s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT,
                  aws_access_key_id=S3_ACCESS_KEY, aws_secret_access_key=S3_SECRET_KEY,
                  region_name="us-east-1")
catalog = load_catalog("sr1", **{
    "type": "rest", "uri": NESSIE_ICEBERG_URI,
    **ICEBERG_S3_PROPS,
    "s3.region": "us-east-1"})
BUCKET, _, _ = "sr1-lakehouse", "", ""
SCHEMA = pa.schema([pa.field("version_id", pa.int64()), pa.field("subject_id", pa.string()),
                    pa.field("predicate", pa.string()), pa.field("object_value", pa.string())])


def s3_stats(prefix):
    n, total = 0, 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for o in page.get("Contents", []):
            n += 1
            total += o["Size"]
    return n, total


def load_subjects():
    t = catalog.load_table("tsg.claims")
    a = t.scan(row_filter=In("predicate", ("cim:Breaker.closed",)),
               selected_fields=("subject_id",)).to_arrow()
    return sorted(set(a.column("subject_id").to_pylist()))


def main():
    global BUCKET
    subjects = load_subjects()
    ns, name = "tsg_bench", "topo_versions_load"
    try:
        catalog.create_namespace(ns)
    except Exception:
        pass
    try:
        catalog.drop_table(f"{ns}.{name}")
    except Exception:
        pass
    table = catalog.create_table(f"{ns}.{name}", schema=SCHEMA)
    BUCKET = table.location().split("//", 1)[1].split("/", 1)[0]
    prefix = table.location().split(BUCKET + "/", 1)[1]
    print(f"load table {ns}.{name} subjects={len(subjects)} prefix={prefix}", flush=True)

    random.seed(42)
    states = {s: "True" for s in subjects}
    f = open(OUT, "w", encoding="utf-8")
    f.write("stage,i,commit_ms,n_objects,bytes\n")
    commit_ms = []
    t_all = time.perf_counter()
    for v in range(1, N_VERSIONS + 1):
        for s in random.sample(subjects, random.randint(1, 3)):
            states[s] = "False" if states[s] == "True" else "True"
        data = pa.table({
            "version_id": pa.array([v] * len(subjects), pa.int64()),
            "subject_id": pa.array(subjects, pa.string()),
            "predicate": pa.array(["cim:Breaker.closed"] * len(subjects), pa.string()),
            "object_value": pa.array([states[s] for s in subjects], pa.string())},
            schema=SCHEMA)
        t0 = time.perf_counter()
        table.append(data)
        dt = (time.perf_counter() - t0) * 1000
        commit_ms.append(dt)
        f.write(f"commit,{v},{dt:.1f},,\n")
        if v % 500 == 0:
            f.flush()
        if v in MILESTONES:
            seg = commit_ms[(v // 2 if v >= 200 else 0):]
            n, total = s3_stats(prefix)
            f.write(f"milestone,{v},,{n},{total}\n")
            f.flush()
            print(f"[v={v:5d}] commit P50={statistics.median(commit_ms):6.1f}ms "
                  f"mean={statistics.mean(commit_ms):6.1f} 近段P50={statistics.median(seg):6.1f} "
                  f"吞吐={v / (time.perf_counter() - t_all):5.1f}/s "
                  f"S3 {n} obj / {total / 1048576:.1f}MB", flush=True)
    t_commit = time.perf_counter() - t_all

    # S2: at-hash 解析代价 vs 深度 (O(1) 验证)
    hashes = []
    tok = None
    while True:
        url = NESSIE + f"/trees/main/history?max-records=1000"
        if tok:
            url += "&page-token=" + urllib.parse.quote(tok, safe="")
        d = json.load(op.open(url, timeout=30))
        hashes += [e["commitMeta"]["hash"] for e in d.get("logEntries", [])]
        tok = d.get("token")
        if not tok:
            break
    print(f"history: {len(hashes)} commits (newest-first)", flush=True)
    print("== S2 at-hash 解析 vs 深度 ==", flush=True)
    for d in DEPTHS:
        if d > len(hashes):
            continue
        h = hashes[d - 1]
        ms = []
        for _ in range(10):
            t0 = time.perf_counter()
            json.load(op.open(NESSIE + f"/trees/main@{h}/entries?content=true", timeout=30))
            ms.append((time.perf_counter() - t0) * 1000)
        f.write(f"resolve,{d},,{min(ms):.1f},{max(ms):.1f}\n")
        print(f"depth={d:5d} resolve P50={statistics.median(ms):6.1f}ms max={max(ms):6.1f}ms", flush=True)
    f.close()

    ms = sorted(commit_ms)
    print("\n== S1 版本切换开销汇总 ==", flush=True)
    print(f"commits={len(ms)} 吞吐={len(ms) / t_commit:.2f} commits/s "
          f"P50={statistics.median(ms):.1f} P95={ms[int(len(ms) * .95)]:.1f} "
          f"P99={ms[int(len(ms) * .99)]:.1f} max={ms[-1]:.1f} (ms)", flush=True)
    print("== S3 存储开销 ==", flush=True)
    n, total = s3_stats(prefix)
    print(f"total {n} objects / {total / 1048576:.1f} MB, "
          f"每版本 +{n / N_VERSIONS:.1f} obj / {total / N_VERSIONS / 1024:.0f} KB", flush=True)
    print("VERSION EXPLOSION BENCH DONE", flush=True)


if __name__ == "__main__":
    main()
