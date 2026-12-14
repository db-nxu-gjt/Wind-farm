# -*- coding: utf-8 -*-
"""Nessie commit-hash time-travel 查询基准。

对 main 分支历史均匀抽样 N 个 hash, 在每个 hash 处:
  1) resolve : Nessie at-hash 解析表内容 -> metadataLocation   (版本查找代价)
  2) meta    : 下载该 Iceberg metadata.json                    (元数据获取代价)
  3) scan    : StaticTable 全表扫描 -> 行数                    (历史数据读取代价)
另测 ref 操作: 在旧 hash 上 create ref / list / delete。

输出: data/lakehouse/_bench_nessie_timetravel.csv + 控制台汇总
"""
import boto3
import json
import statistics as st
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

from pyiceberg.catalog import load_catalog
from pyiceberg.table import StaticTable

from config import (ICEBERG_S3_PROPS, NESSIE_API_V2, NESSIE_ICEBERG_URI,
                    S3_ACCESS_KEY, S3_ENDPOINT, S3_SECRET_KEY)

NESSIE = NESSIE_API_V2
TABLE_KEY = "grid2op.topology_versions"
BUCKET, PREFIX_ROOT = "sr1-lakehouse", "grid2op/"
OUT = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1\data\lakehouse\_bench_nessie_timetravel.csv"

op = urllib.request.build_opener(urllib.request.ProxyHandler({}))
s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT,
                  aws_access_key_id=S3_ACCESS_KEY, aws_secret_access_key=S3_SECRET_KEY,
                  region_name="us-east-1")
cat = load_catalog("sr1", **{
    "type": "rest", "uri": NESSIE_ICEBERG_URI,
    **ICEBERG_S3_PROPS,
    "s3.region": "us-east-1"})
CAT_IO = cat.load_table(TABLE_KEY).io  # 带 S3 凭据的 FileIO


def nessie(url, timeout=30):
    return json.load(op.open(url, timeout=timeout))


def history_all():
    hashes, tok = [], None
    while True:
        url = NESSIE + "/trees/main/history"
        if tok:
            url += "?page-token=" + urllib.parse.quote(tok, safe="")
        try:
            d = nessie(url)
        except urllib.error.HTTPError as e:
            if e.code == 404 and hashes:
                break
            raise
        hashes += [e["commitMeta"]["hash"] for e in d.get("logEntries", [])]
        tok = d.get("token")
        if not tok:
            return hashes


def table_meta_at(ref_expr):
    """ref_expr: main 或 main@hash -> (resolve_ms, meta_ms, metadata_body)"""
    t0 = time.perf_counter()
    d = nessie(f"{NESSIE}/trees/{ref_expr}/entries?content=true")
    hit = None
    for e in d.get("entries", []):
        if e.get("type") == "ICEBERG_TABLE" and \
                "topology_versions" in str(e.get("name", {}).get("elements", [])):
            hit = e["content"]
            break
    t1 = time.perf_counter()
    if hit is None:
        raise LookupError(f"table {TABLE_KEY} not present at ref {ref_expr[:20]}")
    loc = hit["metadataLocation"]
    key = loc.split(BUCKET + "/", 1)[1]
    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    t2 = time.perf_counter()
    return (t1 - t0) * 1000, (t2 - t1) * 1000, body


def scan_local_metadata(body):
    with tempfile.NamedTemporaryFile("wb", suffix=".metadata.json", delete=False) as f:
        f.write(body)
        path = f.name
    st_ = StaticTable.from_metadata(path)
    st_.io = CAT_IO  # 注入带凭据的 FileIO
    t0 = time.perf_counter()
    n = st_.scan().to_arrow().num_rows
    return (time.perf_counter() - t0) * 1000, n


def main():
    hashes = history_all()
    print(f"history commits: {len(hashes)}")
    n_sample = 40
    step = max(1, len(hashes) // n_sample)
    sample = hashes[::step][:n_sample]

    rows = []
    head_head = None
    for i, h in enumerate(sample):
        try:
            r_ms, m_ms, body = table_meta_at(f"main@{h}")
            s_ms, n = scan_local_metadata(body)
        except (LookupError, Exception) as ex:
            if isinstance(ex, LookupError) and "not present" in str(ex):
                rows.append((h[:10], i * step, -1.0, -1.0, -1.0, "no-table"))
                print(f"{i:3d} hash={h[:8]} (表尚不存在, 跳过)", flush=True)
                continue
            raise
        rows.append((h[:10], i * step, round(r_ms, 1), round(m_ms, 1), round(s_ms, 1), n))
        print(f"{i:3d} hash={h[:8]} resolve={r_ms:6.1f}ms meta={m_ms:6.1f}ms "
              f"scan={s_ms:7.1f}ms rows={n}", flush=True)

    # HEAD 对照
    r_ms, m_ms, body = table_meta_at("main")
    s_ms, n = scan_local_metadata(body)
    print(f"HEAD resolve={r_ms:.1f}ms meta={m_ms:.1f}ms scan={s_ms:.1f}ms rows={n}")
    head_head = (r_ms, m_ms, s_ms, n)

    # ref 操作代价: 在 3 个旧 hash 上 create/list/delete
    ref_ms = []
    for h in sample[:3]:
        name = f"bench_tt_{h[:8]}"
        t0 = time.perf_counter()
        req = urllib.request.Request(
            NESSIE + f"/trees/{name}",
            data=json.dumps({"type": "ICEBERG_TABLE", "name": name,
                             "hash": h, "metadataLocation": ""}).encode(),
            headers={"Content-Type": "application/json"}, method="POST")
        try:
            op.open(req, timeout=15)
        except Exception:
            pass
        t1 = time.perf_counter()
        nessie(NESSIE + f"/trees/{name}/entries")
        t2 = time.perf_counter()
        dreq = urllib.request.Request(NESSIE + f"/trees/{name}", method="DELETE")
        try:
            op.open(dreq, timeout=15)
        except Exception:
            pass
        t3 = time.perf_counter()
        ref_ms.append(((t1 - t0) * 1000, (t2 - t1) * 1000, (t3 - t0) * 1000))
        print(f"ref {name}: create={(t1-t0)*1000:.1f}ms list={(t2-t1)*1000:.1f}ms "
              f"create+list+del={(t3-t0)*1000:.1f}ms")

    ok = [r for r in rows if r[4] >= 0]
    print("\n== 汇总 ==")
    print(f"samples={len(rows)} scan_ok={len(ok)}")
    for label, col in [("resolve", 2), ("meta", 3), ("scan", 4)]:
        v = [r[col] for r in ok]
        print(f"{label:8s} mean={st.mean(v):7.1f}ms p50={st.median(v):7.1f} p95={sorted(v)[int(len(v)*0.95)]:7.1f} max={max(v):7.1f}")
    print(f"HEAD     resolve={head_head[0]:.1f} meta={head_head[1]:.1f} scan={head_head[2]:.1f} rows={head_head[3]}")

    with open(OUT, "w", encoding="utf-8") as f:
        f.write("hash,commit_idx,resolve_ms,meta_ms,scan_ms,rows\n")
        for r in rows:
            f.write(",".join(map(str, r)) + "\n")
    print("saved:", OUT)


if __name__ == "__main__":
    main()
