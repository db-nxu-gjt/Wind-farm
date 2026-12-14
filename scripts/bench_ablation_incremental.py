# -*- coding: utf-8 -*-
"""步骤 4 消融补全: "无增量索引" 独立维度 (§4.2 消融行三项之二, 此前仅"无预物化/全量重算"有覆盖)。

增量索引 (tsg.topo_index, 每版本 1 行, 版本切换仅 append 受影响行) vs 无增量索引 (版本切换后
无索引可用, 只能对全历史重算):
  A. 10^3 规模 (iceberg.tsg.claims, grid2op Breaker.closed v0-2019, 115,140 行, compaction 后干净布局):
     - full_rebuild: WHERE predicate='cim:Breaker.closed' AND topo_version < N GROUP BY → 输入 O(N×57)
     - delta_read:   同过滤 topo_version = N-1 → 增量维护输入 O(57) (delta 即新版本声明)
     - index_query:  SELECT ... FROM iceberg.tsg.topo_index WHERE topo_version < N → 索引行数 O(N) 但
                     预聚合小表 (2,020 行) 免 1.58M 行 claims 扫描
     行集校验: rebuild == index (逐版本 n_claims/n_closed); delta 行 == index 对应行
  B. 10^4 规模 (iceberg.tsg_bench.topo_versions_load, 20 subject × 10^4 版本 = 20 万行, 10k 快照小文件):
     - 全量重算 1 次 (预期被 Iceberg 元数据规划主导; 先导实测 count(*) = 272s)
     - 增量 delta 1 次 (version_id = 10000, 判定是否同为规划主导)
     增量维护 commit 代价引用步骤 3 已测值 (58.6→210.4ms P50), 不重测。
口径: elapsed_ms = Trino stats.elapsedTimeMillis (端到端, 与 J 系列基准同口径); wall = wallTimeMillis
      (split 累计) 仅记录。3 次取中位。
用法: python bench_ablation_incremental.py --section claims | load | all
产物: data/lakehouse/_bench_ablation_incremental.csv
"""
import argparse
import csv
import json
import os
import statistics
import time
import urllib.request

from config import TRINO_STATEMENT_URL

SERVER = TRINO_STATEMENT_URL
LAKE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "lakehouse")
OUT = os.path.join(LAKE, "_bench_ablation_incremental.csv")
NS = [100, 500, 1000, 2019]

REB = ("SELECT topo_version, count(*) AS n_claims, sum(CASE WHEN object_value = 'True' THEN 1 ELSE 0 END) AS n_closed "
       "FROM iceberg.tsg.claims WHERE predicate = 'cim:Breaker.closed' AND topo_version < {N} "
       "GROUP BY topo_version ORDER BY topo_version")
DELTA = ("SELECT topo_version, count(*) AS n_claims, sum(CASE WHEN object_value = 'True' THEN 1 ELSE 0 END) AS n_closed "
         "FROM iceberg.tsg.claims WHERE predicate = 'cim:Breaker.closed' AND topo_version = {V} "
         "GROUP BY topo_version ORDER BY topo_version")
IDX = ("SELECT topo_version, n_claims, n_closed FROM iceberg.tsg.topo_index WHERE topo_version < {N} "
       "ORDER BY topo_version")
B_REB = ("SELECT version_id, count(*) AS n_claims, sum(CASE WHEN object_value = 'True' THEN 1 ELSE 0 END) AS n_closed "
         "FROM iceberg.tsg_bench.topo_versions_load GROUP BY version_id ORDER BY version_id")
B_DELTA = ("SELECT version_id, count(*) AS n_claims, sum(CASE WHEN object_value = 'True' THEN 1 ELSE 0 END) AS n_closed "
           "FROM iceberg.tsg_bench.topo_versions_load WHERE version_id = 10000 GROUP BY version_id ORDER BY version_id")


def run(sql, timeout=900):
    op = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    req = urllib.request.Request(SERVER, data=sql.encode(),
                                 headers={"X-Trino-User": "sr1", "Content-Type": "text/plain"})
    data = []
    while True:
        d = json.load(op.open(req, timeout=timeout))
        if d.get("error"):
            raise RuntimeError(d["error"]["message"])
        data.extend(d.get("data", []))
        uri = d.get("nextUri")
        if not uri:
            break
        time.sleep(0.05)  # 防紧轮询空转 (bench_era5_alignment 教训)
        req = urllib.request.Request(uri, headers={"X-Trino-User": "sr1"})
    st = d.get("stats", {})
    return data, st.get("elapsedTimeMillis"), st.get("wallTimeMillis")


def med3(fn):
    els, walls, last = [], [], None
    for _ in range(3):
        last, el, wl = fn()
        els.append(el)
        walls.append(wl)
    return statistics.median(els), statistics.median(walls), last


def as_map(rows):
    return {int(r[0]): (int(r[1]), int(r[2])) for r in rows}


def section_claims():
    out = []
    print(f"{'N':<6}{'全量重算ms':>11}{'delta读ms':>10}{'索引点查ms':>11}{'重算/索引':>10}{'行集':>6}", flush=True)
    for n in NS:
        rb_el, rb_wl, rb = med3(lambda: run(REB.format(N=n)))
        dl_el, dl_wl, dl = med3(lambda: run(DELTA.format(V=n - 1)))
        ix_el, ix_wl, ix = med3(lambda: run(IDX.format(N=n)))
        ok = "OK" if as_map(rb) == as_map(ix) and as_map(dl).get(n - 1) == as_map(ix).get(n - 1) else "MISMATCH"
        out.append(dict(n_versions=n, full_rebuild_ms=rb_el, full_rebuild_wall=rb_wl,
                        delta_read_ms=dl_el, delta_read_wall=dl_wl,
                        index_query_ms=ix_el, index_query_wall=ix_wl,
                        ratio_rebuild_vs_index=round(rb_el / ix_el, 2), rowset_ok=ok))
        print(f"{n:<6}{rb_el:>11.0f}{dl_el:>10.0f}{ix_el:>11.0f}{rb_el/ix_el:>10.1f}{ok:>6}", flush=True)
    return out


def section_load():
    t0 = time.perf_counter()
    rb, rb_el, rb_wl = run(B_REB)
    print(f"10^4 全量重算: elapsed={rb_el}ms wall={rb_wl}ms rows={len(rb)} (墙钟 {time.perf_counter()-t0:.0f}s)", flush=True)
    t0 = time.perf_counter()
    dl, dl_el, dl_wl = run(B_DELTA)
    print(f"10^4 增量 delta (version_id=10000): elapsed={dl_el}ms wall={dl_wl}ms rows={len(dl)} "
          f"(墙钟 {time.perf_counter()-t0:.0f}s)", flush=True)
    ok = as_map(dl).get(10000) == as_map(rb).get(10000)
    print(f"行集一致性: {'OK' if ok else 'MISMATCH'}; 末版本行: {as_map(rb).get(10000)}", flush=True)
    return [dict(n_versions=10000, variant="full_rebuild", elapsed_ms=rb_el, wall_ms=rb_wl,
                 note="20 万行/10k 快照小文件, 元数据规划主导 (先导 count(*)=272s)"),
            dict(n_versions=10000, variant="delta_read", elapsed_ms=dl_el, wall_ms=dl_wl,
                 note="version_id=10000 单版本 20 行"),
            dict(n_versions=10000, variant="incremental_commit_ref", elapsed_ms=None, wall_ms=None,
                 note="步骤3 已测: 每版本 append commit P50 58.6ms@100 → 210.4ms@10k (不重测)")]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--section", choices=["claims", "load", "all"], default="all")
    args = ap.parse_args()

    rows_a = section_claims() if args.section in ("claims", "all") else None
    rows_b = section_load() if args.section in ("load", "all") else None

    if args.section == "claims":  # load 段单独跑, 避免覆盖 CSV
        with open(OUT, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["# claims scale (10^3, 三次中位)"])
            w.writerow(list(rows_a[0].keys()))
            w.writerows([list(r.values()) for r in rows_a])
        print(f"\nCLAIMS SECTION DONE → {OUT}", flush=True)
        return

    # load 段 (或 all): 读取既有 claims 段合并
    if os.path.exists(OUT) and rows_a is None:
        with open(OUT, encoding="utf-8") as f:
            rd = list(csv.reader(f))
        hdr_idx = next(i for i, r in enumerate(rd) if r and r[0].startswith("n_versions"))
        rows_a = [dict(zip(rd[hdr_idx], r)) for r in rd[hdr_idx + 1:] if r]
    with open(OUT, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["# claims scale (10^3, 三次中位)"])
        w.writerow(list(rows_a[0].keys()))
        w.writerows([list(r.values()) for r in rows_a])
        w.writerow([])
        w.writerow(["# load scale (10^4)"])
        w.writerow(list(rows_b[0].keys()))
        w.writerows([list(r.values()) for r in rows_b])
    print(f"\nABLATION INCREMENTAL DONE → {OUT}", flush=True)


if __name__ == "__main__":
    main()
