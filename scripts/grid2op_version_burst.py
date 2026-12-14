# -*- coding: utf-8 -*-
"""Grid2Op 拓扑版本爆炸负载生成。

对 l2rpn_case14_sandbox 采样 K 个拓扑版本 (set_bus/switch_line), 每版本:
  - 56~76 行元件级状态 (object_type, sub_id, topo_bus, line_status, 功率标量)
  - 一次 Iceberg append -> 一个 snapshot (构成 10^3 级时序版本负载)
  - version_index 表追加 1 行版本元数据 (action, 发散重采样, 收敛耗时)

用法: python grid2op_version_burst.py [--versions 2000] [--seed 42]
"""
import argparse
import os
import sys
import time

import grid2op
from grid2op import make
from grid2op.Action import TopologyAction
from pyiceberg.catalog import load_catalog
import pyarrow as pa

from config import ICEBERG_S3_PROPS, NESSIE_ICEBERG_URI

CATALOG = dict(type="rest", uri=NESSIE_ICEBERG_URI,
               **{**ICEBERG_S3_PROPS,
                  "s3.region": "us-east-1"})

VERSION_SCHEMA = pa.schema([
    pa.field("version_id", pa.int64(), nullable=False),
    pa.field("ts", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("object_type", pa.string(), nullable=False),
    pa.field("object_local_id", pa.int32(), nullable=False),
    pa.field("object_name", pa.string(), nullable=False),
    pa.field("sub_id", pa.int32(), nullable=False),
    pa.field("topo_bus", pa.int8()),
    pa.field("line_connected", pa.bool_()),
    pa.field("p_mw", pa.float64()),
    pa.field("flow_ratio", pa.float64()),
    pa.field("seed", pa.int64(), nullable=False),
])

INDEX_SCHEMA = pa.schema([
    pa.field("version_id", pa.int64(), nullable=False),
    pa.field("ts", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("seed", pa.int64(), nullable=False),
    pa.field("action_str", pa.string(), nullable=False),
    pa.field("n_changed", pa.int32(), nullable=False),
    pa.field("converged", pa.bool_(), nullable=False),
    pa.field("sim_ms", pa.float64(), nullable=False),
    pa.field("total_gen_p", pa.float64()),
    pa.field("total_load_p", pa.float64()),
])


def build_rows(version_id, seed, obs, env):
    import datetime as _dt
    ts = obs.get_time_stamp()
    ts = ts.replace(tzinfo=_dt.timezone.utc) if ts.tzinfo is None else ts
    n_gen, n_load, n_line = len(env.name_gen), len(env.name_load), env.n_line
    off_load, off_lor = n_gen, n_gen + n_load
    rows = []
    groups = [
        ("gen", list(env.name_gen), env.gen_to_subid, obs.prod_p, None, 0),
        ("load", list(env.name_load), env.load_to_subid, obs.load_p, None, off_load),
        ("line_or", list(env.name_line), env.line_or_to_subid, obs.p_or, obs.rho, off_lor),
    ]
    for gtype, names, to_sub, pvec, fvec, goff in groups:
        for i, nm in enumerate(names):
            is_line = gtype == "line_or"
            rows.append((version_id, ts, gtype, i, str(nm), int(to_sub[i]),
                         int(obs.topo_vect[goff + i]), bool(obs.line_status[i]) if is_line else True,
                         float(pvec[i]), float(fvec[i]) if fvec is not None else None, seed))
    off_lex = off_lor + n_line
    for i, nm in enumerate(env.name_line):
        rows.append((version_id, ts, "line_ex", i, str(nm), int(env.line_ex_to_subid[i]),
                     int(obs.topo_vect[off_lex + i]), bool(obs.line_status[i]),
                     None, None, seed))
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--versions", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    env = make("l2rpn_case14_sandbox", action_class=TopologyAction,
               test=False if os.environ.get("G2O_NO_TEST") else False)
    cat = load_catalog("sr1", **CATALOG)
    try:
        cat.create_namespace("grid2op")
    except Exception:
        pass
    try:
        vt = cat.load_table("grid2op.topology_versions")
        it = cat.load_table("grid2op.version_index")
    except Exception:
        vt = cat.create_table("grid2op.topology_versions", schema=VERSION_SCHEMA)
        it = cat.create_table("grid2op.version_index", schema=INDEX_SCHEMA)
    next_vid = it.scan().to_arrow()["version_id"].to_pylist()
    vid0 = (max(next_vid) + 1) if next_vid else 0

    n_ok, n_resample, t0 = 0, 0, time.time()
    while n_ok < args.versions:
        vid = vid0 + n_ok
        seed = args.seed + vid * 977 + n_resample
        env.seed(seed)
        obs = env.reset()
        t_arg = time.time()
        act = env.action_space.sample()
        try:
            obs, _, done, info = env.step(act)
            ok = (not done) and (not info.get("is_divergence", False))
        except Exception:
            ok = False
        sim_ms = (time.time() - t_arg) * 1000
        if not ok:
            n_resample += 1
            continue
        rows = build_rows(vid, seed, obs, env)
        vt.append(pa.Table.from_pylist(
            [dict(zip(VERSION_SCHEMA.names, r)) for r in rows], schema=VERSION_SCHEMA))
        it.append(pa.Table.from_pylist([{
            "version_id": vid, "ts": rows[0][1], "seed": seed,
            "action_str": str(act)[:200], "n_changed": int((act.to_vect() != 0).sum()),
            "converged": True, "sim_ms": sim_ms,
            "total_gen_p": float(obs.prod_p.sum()), "total_load_p": float(obs.load_p.sum()),
        }], schema=INDEX_SCHEMA))
        n_ok += 1
        if n_ok % 100 == 0 or n_ok == args.versions:
            print(f"versions {n_ok}/{args.versions} resamples={n_resample} "
                  f"elapsed={time.time()-t0:.0f}s", flush=True)
    print(f"DONE versions={n_ok} resamples={n_resample} elapsed={time.time()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
    sys.exit(0)
