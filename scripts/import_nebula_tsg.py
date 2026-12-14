# -*- coding: utf-8 -*-
"""TSG → NebulaGraph 分布式集群导入 (v3.8.0, 1 metad + 3 storaged 分片 + 1 graphd)。

建库: space tsg(partition_num=10, replica_factor=1, vid_type=FIXED_STRING(32));
      Entity VID=entity_id, Claim VID=str(claim_id) (与 Neo4j 基线同构同源 parquet)
导入: 多线程批量 nGQL INSERT (BATCH 行/语句, 8 线程独立 session)
索引: Entity(entity_id) + Claim(predicate, topo_version) 复合 (P7/P8 MATCH 聚合必需)
幂等: --drop 重置重建; 默认空间存在且行数一致则跳过导入
用法: python import_nebula_tsg.py [--drop]
"""
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import pyarrow as pa
import pyarrow.parquet as pq

BASE = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1"
TSG = os.path.join(BASE, "data", "lakehouse", "tsg")
HOST, PORT, USER, PWD = "127.0.0.1", 9669, "root", "nebula"
BATCH, THREADS = 1000, 8

DASHERS = '"storaged0":9779,"storaged1":9779,"storaged2":9779'


def ng_escape(v):
    """字符串 → nGQL 转义字面量"""
    return '"' + v.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n") + '"'


def ng_val(v, kind):
    if v is None or (isinstance(v, float) and v != v):
        return "NULL"
    if kind in ("int", "int64"):
        return str(int(v))
    if kind in ("float", "double"):
        f = float(v)
        return str(int(f)) if f.is_integer() else repr(f)
    if kind in ("bool", "boolean"):
        return "true" if v else "false"
    return ng_escape(str(v))


def col_type(dtype):
    import pyarrow as pa
    if pa.types.is_timestamp(dtype) or pa.types.is_large_string(dtype) or pa.types.is_string(dtype):
        return "string", "string"
    if pa.types.is_integer(dtype):
        return "int64", "int"
    if pa.types.is_floating(dtype):
        return "double", "float"
    if pa.types.is_boolean(dtype):
        return "bool", "bool"
    return "string", "string"


def col_values(table, col):
    """列 → python 值列表; timestamp 存 naive UTC 字符串 (tz-aware str() 的
    '+00:00' 后缀会污染存储与字典序字面量, 与 Neo4j 基线 ISO 形对齐)"""
    import pyarrow as pa
    c = table.column(col)
    if pa.types.is_timestamp(c.type):
        return [None if v is None else v.strftime("%Y-%m-%d %H:%M:%S") for v in c.to_pylist()]
    return c.to_pylist()


class Nebula:
    def __init__(self):
        from nebula3.gclient.net import ConnectionPool
        from nebula3.Config import Config
        cfg = Config()
        cfg.max_connection_pool_size = 20
        cfg.timeout_ms = 600_000
        self.pool = ConnectionPool()
        assert self.pool.init([(HOST, PORT)], cfg), "连接池初始化失败"

    def run(self, session, nql, retries=0, wait=5):
        r = session.execute(nql)
        if not r.is_succeeded():
            if retries and ("SpaceNotFound" in r.error_msg() or "Existed" not in r.error_msg()
                            and "Invalid" not in r.error_msg()):
                time.sleep(wait)
                return self.run(session, nql, retries - 1, wait)
            raise RuntimeError(f"nGQL 失败: {nql[:200]}... → {r.error_msg()}")
        return r

    def init_schema(self, session, drop=False):
        if drop:
            self.run(session, "DROP SPACE IF EXISTS tsg")
            time.sleep(30)  # DROP 异步清理: 同名 space 立即重建会与 storaged 旧数据清理竞态,
            # 导致 REBUILD TAG INDEX job 在未就绪的 storaged 上 FAILED
        r = self.run(session, "CREATE SPACE IF NOT EXISTS tsg"
                              "(partition_num=10, replica_factor=1, vid_type=FIXED_STRING(32))")
        time.sleep(6)  # 等待心跳分发 space
        for _ in range(5):
            if session.execute("USE tsg").is_succeeded():
                break
            time.sleep(5)
        else:
            raise RuntimeError("USE tsg 重试失败")

        ent = pq.read_table(os.path.join(TSG, "entities.parquet"))
        clm = pq.read_table(os.path.join(TSG, "claims.parquet"))
        aln = pq.read_table(os.path.join(TSG, "allen_relations.parquet"))
        ent_cols = {c: col_type(ent.schema.field(c).type) for c in ent.column_names}
        clm_cols = {c: col_type(clm.schema.field(c).type) for c in clm.column_names}
        aln_extra = {c: col_type(aln.schema.field(c).type)
                     for c in aln.column_names if c not in ("left_claim_id", "right_claim_id")}
        for tag, cols in (("Entity", ent_cols), ("Claim", clm_cols)):
            if not session.execute(f"DESCRIBE TAG {tag}").is_succeeded():
                fields = ", ".join(f"{c} {t}" for c, (t, _) in cols.items())
                self.run(session, f"CREATE TAG IF NOT EXISTS {tag}({fields})")
        if not session.execute("DESCRIBE EDGE HAS_CLAIM").is_succeeded():
            self.run(session, "CREATE EDGE IF NOT EXISTS HAS_CLAIM()")
        if not session.execute("DESCRIBE EDGE ALLEN").is_succeeded():
            fields = ", ".join(f"{c} {t}" for c, (t, _) in aln_extra.items()) or "dummy int"
            self.run(session, f"CREATE EDGE IF NOT EXISTS ALLEN({fields})")
        time.sleep(4)
        for idx, defn in (("entity_id_idx", "CREATE TAG INDEX IF NOT EXISTS entity_id_idx "
                                                  f"ON Entity(entity_id({64}))"),
                          ("claim_pt_idx", "CREATE TAG INDEX IF NOT EXISTS claim_pt_idx "
                                           "ON Claim(predicate(32), topo_version)")):
            self.run(session, defn)
            for attempt in range(5):  # FAILED 多为 drop/create 周期竞态, 重发重建
                self.run(session, f"REBUILD TAG INDEX {idx}", retries=6, wait=5)
                if self.index_finished(session, idx):
                    break
                time.sleep(10)  # 等 storaged schema 心跳追上再重发
                print(f"  索引 {idx} rebuild 异常, 重试 ({attempt + 1}/5)", flush=True)
            else:
                raise RuntimeError(f"索引 {idx} rebuild 反复失败")
        return ent.num_rows, clm.num_rows, aln.num_rows, dict(aln_extra), dict(ent_cols), dict(clm_cols)

    def index_finished(self, session, idx, max_wait=300):
        """轮询单个索引 rebuild 到终态; FAILED→False(触发重发), 超时→False"""
        t0 = time.time()
        while time.time() - t0 < max_wait:
            r = self.run(session, "SHOW TAG INDEX STATUS")
            rows = list(r)
            keys = [k.lower() for k in r.keys()]  # 3.8 列名: Name / Index Status
            i_name = next((i for i, k in enumerate(keys) if k in ("name", "index name")), None)
            i_st = next((i for i, k in enumerate(keys) if "status" in k), None)
            if i_st is None or not rows:
                time.sleep(3)
                continue
            for rec in rows:
                cells = list(rec)
                if i_name is not None and str(cells[i_name].as_string()) == idx:
                    st = str(cells[i_st].as_string()).upper()
                    if st in ("FINISHED", "SUCCESS", "SUCCEEDED"):
                        return True
                    if st == "FAILED":
                        return False  # 终态失败 → 触发重发
                    break  # RUNNING 等中间态 → 继续轮询
            time.sleep(3)  # 尚未出现在状态表 → 等注册
        return False

    def import_data(self, pool, ent_rows, clm_rows, aln_rows, aln_extra, ent_cols, clm_cols):
        stmts = []
        # Entity 顶点 (59 行一条)
        ev = []
        for row in zip(*[col_values(ent_rows["table"], c) for c in ent_cols]):
            vid = ng_escape(str(row[list(ent_cols).index("entity_id")]))
            ev.append(f'{vid}:({",".join(ng_val(v, ent_cols[c][1]) for c, v in zip(ent_cols, row))})')
        stmts.append(f'INSERT VERTEX Entity({",".join(ent_cols)}) VALUES {",".join(ev)}')

        # Claim 顶点批
        kinds = [clm_cols[c][1] for c in clm_cols]
        it = zip(*[col_values(clm_rows["table"], c) for c in clm_cols])
        buf = []
        for row in it:
            vid = ng_escape(str(row[list(clm_cols).index("claim_id")]))
            buf.append(f'{vid}:({",".join(ng_val(v, k) for v, k in zip(row, kinds))})')
            if len(buf) >= BATCH:
                stmts.append(f'INSERT VERTEX Claim({",".join(clm_cols)}) VALUES {",".join(buf)}')
                buf = []
        if buf:
            stmts.append(f'INSERT VERTEX Claim({",".join(clm_cols)}) VALUES {",".join(buf)}')

        # HAS_CLAIM 边批 (vid: claim_id → subject)
        subj = [ng_escape(s) for s in col_values(clm_rows["table"], "subject_id")]
        cids = [ng_escape(str(c)) for c in col_values(clm_rows["table"], "claim_id")]
        buf = [f"{s}->{c}:()" for s, c in zip(subj, cids)]
        for i in range(0, len(buf), BATCH):
            stmts.append(f'INSERT EDGE HAS_CLAIM() VALUES {",".join(buf[i:i + BATCH])}')

        # ALLEN 边批
        lft = [ng_escape(str(v)) for v in col_values(aln_rows["table"], "left_claim_id")]
        rgt = [ng_escape(str(v)) for v in col_values(aln_rows["table"], "right_claim_id")]
        aks = [aln_extra[c][1] for c in aln_extra]
        ait = zip(*[col_values(aln_rows["table"], c) for c in aln_extra])
        buf = [f"{l}->{r_}:({','.join(ng_val(v, k) for v, k in zip(rest, aks))})"
               for l, r_, rest in zip(lft, rgt, ait)]
        for i in range(0, len(buf), BATCH):
            stmts.append(f'INSERT EDGE ALLEN({",".join(aln_extra)}) VALUES {",".join(buf[i:i + BATCH])}')

        print(f"待执行语句 {len(stmts)} 条, {THREADS} 线程...", flush=True)
        fail, done = [], [0]
        lock = threading.Lock()

        def work(chunk):
            s = pool.get_session(USER, PWD)
            try:
                self.run(s, "USE tsg")
                for st in chunk:
                    r = s.execute(st)
                    if not r.is_succeeded():
                        fail.append(r.error_msg()[:200])
                        continue
                    with lock:
                        done[0] += 1
                        if done[0] % 200 == 0:
                            print(f"  {done[0]}/{len(stmts)} 批...", flush=True)
            finally:
                s.release()

        chunks = [stmts[i::THREADS] for i in range(THREADS)]
        with ThreadPoolExecutor(THREADS) as ex:
            list(ex.map(work, chunks))
        if fail:
            raise RuntimeError(f"导入失败 {len(fail)} 批, 首个: {fail[0]}")
        print(f"导入完成: {len(stmts)} 条语句全部成功", flush=True)

    def verify(self, session, expect):
        self.run(session, "SUBMIT JOB STATS")
        time.sleep(6)
        r = self.run(session, "SHOW STATS")
        got = {}
        for rec in r:
            cells = list(rec)
            got[str(cells[1].as_string())] = cells[2].as_int()
        v, e = got.get("Claim", 0), got.get("HAS_CLAIM", 0)
        print(f"SHOW STATS: Claim 顶点 {v} (期望 {expect[0]}), HAS_CLAIM 边 {e} (期望 {expect[1]})", flush=True)
        return v == expect[0] and e == expect[1]


def main():
    drop = "--drop" in sys.argv
    nb = Nebula()
    s = nb.pool.get_session(USER, PWD)
    try:
        exists = s.execute("DESCRIBE SPACE tsg").is_succeeded()
        if exists and not drop:
            for _ in range(5):
                if s.execute("USE tsg").is_succeeded():
                    break
                time.sleep(5)
            s.execute("SUBMIT JOB STATS")
            time.sleep(8)
            got = {}
            for rec in s.execute("SHOW STATS"):
                cells = list(rec)
                got[str(cells[1].as_string())] = cells[2].as_int()
            if got.get("Claim", 0) > 0:
                print(f"space 已存在且含数据 (Claim {got.get('Claim', 0)}), 幂等跳过 (如需重灌: --drop)",
                      flush=True)
                return
            print("space 已存在但无数据, 续导...", flush=True)
        ent_rows = {"table": pq.read_table(os.path.join(TSG, "entities.parquet"))}
        clm_rows = {"table": pq.read_table(os.path.join(TSG, "claims.parquet"))}
        aln_rows = {"table": pq.read_table(os.path.join(TSG, "allen_relations.parquet"))}
        ent_n, clm_n, aln_n, aln_extra, ent_cols, clm_cols = nb.init_schema(s, drop=drop)
        print(f"schema 就绪: entities {ent_n} / claims {clm_n} / allen {aln_n}", flush=True)
        assert set(clm_rows["table"].column("subject_id").to_pylist()) <= \
               set(ent_rows["table"].column("entity_id").to_pylist()), "悬空主体 (应已修复)"
        t0 = time.time()
        nb.import_data(nb.pool, ent_rows, clm_rows, aln_rows, aln_extra, ent_cols, clm_cols)
        print(f"导入耗时 {time.time() - t0:.0f}s", flush=True)
        ok = nb.verify(s, (clm_n, clm_n))
        print("VERIFY OK" if ok else "VERIFY MISMATCH", flush=True)
    finally:
        s.release()
        nb.pool.close()


if __name__ == "__main__":
    main()
