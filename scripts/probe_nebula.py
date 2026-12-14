# -*- coding: utf-8 -*-
"""NebulaGraph 集群健康探测 + 基准语法假设验证 (3 顶点/2 边小数据)。

验证项: storaged 注册/ONLINE、space/vid、NULL 属性插入、GO $$.Tag 过滤、
        MATCH+OPTIONAL MATCH (证据包 LEFT JOIN 语义)、MATCH 聚合+CASE WHEN (topo 场景)。
探针数据落 space probe (独立于 tsg, 验证后 DROP)。
"""
import time

from import_nebula_tsg import Nebula, USER, PWD


def check(label, cond, detail=""):
    print(f"  {'OK ' if cond else 'FAIL'} {label} {detail}", flush=True)
    if not cond:
        raise AssertionError(label)


def main():
    nb = Nebula()
    s = nb.pool.get_session(USER, PWD)
    try:
        # 1) storaged 注册与在线
        s.execute(f'ADD HOSTS "storaged0":9779,"storaged1":9779,"storaged2":9779')
        r = s.execute("SHOW HOSTS")
        ok = r.is_succeeded()
        check("SHOW HOSTS", ok, r.error_msg() if not ok else "")
        if ok:
            i_status = [k.lower() for k in r.keys()].index("status")
            n_online = sum(1 for rec in r if list(rec)[i_status].is_string()
                           and str(list(rec)[i_status].as_string()) == "ONLINE")
            check("storaged ONLINE 数 = 3", n_online == 3, f"got {n_online}")

        # 2) space + schema
        s.execute("DROP SPACE IF EXISTS probe")
        time.sleep(4)
        s.execute("CREATE SPACE probe(partition_num=3, replica_factor=1, vid_type=FIXED_STRING(32))")
        time.sleep(6)
        for attempt in range(6):
            if s.execute("USE probe").is_succeeded():
                break
            time.sleep(4)
        check("USE probe", s.execute("USE probe").is_succeeded())
        s.execute("CREATE TAG IF NOT EXISTS T(a int64, b string, c double)")
        s.execute("CREATE EDGE IF NOT EXISTS E(rel string)")
        for _ in range(10):  # schema 随心跳下发 (默认 10s), 轮询到 DESCRIBE 可用
            if s.execute("DESCRIBE TAG T").is_succeeded() and \
               s.execute("DESCRIBE EDGE E").is_succeeded():
                break
            time.sleep(3)
        check("schema 同步 (DESCRIBE TAG)", s.execute("DESCRIBE TAG T").is_succeeded())

        # 3) NULL 属性 + 多行 INSERT (schema 到 storaged 随心跳 ~10s, DESCRIBE 只证 metad)
        def ins(nql, tries=15, wait=3):
            for _ in range(tries):
                rr = s.execute(nql)
                if rr.is_succeeded() or not any(m in rr.error_msg() for m in
                                                ("No schema found", "Tag not found",
                                                 "Edge not found", "SpaceNotFound")):
                    return rr
                time.sleep(wait)
            return rr

        r = ins('INSERT VERTEX T(a, b, c) VALUES "v1":(1, "x", 1.5), "v2":(NULL, NULL, NULL), "v3":(3, "z", NULL)')
        check("INSERT 含 NULL", r.is_succeeded(), r.error_msg())
        r = ins('INSERT EDGE E(rel) VALUES "v1"->"v2":("meets"), "v1"->"v3":("other")')
        check("INSERT EDGE", r.is_succeeded(), r.error_msg())
        r = ins('INSERT EDGE E(rel) VALUES "v2"->"v1":("meets"), "v3"->"v1":("other")')
        check("INSERT EDGE 反向出边", r.is_succeeded(), r.error_msg())
        time.sleep(2)

        # 4) GO + $$.Tag 过滤 (scan 场景形态)
        r = s.execute('GO FROM "v1" OVER E WHERE $$.T.a >= 1 AND $$.T.b != "" '
                      'YIELD $$.T.a AS a, $$.T.b AS b | ORDER BY $-.a | LIMIT 10')
        rows = list(r) if r.is_succeeded() else []
        check("GO 过滤/pipe", r.is_succeeded() and len(rows) == 1, r.error_msg() or f"rows={len(rows)}")

        # 5) 证据包组合形态 (nGQL 的 OPTIONAL MATCH 不支持 WHERE, 无法单语句表达
        #    Cypher 条件 LEFT JOIN → 应用层两段式; 此处验证两种 GO 形态)
        #    5a pipe: 基础出边 dst 作为起点续 GO + 边属性 IN 过滤
        r = s.execute('GO FROM "v1" OVER E YIELD dst(edge) AS cid | '
                      'GO FROM $-.cid OVER E WHERE E.rel IN ["meets","overlaps","before"] '
                      'YIELD src(edge) AS s, E.rel AS rel')
        rows = list(r) if r.is_succeeded() else []
        rels = sorted(str(list(row)[1].as_string()) for row in rows)
        check("pipe GO FROM $-.x + 边 IN 过滤", r.is_succeeded() and rels == ["meets"],
              r.error_msg() or str(rels))
        #    5b vid 列表直发 GO (bench run_packet 第二段形态)
        r = s.execute('GO FROM "v2","v3" OVER E WHERE E.rel IN ["meets","overlaps","before"] '
                      'YIELD src(edge) AS s, E.rel AS rel')
        rows = list(r) if r.is_succeeded() else []
        rels = sorted(str(list(row)[1].as_string()) for row in rows)
        check("GO vid 列表 + 边 IN 过滤", r.is_succeeded() and rels == ["meets"],
              r.error_msg() or str(rels))

        # 6) MATCH 聚合 + CASE WHEN (topo 场景形态; tsg 侧依赖 claim_pt_idx, 探针镜像建索引)
        rr = s.execute("CREATE TAG INDEX IF NOT EXISTS t_a_idx ON T(a)")
        assert rr.is_succeeded(), f"CREATE TAG INDEX: {rr.error_msg()}"
        for _ in range(10):  # index 注册有传播延迟, not found 重试
            rr = s.execute("REBUILD TAG INDEX t_a_idx")
            if rr.is_succeeded() or "not found" not in rr.error_msg().lower():
                break
            time.sleep(2)
        assert rr.is_succeeded(), f"REBUILD TAG INDEX: {rr.error_msg()}"
        for _ in range(15):  # 索引 rebuild 异步: 轮询到 MATCH 成功且数据可见
            r = s.execute('MATCH (c:T) WHERE c.T.a >= 1 AND c.T.a <= 3 '
                          'RETURN c.T.a AS a, count(*) AS n, '
                          'sum(CASE WHEN c.T.b == "x" THEN 1 ELSE 0 END) AS s ORDER BY a')
            if r.is_succeeded() and len(list(r)) >= 2:
                break
            time.sleep(2)
        rows = list(r) if r.is_succeeded() else []
        check("MATCH 聚合/CASE", r.is_succeeded() and len(rows) >= 2, r.error_msg() or str(len(rows)))

        # 7) 清理
        s.execute("DROP SPACE probe")
        print("\nPROBE ALL OK", flush=True)
    finally:
        s.release()
        nb.pool.close()


if __name__ == "__main__":
    main()
