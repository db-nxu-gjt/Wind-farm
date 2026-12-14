# -*- coding: utf-8 -*-
"""T-Cypher: 时态声明查询语言原型 (方案 §4.4 步骤2 尾项 / 创新点1 查询侧)。

在 Cypher 式模式语法上扩展时态/版本一等子句, 编译到 Trino SQL 于湖仓 TSG 执行:
  DURING ['t1','t2')   -- 区间时态 τ (声明有效期过滤)
  AT VERSION n         -- 拓扑版本 T 绑定 (声明级一等属性)
  ALLEN <rel>          -- Allen 区间代数关系 (13 种; meets/overlaps/before 走预物化 evidence_packets)
  REPLAY 'subj' ...    -- 证据包回放 = 一等查询 (创新点2, 默认走预物化快路径)
  TOPO VERSIONS a..b   -- 版本区间聚合 (走 topo_index)

语句类型:
  MATCH (c:Claim {subject:'..', predicate:'..'}) [ALLEN meets (b:Claim)]
        [DURING ['t1','t2']] [AT VERSION n] [WHERE confidence >= 0.9] RETURN f,... [LIMIT n]
  REPLAY 'SIM.CARE_A' DURING ['t1','t2'] [LIMIT 20]
  TOPO VERSIONS 0..2 RETURN version, n_claims, n_closed

用法:
  python tcypher.py --demo          # 内置演示集 (6 语句)
  python tcypher.py -b64 <base64>   # 单条语句 (PowerShell 引号安全)
"""
import base64
import re
import sys
import time

from build_tsg import run_trino

# 属性名 -> 列名 (白名单, WHERE 透传校验用; 简写与原名均可)
PROP = {"subject": "subject_id", "predicate": "predicate", "object": "object_value",
        "version": "topo_version", "from": "valid_from", "to": "valid_to",
        "duration": "duration_min", "confidence": "confidence",
        "completeness": "q_completeness", "consistency": "q_consistency",
        "timeliness": "q_timeliness", "accuracy": "q_accuracy",
        "subject_id": "subject_id", "object_value": "object_value", "claim_id": "claim_id",
        "topo_version": "topo_version", "valid_from": "valid_from", "valid_to": "valid_to",
        "duration_min": "duration_min", "relation": "relation"}
ALLEN_ALL = {"before", "after", "meets", "met_by", "equals", "starts", "started_by",
             "finishes", "finished_by", "contains", "during", "overlaps", "overlapped_by"}


def _props(s):
    """'{subject:..., predicate:...}' -> SQL 条件 (值带引号按字符串, 其余按数值)"""
    conds = []
    for k, v in re.findall(r"(\w+)\s*:\s*('[^']*'|\"[^\"]*\"|[\w.]+)", s or ""):
        col = PROP.get(k, k)
        conds.append(f"{col} = {v}" if v.startswith(("'", '"')) else f"{col} = {v}")
    return conds


def _during(sql_conds, t1, t2, col="valid_from"):
    sql_conds.append(f"{col} >= TIMESTAMP '{t1.strip()}'")
    sql_conds.append(f"{col} < TIMESTAMP '{t2.strip()}'")


def _where_cols(w):
    """WHERE 透传: c.prop -> 列名 (白名单), 其余原样"""
    def rep(m):
        p = m.group(1)
        if p not in PROP:
            raise ValueError(f"WHERE 未知属性: {p}")
        return PROP[p]
    return re.sub(r"\bc\.(\w+)", rep, w)


def parse(q):
    """解析 T-Cypher -> AST dict"""
    q = re.sub(r"\s+", " ", q.strip())
    ast = {"raw": q}
    if q.upper().startswith("REPLAY"):
        m = re.match(r"REPLAY '([^']+)'(?: DURING \['([^']+)','([^']+)'\])?(?: LIMIT (\d+))?$", q, re.I)
        if not m:
            raise SyntaxError(f"REPLAY 语法: REPLAY 'subj' [DURING ['t1','t2']] [LIMIT n]")
        ast.update(kind="replay", subject=m.group(1), during=(m.group(2), m.group(3)) if m.group(2) else None,
                   limit=int(m.group(4) or 20))
        return ast
    if q.upper().startswith("TOPO"):
        m = re.match(r"TOPO VERSIONS (\d+)\.\.(\d+) RETURN (.+)$", q, re.I)
        if not m:
            raise SyntaxError("TOPO 语法: TOPO VERSIONS a..b RETURN f,...")
        ast.update(kind="topo", lo=int(m.group(1)), hi=int(m.group(2)), ret=m.group(3).strip())
        return ast
    m = re.match(r"MATCH \((\w+):Claim\s*(?:\{([^}]*)\})?\)(?:\s*ALLEN (\w+) \(b:Claim\))?", q, re.I)
    if not m:
        raise SyntaxError("MATCH 语法: MATCH (a:Claim {..}) [ALLEN rel (b:Claim)] ...")
    ast.update(kind="match", props=_props(m.group(2)), alias=m.group(1))
    if m.group(3):
        rel = m.group(3).lower()
        if rel not in ALLEN_ALL:
            raise ValueError(f"未知 Allen 关系: {rel}")
        ast["allen"] = rel
    for key, pat, cast in (("during", r"DURING \['([^']+)','([^']+)'\]", None),
                           ("version", r"AT VERSION (\d+)", int),
                           ("limit", r"LIMIT (\d+)$", int)):
        mm = re.search(pat, q, re.I)
        if mm:
            ast[key] = cast(mm.group(1)) if cast else (mm.group(1), mm.group(2))
    mw = re.search(r"WHERE (.+?)(?: RETURN| DURING| AT VERSION| LIMIT|$)", q, re.I)
    if mw:
        ast["where"] = _where_cols(mw.group(1).strip())
    mr = re.search(r"RETURN (.+?)(?: LIMIT \d+)?$", q, re.I)
    ast["ret"] = mr.group(1).strip() if mr else "*"
    return ast


def _ret_cols(ret, alias=False, bcol="neighbor_claim_id"):
    """RETURN 表达式: prop / a.prop / b.prop / c.prop -> 列名 (白名单透传, 聚合如 count(*) 原样)"""
    def rep(m):
        pre, p = m.group(1), m.group(2)
        if p not in PROP:
            raise ValueError(f"RETURN 未知属性: {p}")
        if alias and pre == "b":
            if p != "claim_id":  # Allen 邻接端仅携带端点 id
                raise ValueError("Allen 分支仅支持 RETURN b.claim_id")
            return bcol
        return f"{pre}.{PROP[p]}" if alias else PROP[p]
    return re.sub(r"\b([abc])\.(\w+)", rep, ret, flags=re.I)


def compile_sql(ast):
    """AST -> Trino SQL"""
    if ast["kind"] == "replay":
        conds = [f"subject_id = '{ast['subject']}'"]
        if ast["during"]:
            _during(conds, *ast["during"])
        # 预物化快路径: evidence_packets 已按实体聚簇, 回放无 JOIN
        return (f"SELECT claim_id, subject_id, predicate, object_value, valid_from, valid_to, "
                f"relation, confidence FROM iceberg.tsg.evidence_packets WHERE { ' AND '.join(conds) } "
                f"ORDER BY valid_from LIMIT {ast['limit']}")
    if ast["kind"] == "topo":
        cols = ", ".join(c.strip().replace("version", "topo_version") for c in ast["ret"].split(","))
        return (f"SELECT {cols} FROM iceberg.tsg.topo_index WHERE topo_version "
                f"BETWEEN {ast['lo']} AND {ast['hi']} ORDER BY topo_version")
    # MATCH
    table = "iceberg.tsg.claims"
    if "allen" in ast:
        rel = ast["allen"]
        if rel in ("meets", "overlaps", "before"):  # 回放子集: 走预物化
            conds = list(ast["props"]) + [f"relation = '{rel}'"]
            if ast.get("during"):
                _during(conds, *ast["during"])
            if ast.get("version"):
                conds.append(f"topo_version = {ast['version']}")
            if ast.get("where"):
                conds.append(ast["where"])
            ret = _ret_cols(ast["ret"], alias=True).replace("a.", "")
            return (f"SELECT {ret} FROM iceberg.tsg.evidence_packets WHERE {' AND '.join(conds)} "
                    f"LIMIT {ast.get('limit', 100)}")
        # 全量 13 种: claims 自 JOIN allen_relations
        conds = [f"r.relation = '{rel}'"] + ["a." + c for c in ast["props"]]
        if ast.get("during"):
            _during(conds, *ast["during"], col="a.valid_from")
        if ast.get("where"):
            conds.append("a." + ast["where"])
        ret = _ret_cols(ast["ret"], alias=True, bcol="b.claim_id")
        return (f"SELECT {ret} FROM iceberg.tsg.allen_relations r "
                f"JOIN iceberg.tsg.claims a ON a.claim_id = r.left_claim_id "
                f"JOIN iceberg.tsg.claims b ON b.claim_id = r.right_claim_id "
                f"WHERE {' AND '.join(conds)} LIMIT {ast.get('limit', 100)}")
    conds = list(ast["props"])
    if ast.get("during"):
        _during(conds, *ast["during"])
    if ast.get("version"):
        conds.append(f"topo_version = {ast['version']}")
    if ast.get("where"):
        conds.append(ast["where"])
    return (f"SELECT {_ret_cols(ast['ret'])} FROM {table} WHERE {' AND '.join(conds)} "
            f"LIMIT {ast.get('limit', 100)}")


def run(q, verbose=True):
    ast = parse(q)
    sql = re.sub(r"\s+", " ", compile_sql(ast)).strip()
    t0 = time.perf_counter()
    cols, rows, st = run_trino(sql)
    el = st.get("elapsedTimeMillis") or round((time.perf_counter() - t0) * 1000)
    if verbose:
        print(f"T-Cypher> {ast['raw']}", flush=True)
        print(f"  AST     : kind={ast['kind']}" +
              "".join(f" {k}={ast[k]}" for k in ("during", "version", "allen", "where") if k in ast), flush=True)
        print(f"  SQL     : {sql[:160]}{'...' if len(sql) > 160 else ''}", flush=True)
        print(f"  结果    : {len(rows)} 行 / {el}ms  列={cols[:6]}", flush=True)
        for r in rows[:3]:
            print(f"    {tuple(str(v)[:28] for v in r)}", flush=True)
    return len(rows), el


DEMO = [
    "MATCH (c:Claim {predicate:'cim:Breaker.closed'}) AT VERSION 3 RETURN c.subject, c.object, c.valid_from LIMIT 5",
    "MATCH (c:Claim {subject:'UK.KEL.T01', predicate:'cim:Equipment.operatingState'}) DURING ['2016-01-01','2017-01-01'] RETURN c.object, c.valid_from, c.valid_to LIMIT 5",
    "MATCH (a:Claim {subject:'SIM.CARE_A'}) ALLEN before (b:Claim) RETURN a.claim_id, b.claim_id LIMIT 5",
    "REPLAY 'SIM.CARE_A' DURING ['2015-07-01','2015-10-01'] LIMIT 20",
    "TOPO VERSIONS 0..2 RETURN version, n_claims, n_closed",
    "MATCH (c:Claim) WHERE c.confidence >= 0.95 RETURN count(*)",
]


def main():
    if "-b64" in sys.argv:
        stmts = [base64.b64decode(sys.argv[sys.argv.index("-b64") + 1]).decode("utf-8")]
    else:
        stmts = DEMO
    print(f"T-Cypher 原型: 执行 {len(stmts)} 条语句\n", flush=True)
    for q in stmts:
        n, el = run(q)
    print(f"\nTCYPHER DEMO DONE ({len(stmts)} 语句)", flush=True)


if __name__ == "__main__":
    main()
