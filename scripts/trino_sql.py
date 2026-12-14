# -*- coding: utf-8 -*-
# 通过 Trino HTTP API 执行 SQL，绕开 PowerShell 引号转义。用法: python trino_sql.py <sql>
import json
import sys
import urllib.request

from config import TRINO_STATEMENT_URL

SERVER = TRINO_STATEMENT_URL  # 18080 被 SeaweedFS volume gRPC 占用


def run(sql):
    op = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    req = urllib.request.Request(SERVER, data=sql.encode(),
                                 headers={"X-Trino-User": "sr1", "Content-Type": "text/plain"})
    rows = []
    cols = []
    while True:
        d = json.load(op.open(req, timeout=120))
        if d.get("error"):
            print("ERROR:", d["error"]["message"])
            sys.exit(1)
        if d.get("columns"):
            cols = [c["name"] for c in d["columns"]]
        rows.extend(d.get("data", []))
        uri = d.get("nextUri")
        if not uri:
            break
        req = urllib.request.Request(uri, headers={"X-Trino-User": "sr1"})
    if not cols:
        print("(no result columns)")
        sys.exit(0)
    print("\t".join(cols))
    for r in rows:
        print("\t".join("" if v is None else str(v) for v in r))
    print(f"-- {d.get('stats', {}).get('processedRows', '?')} rows, wall={d.get('stats', {}).get('wallTimeMillis', '?')}ms")


if __name__ == "__main__":
    if sys.argv[1] == "-b64":  # PowerShell 下含 "$"/引号的 SQL 用 base64 传入
        import base64
        sql = base64.b64decode(sys.argv[2]).decode("utf-8")
    else:
        sql = sys.argv[1]
    run(sql)
