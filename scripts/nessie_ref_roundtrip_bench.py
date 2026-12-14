# -*- coding: utf-8 -*-
"""Nessie 分支 roundtrip 基准: 在 3 个历史 commit 上 create/list/delete。"""
import json
import time
import urllib.request

from config import NESSIE_API_V2

op = urllib.request.build_opener(urllib.request.ProxyHandler({}))
V2 = NESSIE_API_V2

hs, tok = [], None
while True:
    d = json.load(op.open(V2 + "/trees/main/history" + (f"?page-token={tok}" if tok else ""), timeout=15))
    hs += d["logEntries"]
    tok = d.get("token")
    if not tok or len(hs) > 2000:
        break
tot = {"create": 0.0, "list": 0.0, "delete": 0.0, "rt": 0.0}
for pick in [5, 300, 1200]:
    h = hs[pick]["commitMeta"]["hash"]
    t0 = time.perf_counter()
    body = json.dumps({"type": "DETACHED", "hash": h}).encode()
    ref = json.load(op.open(urllib.request.Request(
        V2 + "/trees?type=BRANCH&name=bench-ref-a", data=body,
        headers={"Content-Type": "application/json"}, method="POST"), timeout=15))["reference"]
    t1 = time.perf_counter()
    n = len(json.load(op.open(V2 + "/trees/bench-ref-a/entries", timeout=15)).get("entries", []))
    t2 = time.perf_counter()
    op.open(urllib.request.Request(V2 + "/trees/bench-ref-a@" + ref["hash"], method="DELETE"),
            timeout=15).read()
    t3 = time.perf_counter()
    c, l, d, rt = (t1 - t0) * 1000, (t2 - t1) * 1000, (t3 - t2) * 1000, (t3 - t0) * 1000
    tot["create"] += c; tot["list"] += l; tot["delete"] += d; tot["rt"] += rt
    print(f"at commit -{pick}: create={c:.1f}ms list({n} entries)={l:.1f}ms "
          f"delete={d:.1f}ms roundtrip={rt:.1f}ms")
print("MEAN create={:.1f}ms list={:.1f}ms delete={:.1f}ms roundtrip={:.1f}ms".format(
    tot["create"] / 3, tot["list"] / 3, tot["delete"] / 3, tot["rt"] / 3))
