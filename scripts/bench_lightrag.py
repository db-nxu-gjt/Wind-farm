# -*- coding: utf-8 -*-
"""步骤 4 外围基线: LightRAG (lightrag-hku 1.5.7) 检索式证据获取对照。

§4.2 口径: "检索式证据获取的质量与时延对照——验证'检索不等于可回放查询'"。
- TSG 声明采样转文本(CARE 95 事件全量 + 4 条状态/气象日采样 + grid2op topo v0-2 全量),
  LightRAG 开箱配置(ollama qwen2.5-coder:7b 抽取 + nomic-embed-text 嵌入, GPU)
- Phase A 检索时延: 8 查询 × 4 模式(naive/local/global/hybrid) × (1冷+6热), only_need_context
- Phase B 可回放性审计: 4 个可验证计数问题(hybrid 全生成) vs DuckDB 真值; 结构化字段
  (claim_id/ISO 时戳)在答案中的出现数 —— 无行集语义/无时态约束过滤/召回不完整 → 不可回放
- 对照: 同 8 查询 SQL 引擎有精确行集(六方矩阵), LightRAG 无 claim_id 级行集可校验
产物: data/lakehouse/_bench_graphrag.csv (meta + summary + audit 三段)
工作目录: data/lightrag_workdir (docs/索引持久化, 可重跑 query)
"""
import argparse
import asyncio
import json
import os
import re
import time

from config import PROXY

os.environ.setdefault("HTTP_PROXY", PROXY)
os.environ.setdefault("HTTPS_PROXY", PROXY)
os.environ.setdefault("NO_PROXY", "127.0.0.1,localhost")
os.environ.setdefault("no_proxy", "127.0.0.1,localhost")

import pandas as pd

BASE = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1"
LAKE = os.path.join(BASE, "data", "lakehouse")
WD = os.path.join(BASE, "data", "lightrag_workdir")
DOCS_JSON = os.path.join(WD, "_docs.json")
OUT = os.path.join(LAKE, "_bench_graphrag.csv")
CLAIMS = os.path.join(LAKE, "tsg", "claims.parquet")
OLLAMA = "http://127.0.0.1:11434/v1"
LLM_MODEL, EMB_MODEL = "qwen2.5-coder:7b", "nomic-embed-text"
EMB_DIM = 768
MODES = ["naive", "local", "global", "hybrid"]

QUERIES = [
    dict(qid="Q1", ref="P1", text="List the failure events of CARE wind farm site A during Q3 2015 (July to September 2015), including their validity time intervals."),
    dict(qid="Q2", ref="P2", text="What failure events were recorded at CARE wind farm site B over its whole history, and when did they occur?"),
    dict(qid="Q3", ref="P3", text="What failure events were recorded at CARE wind farm site C over its whole history, and when did they occur?"),
    dict(qid="Q4", ref="P4", text="What were the operating states of turbine UK.KEL.T01 during the year 2016?"),
    dict(qid="Q5", ref="P5", text="What were the operating states of turbine UK.PEN.T05 during the year 2021?"),
    dict(qid="Q6", ref="P6", text="What were the operating states of turbine UK.KEL.T03 from 2019 to 2020?"),
    dict(qid="Q7", ref="P7", text="Which breaker claims belong to topology versions 0, 1 and 2, and what were their closed states?"),
    dict(qid="Q8", ref="P8", text="What do the breaker states look like across topology versions 500 to 504?"),
]
AUDITS = [
    dict(qid="A1", text="How many failure event claims did the CARE dataset record in total across all sites? Answer with a single number."),
    dict(qid="A2", text="How many failure event claims did CARE site C record in total? Answer with a single number."),
    dict(qid="A3", text="Across topology versions 0, 1 and 2 combined, how many breaker claims have closed state True? Answer with a single number."),
    dict(qid="A4", text="How many daily operating state records are there for turbine UK.KEL.T01 in 2016? Answer with a single number."),
]


def fmt(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%S") if pd.notna(dt) else "open"


def build_docs():
    df = pd.read_parquet(CLAIMS)
    docs, meta = [], dict(groups={})

    def add(name, header, lines):
        if not lines:
            return 0
        docs.append(header + "\n" + "\n".join(lines))
        meta["groups"][name] = len(lines)
        return len(lines)

    # CARE 95 事件全量(证据包核心)
    care = df[df.predicate == "cim:Equipment.failureEvent"]
    for site in ["A", "B", "C"]:
        rows = care[care.subject_id == f"SIM.CARE_{site}"].sort_values("valid_from")
        n = add(f"care_{site}",
                f"Failure event records of CARE wind farm site {site} (temporal claim graph export; "
                f"each line is a replayable claim with claim_id, validity interval, confidence and evidence reference).",
                [f"Event claim {int(r.claim_id)}: subject {r.subject_id}, failure event value '{r.object_value}', "
                 f"valid from {fmt(r.valid_from)} to {fmt(r.valid_to)}, duration {r.duration_min:.0f} minutes, "
                 f"confidence {r.confidence:.2f}, evidence {r.evidence_ref}." for r in rows.itertuples()])
        meta["groups"][f"care_{site}_claims"] = n
    truths = dict(A1=int(len(care)), A2=int((care.subject_id == "SIM.CARE_C").sum()))

    # 状态/气象日采样(首条/日)
    def daily(name, header, sub, pred, y0, y1, unit_tpl):
        m = (df.subject_id == sub) & (df.predicate == pred) & \
            (df.valid_from >= pd.Timestamp(f"{y0}-01-01", tz="UTC")) & \
            (df.valid_from < pd.Timestamp(f"{y1}-01-01", tz="UTC"))
        rows = df[m].sort_values("valid_from")
        g = rows.assign(day=rows.valid_from.dt.strftime("%Y-%m-%d")).groupby("day", sort=True).first()
        add(name, header,
            [f"On {idx}, {unit_tpl.format(claim=int(r.claim_id), value=r.object_value)} "
             f"(claim {int(r.claim_id)}, valid from {fmt(r.valid_from)})." for idx, r in g.iterrows()])
        return len(g)

    truths["A4"] = daily("kel_t01_2016",
                          "Daily operating state timeline of wind turbine UK.KEL.T01 during 2016 "
                          "(first claim per day sampled from the temporal claim graph).",
                          "UK.KEL.T01", "cim:Equipment.operatingState", 2016, 2017,
                          "turbine UK.KEL.T01 operating state was '{value}'")
    daily("pen_t05_2021",
          "Daily operating state timeline of wind turbine UK.PEN.T05 during 2021 "
          "(first claim per day sampled from the temporal claim graph).",
          "UK.PEN.T05", "cim:Equipment.operatingState", 2021, 2022,
          "turbine UK.PEN.T05 operating state was '{value}'")
    daily("kel_t03_2019_2020",
          "Daily operating state timeline of wind turbine UK.KEL.T03 from 2019 to 2020 "
          "(first claim per day sampled from the temporal claim graph).",
          "UK.KEL.T03", "cim:Equipment.operatingState", 2019, 2021,
          "turbine UK.KEL.T03 operating state was '{value}'")
    daily("era5_kel_met_2020",
          "Daily near-surface wind speed timeline of weather station UK.KEL.MET (ERA5 nearest grid point) "
          "during 2020 (first claim per day sampled from the temporal claim graph).",
          "UK.KEL.MET", "cim:WeatherStation.windSpeed10m", 2020, 2021,
          "station UK.KEL.MET wind speed was {value} m/s")

    # grid2op topo v0-2 全量
    g2 = df[(df.predicate == "cim:Breaker.closed") & (df.topo_version <= 2)].sort_values(["topo_version", "subject_id"])
    truths["A3"] = int((g2.object_value == "True").sum())
    add("grid2op_topo_v0_2",
        "Breaker state claims for grid topology versions 0 to 2 (temporal claim graph export; "
        "each claim is bound to one topology version with an evidence anchor).",
        [f"At topology version {int(r.topo_version)}, breaker {r.subject_id} closed state was '{r.object_value}' "
         f"(claim {int(r.claim_id)}, evidence {r.evidence_ref})." for r in g2.itertuples()])

    meta.update(dict(docs=len(docs), docs_chars=sum(len(d) for d in docs),
                     total_claims=int(len(df)), sampled_claims=int(sum(meta["groups"].values())),
                     truths=truths))
    os.makedirs(WD, exist_ok=True)
    with open(DOCS_JSON, "w", encoding="utf-8") as f:
        json.dump(dict(docs=docs, meta=meta), f, ensure_ascii=False)
    print("docs:", json.dumps(meta["groups"], ensure_ascii=False))
    print("truths:", truths)
    print(f"build done: {meta['docs']} docs / {meta['sampled_claims']} of {meta['total_claims']} claims → {DOCS_JSON}")
    return docs, meta


def load_docs():
    with open(DOCS_JSON, encoding="utf-8") as f:
        d = json.load(f)
    return d["docs"], d["meta"]


def make_rag(working_dir=WD):
    import aiohttp
    import numpy as np
    from lightrag import LightRAG
    from lightrag.llm.openai import openai_complete_if_cache, wrap_embedding_func_with_attrs

    async def llm_func(prompt, system_prompt=None, history_messages=(), **kwargs):
        return await openai_complete_if_cache(
            LLM_MODEL, prompt, system_prompt=system_prompt,
            history_messages=list(history_messages),
            base_url=OLLAMA, api_key="ollama", **kwargs)

    async def emb_func(texts):
        # 直连 ollama OpenAI 兼容端点, 绕开 lightrag openai_embed 的装饰器参数注入冲突
        async with aiohttp.ClientSession() as s:
            async with s.post(f"{OLLAMA}/embeddings",
                              json={"model": EMB_MODEL, "input": list(texts)},
                              timeout=aiohttp.ClientTimeout(total=60)) as r:
                data = await r.json()
        return np.array([d["embedding"] for d in data["data"]], dtype=np.float32)

    return LightRAG(
        working_dir=working_dir,
        llm_model_func=llm_func,
        llm_model_name=LLM_MODEL,
        llm_model_max_async=4,
        embedding_func=wrap_embedding_func_with_attrs(embedding_dim=EMB_DIM, max_token_size=8192)(emb_func),
    )


def phase_insert():
    async def run():
        docs, meta = load_docs()
        rag = make_rag()
        await rag.initialize_storages()
        try:
            t0 = time.perf_counter()
            await rag.ainsert(docs)
            meta["insert_seconds"] = round(time.perf_counter() - t0, 1)
        finally:
            await rag.finalize_storages()
        with open(DOCS_JSON, "w", encoding="utf-8") as f:
            json.dump(dict(docs=docs, meta=meta), f, ensure_ascii=False)
        print(f"insert done: {meta['docs']} docs in {meta['insert_seconds']/60:.1f} min")
    asyncio.run(run())


def phase_query():
    from lightrag import QueryParam

    async def run():
        docs, meta = load_docs()
        rag = make_rag()
        await rag.initialize_storages()
        summary, audit = [], []
        try:
            RUNS = 7
            print(f"{'qid':<4}{'mode':<8}{'P50':>8}{'P95':>8}{'P99':>8}{'ctxKB':>7}{'claim_ids':>10}", flush=True)
            for q in QUERIES:
                for mode in MODES:
                    times, last_ctx = [], ""
                    for i in range(RUNS):
                        t0 = time.perf_counter()
                        res = await rag.aquery(q["text"], param=QueryParam(mode=mode, only_need_context=True))
                        times.append(round((time.perf_counter() - t0) * 1000, 1))
                        if i == 0:
                            last_ctx = res or ""
                    hot = sorted(times[1:])
                    n_ids = len(set(re.findall(r"claim (\d+)", last_ctx)) | set(re.findall(r"claim_id[=:]?\s*(\d+)", last_ctx)))
                    summary.append(dict(qid=q["qid"], ref=q["ref"], mode=mode,
                                        p50_ms=hot[2], p95_ms=hot[4], p99_ms=hot[5],
                                        ctx_chars=len(last_ctx), distinct_claim_ids_in_ctx=n_ids))
                    print(f"{q['qid']:<4}{mode:<8}{hot[2]:>8.0f}{hot[4]:>8.0f}{hot[5]:>8.0f}{len(last_ctx)/1024:>7.1f}{n_ids:>10}", flush=True)

            truths = meta.get("truths", {})
            for a in AUDITS:
                t0 = time.perf_counter()
                ans = await rag.aquery(a["text"], param=QueryParam(mode="hybrid")) or ""
                wall = round((time.perf_counter() - t0) * 1000, 1)
                nums = [int(x) for x in re.findall(r"\b(\d{1,6})\b", ans)]
                truth = truths.get(a["qid"])
                hit = truth in nums if truth is not None else None
                audit.append(dict(qid=a["qid"], truth=truth, numbers_in_answer="|".join(map(str, nums[:8])),
                                  count_correct=bool(hit) if hit is not None else "NA",
                                  claim_ids_in_answer=len(set(re.findall(r"claim (\d+)", ans))),
                                  gen_ms=wall, answer_excerpt=re.sub(r"\s+", " ", ans)[:200]))
                print(f"{a['qid']} truth={truth} nums={nums[:8]} correct={hit} ({wall:.0f}ms)", flush=True)
        finally:
            await rag.finalize_storages()
        return meta, summary, audit

    meta, summary, audit = asyncio.run(run())

    with open(OUT, "w", newline="", encoding="utf-8") as f:
        import csv
        w = csv.writer(f)
        w.writerow(["# meta"])
        for k, v in meta.items():
            w.writerow([k, json.dumps(v, ensure_ascii=False) if isinstance(v, dict) else v])
        w.writerow([])
        w.writerow(["# summary"])
        w.writerow(list(summary[0].keys()))
        w.writerows([list(s.values()) for s in summary])
        w.writerow([])
        w.writerow(["# audit"])
        w.writerow(list(audit[0].keys()))
        w.writerows([list(a_.values()) for a_ in audit])
    print(f"\nGRAPHRAG BASELINE DONE → {OUT}", flush=True)


def phase_smoke():
    import shutil
    from lightrag import QueryParam

    async def run():
        wd = os.path.join(BASE, "data", "_lightrag_smoke")
        shutil.rmtree(wd, ignore_errors=True)
        docs = [
            "Turbine UK.KEL.T01 status: On 2016-03-01T00:00, turbine UK.KEL.T01 operating state was 'OK' (claim 100001). "
            "On 2016-03-02T00:00, turbine UK.KEL.T01 operating state was 'WARN' (claim 100002).",
            "CARE site A event: Event claim 1565181: subject SIM.CARE_A, failure event value 'gearbox anomaly', "
            "valid from 2015-07-29T13:20:00 to 2015-08-02T09:00:00, duration 5320 minutes.",
        ]
        rag = make_rag(working_dir=wd)
        await rag.initialize_storages()
        try:
            t0 = time.perf_counter()
            await rag.ainsert(docs)
            print(f"smoke insert {time.perf_counter()-t0:.1f}s")
            t0 = time.perf_counter()
            ctx = await rag.aquery("What failure events happened at CARE site A?",
                                   param=QueryParam(mode="naive", only_need_context=True))
            print(f"smoke ctx {time.perf_counter()-t0:.1f}s: {str(ctx)[:300]}")
            ans = await rag.aquery("When did the CARE site A failure event occur?", param=QueryParam(mode="naive"))
            print(f"smoke answer: {str(ans)[:300]}")
        finally:
            await rag.finalize_storages()
            shutil.rmtree(os.path.join(BASE, "data", "_lightrag_smoke"), ignore_errors=True)

    asyncio.run(run())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", required=True, choices=["build", "insert", "query", "smoke"])
    args = ap.parse_args()
    dict(build=build_docs, insert=phase_insert, query=phase_query, smoke=phase_smoke)[args.phase]()


if __name__ == "__main__":
    main()
