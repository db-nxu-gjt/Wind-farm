# -*- coding: utf-8 -*-
"""Pack SR1 benchmark CSVs into 7 categorized Excel workbooks under paper/results/.
Data sheets = verbatim CSV sections; summary sheets = live Excel formulas.
"""
import os
import pandas as pd
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils import get_column_letter
from io import StringIO

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LAKE = os.path.join(ROOT, "data", "lakehouse")
OUT = os.path.join(ROOT, "paper", "results")
os.makedirs(OUT, exist_ok=True)
DATE = "2026-10-31"

FONT = "Arial"
HDR_FILL = PatternFill("solid", fgColor="1F4E79")
HDR_FONT = Font(name=FONT, bold=True, color="FFFFFF", size=10)
ZEBRA1 = PatternFill("solid", fgColor="FFFFFF")
ZEBRA2 = PatternFill("solid", fgColor="F7F9FC")
KPI_FILL = PatternFill("solid", fgColor="EAF2FF")
KPI_FONT = Font(name=FONT, bold=True, color="1F2937", size=10)
BODY_FONT = Font(name=FONT, size=10)
THIN = Side(style="thin", color="D9DEE7")
BORDER = Border(left=THIN, right=THIN, top=THIN, bottom=THIN)
TITLE_FONT = Font(name=FONT, bold=True, size=13, color="1F4E79")
SEC_FONT = Font(name=FONT, bold=True, size=10, color="1F4E79")
WRAP = Alignment(wrap_text=True, vertical="top")


def read_sectioned(name):
    """Parse CSV with sections separated by blank lines / '# comment' lines.
    2-col unique-key sections -> kv dict; others -> (title, header, rows).
    Tolerates ragged rows (pads header/data to max width)."""
    import csv as _csv
    lines = open(os.path.join(LAKE, name), encoding="utf-8-sig").read().splitlines()
    sections, cur_title, cur = [], None, []

    def flush():
        nonlocal cur
        if cur:
            sections.append((cur_title, cur))
            cur = []

    for ln in lines:
        s = ln.strip()
        if not s:
            flush()
            continue
        if s.lstrip('"').startswith("#"):  # comment line (may be CSV-quoted)
            flush()
            cur_title = s.lstrip('"').lstrip("# ").strip()
            continue
        cur.append(ln)
    flush()

    out = {"tables": [], "kv": {}}
    for title, rows in sections:
        parsed = list(_csv.reader(rows))
        w = max(len(p) for p in parsed)
        if all(len(p) == w for p in parsed):
            parsed = [p for p in parsed if any(x.strip() for x in p)]
        else:
            parsed = [p + [""] * (w - len(p)) if len(p) < w else p[:w] for p in parsed]
        if w == 2 and len(parsed) >= 2 and len({p[0] for p in parsed}) == len(parsed) \
                and all(p[1].strip() for p in parsed):
            out["kv"].update({p[0]: p[1] for p in parsed})
        else:
            header = list(parsed[0])
            for i in range(len(header)):
                if not header[i].strip():
                    vals = {r[i].strip() for r in parsed[1:]}
                    header[i] = "status" if vals <= {"OK"} else f"extra_{i}"
            out["tables"].append((title, header, [r for r in parsed[1:] if any(x.strip() for x in r)]))
    return out


def read_plain(name):
    return pd.read_csv(os.path.join(LAKE, name), encoding="utf-8-sig")


def _num(v):
    if v is None or v == "":
        return None
    if isinstance(v, (int, float)):
        return v
    s = str(v)
    try:
        f = float(s)
        if f.is_integer() and abs(f) < 1e15:
            return int(f)
        return f
    except Exception:
        return s


def sheet_data(wb, title, header, rows, widths=None, kpi_cols=None):
    ws = wb.create_sheet(title[:31])
    ws.sheet_view.showGridLines = False
    for j, h in enumerate(header, 1):
        c = ws.cell(1, j, h)
        c.font = HDR_FONT
        c.fill = HDR_FILL
        c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    for i, row in enumerate(rows, 2):
        fill = ZEBRA1 if (i % 2 == 0) else ZEBRA2
        for j, v in enumerate(row, 1):
            c = ws.cell(i, j)
            c.value = _num(v)
            c.font = BODY_FONT
            c.border = BORDER
            c.fill = fill
        if kpi_cols:
            for j in kpi_cols:
                c = ws.cell(i, j)
                c.font = KPI_FONT
                c.fill = KPI_FILL
    ws.freeze_panes = "A2"
    _autow(ws, header, rows, widths)
    return ws


def _autow(ws, header, rows, widths=None):
    if widths:
        for j, w in enumerate(widths, 1):
            ws.column_dimensions[get_column_letter(j)].width = w
        return
    for j in range(1, len(header) + 1):
        w = max([len(str(header[j - 1])) * 1.6] + [min(len(str(r[j - 1])) * 1.05, 42) for r in rows[:200]] + [8])
        ws.column_dimensions[get_column_letter(j)].width = min(max(w, 9), 44)


def sheet_kv(wb, title, kv):
    ws = wb.create_sheet(title[:31])
    ws.sheet_view.showGridLines = False
    for i, (k, v) in enumerate(kv.items(), 1):
        ws.cell(i, 1, k).font = Font(name=FONT, bold=True, size=10)
        c = ws.cell(i, 2, _num(v))
        c.font = BODY_FONT
        c.alignment = WRAP
    ws.column_dimensions["A"].width = 26
    ws.column_dimensions["B"].width = 60
    return ws


def sheet_doc(wb, meta, purpose, sources, conclusions):
    ws = wb.create_sheet("说明", 0)
    ws.sheet_view.showGridLines = False
    r = 1
    ws.cell(r, 1, meta["book"]).font = TITLE_FONT
    r += 1
    ws.cell(r, 1, f"生成日期: {meta['date']}  |  项目: SR1 时态声明图与电力数据基础设施  |  单位: ms(时延)/KB·MB·GB(存储)").font = Font(
        name=FONT, size=9, italic=True, color="666666")
    r += 2
    ws.cell(r, 1, "实验目的").font = SEC_FONT
    r += 1
    for p in purpose:
        ws.cell(r, 1, "· " + p).font = BODY_FONT
        r += 1
    r += 1
    ws.cell(r, 1, "数据来源").font = SEC_FONT
    r += 1
    for s in sources:
        ws.cell(r, 1, "· " + s).font = BODY_FONT
        r += 1
    r += 1
    ws.cell(r, 1, "关键结论").font = SEC_FONT
    r += 1
    for i, ct in enumerate(conclusions, 1):
        ws.cell(r, 1, f"{i}. {ct}").font = BODY_FONT
        ws.cell(r, 1).alignment = WRAP
        r += 1
    ws.column_dimensions["A"].width = 130
    return ws


def save(wb, name):
    wb.calculation.fullCalcOnLoad = True
    p = os.path.join(OUT, name)
    wb.save(p)
    print("saved", os.path.basename(p))


def group_spans(keys_series):
    """File-order contiguous spans per key: {key: (start_index, count)}"""
    spans, cur, start, cnt = {}, None, 0, 0
    for k in keys_series:
        if k != cur:
            if cur is not None:
                spans[cur] = (start, cnt)
            cur, start, cnt = k, start + cnt, 1
        else:
            cnt += 1
    if cur is not None:
        spans[cur] = (start, cnt)
    return spans


def hdr_row(wss, heads, widths=None, center=True):
    for j, h in enumerate(heads, 1):
        c = wss.cell(1, j, h)
        c.font = HDR_FONT
        c.fill = HDR_FILL
        if center:
            c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    _autow(wss, heads, [], widths)


# ================= 01 入库与JOIN基准 =================
def wb01():
    df = read_plain("_bench_trino_join.csv")
    wb = Workbook()
    wb.remove(wb.active)
    sheet_doc(wb,
              {"book": "01 入库与跨数据集 JOIN 基准", "date": DATE},
              ["检验 Iceberg+Trino 湖仓对多源电力数据集（Kelmarsh/Penmanshiel SCADA、CARE 事件、grid2op）的联邦查询能力："
               "等值 JOIN、20 表 UNION 聚合、时间范围 JOIN、完整性校验、CARE 故障标签×SCADA 语义 JOIN 五类负载。",
               "入库规模：4 数据集 494 表 / 62.7M 行 / 10.7 GB（CARE 修复重导后 101 表 5,243,398 行，S3 桶 19,606 对象/26.7GB）。"],
              ["data/lakehouse/_bench_trino_join.csv（5 查询 × 3 次计时，elapsed=Trino 端到端口径）"],
              ["J1 等值 JOIN（kelmarsh×penmanshiel）中位 405ms；J2 20 表 UNION 小时聚合 shuffle JOIN 1.5s",
               "J3 turbine×status 时间范围 JOIN 8.2s；J4b 完整性校验 72ms；J5 CARE 标签×95 表 SCADA 语义 JOIN 9.9s（524 万行/162MB 扫描）",
               "95 个 CARE 故障事件跨场 JOIN 物理合理（故障窗 avg_pw≈0.5kW），跨源语义可查"])
    sheet_data(wb, "JOIN明细", list(df.columns), df.values.tolist(), kpi_cols=[4])
    ws2 = wb.create_sheet("JOIN汇总", 1)
    ws2.sheet_view.showGridLines = False
    heads = ["qid", "查询说明", "elapsed中位(ms)", "wall中位(ms)", "处理行数(万)", "吞吐(MB/s)"]
    hdr_row(ws2, heads, [8, 42, 16, 15, 14, 13])
    spans = group_spans(df.qid)
    desc = {"J1": "等值 JOIN kelmarsh×penmanshiel", "J2": "20 表 UNION 小时聚合 shuffle JOIN",
            "J3": "turbine×status 时间范围 JOIN", "J4b": "跨数据集完整性校验",
            "J5": "CARE 标签×95 表 SCADA 语义 JOIN"}
    r = 2
    for q, (st, cnt) in spans.items():
        a, b = 2 + st, 2 + st + cnt - 1
        ws2.cell(r, 1, q)
        ws2.cell(r, 2, desc.get(q, ""))
        ws2.cell(r, 3, f"=MEDIAN('JOIN明细'!D{a}:D{b})").number_format = "0"
        ws2.cell(r, 4, f"=MEDIAN('JOIN明细'!E{a}:E{b})").number_format = "0"
        ws2.cell(r, 5, f"=AVERAGE('JOIN明细'!G{a}:G{b})/10000").number_format = "0.0"
        ws2.cell(r, 6, f"=AVERAGE('JOIN明细'!H{a}:H{b})*1000/C{r}/1000000").number_format = "0.0"
        for j in (3, 4, 5, 6):
            ws2.cell(r, j).font = KPI_FONT
            ws2.cell(r, j).fill = KPI_FILL
        r += 1
    save(wb, "01_入库与JOIN基准.xlsx")


# ================= 02 TSG回放与预物化 =================
def wb02():
    rep = read_plain("_bench_tsg_replay.csv")
    pre = read_plain("_bench_replay_precache.csv")
    p1 = read_plain("_bench_replay_precache_P1.csv")
    wb = Workbook()
    wb.remove(wb.active)
    sheet_doc(wb,
              {"book": "02 TSG 回放与证据包预物化", "date": DATE},
              ["TSG（1,582,843 声明）三类一等回放查询（证据包 V1 / Allen 算子 V2 / 拓扑绑定 V3）在无预物化 Trino 单机上的初测。",
               "创新点 2 预物化原型（tsg.evidence_packets 1,569,630 行文件级剪枝 + tsg.topo_index 2,020 行增量索引）对 8 场景回放负载的加速评测："
               "每场景 baseline/precached 各 1 次冷跑 + 10 次热跑，P50/P95/P99 取热跑第 5/9/10 位（保守口径）。",
               "P1 复核件：首轮 P1 P99=117ms 为单次调度抖动，独立复测 22 行。"],
              ["data/lakehouse/_bench_tsg_replay.csv（初测 3 查询×3 次）",
               "data/lakehouse/_bench_replay_precache.csv（8 场景×2 变体×11 次）",
               "data/lakehouse/_bench_replay_precache_P1.csv（P1 单场景复核）"],
              ["预物化后 8 场景热跑 P50 27-48ms / P95 47-74ms / P99 50-117ms；P1=117ms 为单次调度抖动（独立复核 61ms，见 P1 复核件），其余场景 P99 50-86ms 全部 <100ms 达标，行集校验 8/8 OK",
               "无预物化基线热跑 P50/P99=149-454/183-737ms，距 Q1-2 目标 P99<100ms 的差距即创新点 2 的优化空间",
               "加速比：P50 口径 4.7-10.5×，P99 口径 2.1-10.9×（见汇总表两列）"])
    sheet_data(wb, "回放初测", list(rep.columns), rep.values.tolist(), kpi_cols=[4])
    sheet_data(wb, "P1复核", list(p1.columns), p1.values.tolist(), kpi_cols=[5])
    sheet_data(wb, "预物化明细", list(pre.columns), pre.values.tolist())
    ws = wb.create_sheet("预物化汇总", 1)
    ws.sheet_view.showGridLines = False
    heads = ["qid", "场景", "variant", "P50(ms)", "P95(ms)", "P99(ms)", "加速P50(×)", "加速P99(×)"]
    hdr_row(ws, heads, [7, 46, 11, 10, 10, 10, 12, 12])
    spans = group_spans(list(zip(pre.qid, pre.variant)))
    labels = pre.drop_duplicates("qid").set_index("qid")["label"].to_dict()
    r = 2
    for qid in pre.qid.unique():
        for var in ("baseline", "precached"):
            st, cnt = spans[(qid, var)]
            a, b = 2 + st + 1, 2 + st + cnt - 1  # drop cold run (first)
            ws.cell(r, 1, qid)
            ws.cell(r, 2, labels[qid])
            ws.cell(r, 3, var)
            ws.cell(r, 4, f"=SMALL('预物化明细'!E{a}:E{b},5)").number_format = "0.0"
            ws.cell(r, 5, f"=SMALL('预物化明细'!E{a}:E{b},9)").number_format = "0.0"
            ws.cell(r, 6, f"=SMALL('预物化明细'!E{a}:E{b},10)").number_format = "0.0"
            if var == "precached":
                ws.cell(r, 7, f"=ROUND(D{r-1}/D{r},1)").number_format = "0.0"
                ws.cell(r, 8, f"=ROUND(F{r-1}/F{r},1)").number_format = "0.0"
                for j in (4, 5, 6, 7, 8):
                    ws.cell(r, j).font = KPI_FONT
                    ws.cell(r, j).fill = KPI_FILL
            r += 1
    save(wb, "02_TSG回放与预物化.xlsx")


# ================= 03 版本化与版本爆炸 =================
def wb03():
    ve = pd.read_csv(os.path.join(LAKE, "_bench_version_explosion.csv"))
    comp = read_plain("_bench_compaction.csv")
    tt = read_plain("_bench_nessie_timetravel.csv")
    wb = Workbook()
    wb.remove(wb.active)
    sheet_doc(wb,
              {"book": "03 版本化与版本爆炸负载测试", "date": DATE},
              ["独立负载表 tsg_bench.topo_versions_load 逐版本 append（每版本=1-3 开关翻转+全量声明）×10,000 次 Nessie commit，"
               "测 commit 时延与存储膨胀随版本数的劣化；同时测 at-hash 解析、compaction 与时空旅行读代价。",
               "对比 Iceberg 快照层（compaction 后仅 1 快照，无历史）与 Nessie commit 层（全历史）的版本化语义差异。"],
              ["data/lakehouse/_bench_version_explosion.csv（commit 10000 + milestone 6 + resolve 5）",
               "data/lakehouse/_bench_compaction.csv、data/lakehouse/_bench_nessie_timetravel.csv"],
              ["commit P50 随版本数线性劣化：58.6ms@100 → 210.4ms@10k（近段 P50 至 290ms），吞吐 15.6→4.4 commits/s，P99=474ms",
               "存储每版本 +4 对象/+213KB，10⁴ 版本共 40,001 对象/2,076MB（Iceberg metadata.json 随快照数膨胀）",
               "at-hash 解析恒定 O(1)：深度 10/100/1k/5k/9999 均 P50 10-16ms，与版本深度无关",
               "版本化读分层：compaction 后 HEAD 读 ~0.6s（压缩前 58.6s→0.37s，158×），未压缩历史态分钟级，at-hash 解析 ~26ms",
               "Iceberg 快照层 FOR TIMESTAMP 早于唯一快照报 No version history —— 完整版本化语义由 Nessie commit 层承载"])
    commits = ve[ve.stage == "commit"]
    miles = ve[ve.stage == "milestone"]
    resol = ve[ve.stage == "resolve"]
    sheet_data(wb, "commit明细", ["i", "commit_ms"], commits[["i", "commit_ms"]].values.tolist())
    ws = wb.create_sheet("里程碑", 1)
    ws.sheet_view.showGridLines = False
    heads = ["版本数", "commit P50(ms)", "commit均值(ms)", "累计对象数", "累计大小(MB)", "对象/版本", "KB/版本"]
    hdr_row(ws, heads, [9, 15, 14, 12, 13, 11, 11])
    for k, (_, mrow) in enumerate(miles.iterrows(), 2):
        a, b = 2, 2 + int(mrow["i"]) - 1  # cumulative window: commits 1..N
        ws.cell(k, 1, int(mrow["i"]))
        ws.cell(k, 2, f"=MEDIAN('commit明细'!B{a}:B{b})").number_format = "0.0"
        ws.cell(k, 3, f"=AVERAGE('commit明细'!B{a}:B{b})").number_format = "0.0"
        ws.cell(k, 4, int(mrow["n_objects"]))
        ws.cell(k, 5, round(mrow["bytes"] / 1048576, 1)).number_format = "0.0"
        ws.cell(k, 6, f"=ROUND(D{k}/A{k},1)").number_format = "0.0"
        ws.cell(k, 7, f"=ROUND(E{k}*1024/A{k},1)").number_format = "0.0"
        for j in (2, 3):
            ws.cell(k, j).font = KPI_FONT
            ws.cell(k, j).fill = KPI_FILL
    sheet_data(wb, "at-hash解析", ["深度", "resolve_ms", "meta_ms"],
               [[int(r_["i"]), r_["n_objects"], r_["bytes"]] for _, r_ in resol.iterrows()], kpi_cols=[2])
    sheet_data(wb, "压缩对照", list(comp.columns), comp.values.tolist(), kpi_cols=[4])
    sheet_data(wb, "时空旅行读", list(tt.columns), tt.values.tolist())
    save(wb, "03_版本化与版本爆炸.xlsx")


# ================= 04 基线系统对比 =================
def wb04():
    step4 = read_sectioned("_bench_step4_baselines.csv")
    neo = read_sectioned("_bench_baselines_neo4j.csv")
    neb = read_sectioned("_bench_baselines_nebula.csv")
    ts = read_sectioned("_bench_baselines_timescale.csv")
    gr = read_sectioned("_bench_graphrag.csv")

    wb = Workbook()
    wb.remove(wb.active)
    sheet_doc(wb,
              {"book": "04 六方基线系统对比（统一 8 场景回放负载）", "date": DATE},
              ["统一 8 场景（P1-P3 证据包 / P4-P6 状态区间 / P7-P8 拓扑绑定）对比六类引擎：Trino(全量/预物化)、DuckDB(全量/预物化)、"
               "Neo4j、NebulaGraph(1 metad+3 storaged 分布式)、TimescaleDB(raw/压缩 hypertable)；另附 LightRAG 检索式基线作可验证性反例。",
               "口径：Trino=elapsedTimeMillis(服务端)、Neo4j=server_ms(result_available+consumed)、Nebula/Timescale=client wall、"
               "DuckDB=本地 wall；热跑 P50/P95/P99 与 02 簿同口径（热跑第 5/9/10 位）。"],
              ["_bench_step4_baselines.csv、_bench_baselines_neo4j.csv、_bench_baselines_nebula.csv、"
               "_bench_baselines_timescale.csv、_bench_graphrag.csv"],
              ["证据包点查：Neo4j 最快（server P50 1-2ms，邻接遍历天然适配\"实体→证据\"点查）；Trino 预物化 28-50ms 次优",
               "状态区间线性过滤：DuckDB 全扫 14-78ms 最快；Neo4j≈DuckDB（图遍历不加速线性谓词过滤）；NebulaGraph $$.Claim 邻接全拉最慢（P50 299-467ms）",
               "拓扑聚合：TimescaleDB raw 3.5-6ms 与 Neo4j 2-3ms 最快档；NebulaGraph 属性过滤全扫 5.5s vs LOOKUP 索引 5ms 差千倍",
               "TimescaleDB 压缩 716MB→38MB（18.8×），点查持平或更快、批量 JOIN/聚合付解压代价；raw 存储 716MB 为 parquet 34MB 的 21×",
               "预物化价值随基线变慢/规模增大而放大（DuckDB 本地全扫已 <50ms 无感）；版本化是语义维度而非性能维度，DuckDB 无版本化/并发/湖仓共享",
               "LightRAG：1,710 声明（全量 0.11%）插入 24min≈1.2 声明/s（慢 TimescaleDB COPY 4 个数量级）；检索 P99 全>100ms；可验证计数审计 0/4 正确"])

    qids = ["P1", "P2", "P3", "P4", "P5", "P6", "P7", "P8"]

    def agg(sec, ti=0):
        t, h, rws = sec["tables"][ti]
        rowmap = {r_[0]: i + 2 for i, r_ in enumerate(rws)}  # sheet row by file order
        return h, rws, rowmap

    s4h, s4r, s4m = agg(step4)
    nh, ner, nem = agg(neo)
    bh, nbr, nbm = agg(neb)
    tsh, tsr, _ = agg(ts)  # timescale summary = tables[0] (metrics became kv)
    # timescale rows: raw block first, then compressed block (qid repeats across blocks)
    ts_var_idx = tsh.index("variant")
    ts_raw_row, ts_comp_row = {}, {}
    for i, r_ in enumerate(tsr):
        if r_[ts_var_idx] == "raw":
            ts_raw_row.setdefault(r_[0], i + 2)
        else:
            ts_comp_row[r_[0]] = i + 2

    ws = wb.create_sheet("六方对照汇总", 1)
    ws.sheet_view.showGridLines = False
    engines = ["Trino全量", "Trino预物化", "DuckDB全量", "DuckDB预物化", "Neo4j(server)", "NebulaGraph",
               "TimescaleDB(raw)", "TimescaleDB(压缩)"]
    heads = ["qid", "场景"] + [f"{n} P50" for n in engines] + [f"{n} P99" for n in engines]
    hdr_row(ws, heads, [7, 42] + [12] * 16)

    def ref(sheet, row, header, colname):
        return f"='{sheet}'!{get_column_letter(header.index(colname)+1)}{row}"

    labels = {r_[0]: r_[1] for r_ in ner}  # label from neo4j aggregate (step4 aggregate has none)
    for i, q in enumerate(qids, 2):
        ws.cell(i, 1, q)
        ws.cell(i, 2, labels[q])
        refs = [
            (ref("step4汇总", s4m[q], s4h, "trino_base_p50"), ref("step4汇总", s4m[q], s4h, "trino_base_p99")),
            (ref("step4汇总", s4m[q], s4h, "trino_pre_p50"), ref("step4汇总", s4m[q], s4h, "trino_pre_p99")),
            (ref("step4汇总", s4m[q], s4h, "duck_base_p50"), ref("step4汇总", s4m[q], s4h, "duck_base_p99")),
            (ref("step4汇总", s4m[q], s4h, "duck_pre_p50"), ref("step4汇总", s4m[q], s4h, "duck_pre_p99")),
            (ref("neo4j汇总", nem[q], nh, "neo4j_server_p50"), ref("neo4j汇总", nem[q], nh, "neo4j_server_p99")),
            (ref("nebula汇总", nbm[q], bh, "nebula_client_p50"), ref("nebula汇总", nbm[q], bh, "nebula_client_p99")),
            (ref("timescale汇总", ts_raw_row[q], tsh, "client_p50"),
             ref("timescale汇总", ts_raw_row[q], tsh, "client_p99")),
            (ref("timescale汇总", ts_comp_row[q], tsh, "client_p50"), ref("timescale汇总", ts_comp_row[q], tsh, "client_p99")),
        ]
        cc = 3
        for p50f, p99f in refs:
            if p50f:
                ws.cell(i, cc, p50f).number_format = "0.0"
            if p99f:
                ws.cell(i, cc + 1, p99f).number_format = "0.0"
            cc += 2
        for j in range(3, 3 + 16):
            ws.cell(i, j).font = KPI_FONT
            ws.cell(i, j).fill = KPI_FILL
    ws.freeze_panes = "C2"

    sheet_data(wb, "step4汇总", s4h, s4r)
    t, h4d, r4d = step4["tables"][1]
    sheet_data(wb, "step4明细", h4d, r4d)
    sheet_data(wb, "neo4j汇总", nh, ner)
    t, hn2, rn2 = neo["tables"][1]
    sheet_data(wb, "neo4j明细", hn2, rn2)
    sheet_data(wb, "nebula汇总", bh, nbr)
    t, hb2, rb2 = neb["tables"][1]
    sheet_data(wb, "nebula明细", hb2, rb2)
    sheet_kv(wb, "timescale指标", ts["kv"])
    sheet_data(wb, "timescale汇总", tsh, tsr)
    t, htd, rtd = ts["tables"][1]
    sheet_data(wb, "timescale明细", htd, rtd)
    sheet_kv(wb, "graphrag指标", gr["kv"])
    t, hg, rg = gr["tables"][0]
    sheet_data(wb, "graphrag汇总", hg, rg, kpi_cols=[4, 5, 6])
    t, ha, ra = gr["tables"][1]
    sheet_data(wb, "graphrag审计", ha, ra)
    save(wb, "04_基线系统对比.xlsx")


# ================= 05 消融实验 =================
def wb05():
    sec = read_sectioned("_bench_ablation_incremental.csv")
    tA, hA, rA = sec["tables"][0]
    tB, hB, rB = sec["tables"][1]
    wb = Workbook()
    wb.remove(wb.active)
    sheet_doc(wb,
              {"book": "05 消融实验：增量索引 vs delta 读 vs 全量重算", "date": DATE},
              ["三路径同语义对照，剥离增量索引贡献：增量索引读（tsg.topo_index 2,020 行点查）/ delta 读（版本谓词过滤 claims）/ "
               "全量重算（GROUP BY 全历史）。A 段 10³ 规模（claims 1.58M 行，N∈{100,500,1000,2019}，3 次中位）；B 段 10⁴ 规模（topo_versions_load 20 万行/10k 快照）。",
               "elapsed=Trino 端到端（含 HTTP/Iceberg 元数据规划底噪 ≥180ms），wall=split 累计真实计算。"],
              ["data/lakehouse/_bench_ablation_incremental.csv（A/B 两段）"],
              ["A 段：索引点查 wall 5-8ms vs 全量重算 wall 133-158ms，真实计算削减 ~26×；elapsed 底噪掩盖 O(N) 差距（比值仅 1.3-2.1×）",
               "A 段结构性证据：delta 读 wall 120-146ms ≈ 全量重算 —— claims 无版本聚簇、谓词不剪枝，无索引湖仓上\"增量读\"同样退化为全表扫描",
               "B 段：全量重算 elapsed 2625ms vs 增量维护 commit（步骤 3 实测 P50 210.4ms@10k）→ 相对全量重算 ≈12.5×，达成 §4.3 \"≥10×\" 指标",
               "B 段 delta 读 elapsed 2299ms 中 wall 仅 9ms = 元数据规划主导（冷态先导 count(*) 272s、热态消失）"])
    ws = sheet_data(wb, "A段_千版本规模", hA, rA, kpi_cols=[8])
    for i in range(2, 2 + len(rA)):
        ws[f"H{i}"] = f"=ROUND(B{i}/F{i},2)"
        ws[f"H{i}"].number_format = "0.00"
    sheet_data(wb, "B段_万版本规模", hB, rB, kpi_cols=[3])
    save(wb, "05_消融实验.xlsx")


# ================= 06 理论实验 P1/P2 =================
def wb06():
    p1 = read_plain("_bench_p1_alignment.csv")
    p2 = read_plain("_bench_p2_ds_fusion.csv")
    ev = p2[p2.event_id.apply(lambda x: str(x).isdigit())].copy()
    cfmask = p2.event_id.apply(
        lambda x: (lambda f: f is not None and f != int(f))(
            (lambda v: float(v) if str(v).replace(".", "", 1).isdigit() else None)(x)))
    cf = p2[cfmask].iloc[:, :4].copy()
    cf.columns = ["conflict_frac", "bel_final", "monotonic_ratio", "bel_final_gated"]
    wb = Workbook()
    wb.remove(wb.active)
    sheet_doc(wb,
              {"book": "06 理论实验：P1 对齐失真预算 / P2 D-S 证据融合", "date": DATE},
              ["P1：B 侧信号受控时移 δ 注入对齐失真，测联合查询语义一致率 C(δ)，对照漂移预算理论下界 C ≥ P(err0 ≤ ε−m_δ)"
               "（三角不等式 Lipschitz 均值模型，ε=金标准残差 P90）。52k 配对（kelmarsh_1×kelmarsh_2 同场相邻机组，err0 均值 0.72/ε=1.65 m/s）。",
               "设计教训（f(D) 适用域首个经验刻画）：跨场残差由空间差异主导会淹没时移漂移 —— 查询残差须与失真同量级。",
               "P2：CARE A 场 5 异常事件窗功率证据 D-S binary 融合，同向闭式 bel=1-∏(1-s_i)、Dempster 顺序合成递推；"
               "s=clip(1−pw_pu,0,0.99)（CARE 功率为匿名化标幺 [0,1]）；并测反向证据冲突分数对融合的破坏与门控恢复。"],
              ["data/lakehouse/_bench_p1_alignment.csv（δ∈{0,10,20,30,60}min）",
               "data/lakehouse/_bench_p2_ds_fusion.csv（5 事件 + 冲突/门控 4 档）"],
              ["P1：C(δ)=0.900/0.874/0.844/0.824/0.775 单调衰减，理论下界 5/5 成立（间隙 0.03-0.13）；δ*(C≥0.85)≈10min、δ*(C≥0.80)≈20min",
               "P1 口径：C(0)=0.900 为 ε=P90 构造性上限；相对保持率 C(δ)/C(0)≥0.95 → δ*≈10min（97.1%）",
               "P2：5 事件 s̄=0.156-0.602 低/中/高三档，单调性 100%，闭式 vs 递推 ρ 误差 mean 1.0%/max 2.0%",
               "P2 冲突：反向证据分数 10/30/50% → bel 0.52/≈0/≈0，单调比例 90.1/68.7/56.3%；门控恢复 0.98/0.62/0.19 —— 冲突感知门控必要"])
    ws = sheet_data(wb, "P1对齐一致性", list(p1.columns), p1.values.tolist(), kpi_cols=[5, 6])
    ws.cell(1, 7, "相对保持率C(δ)/C(0)")
    ws.cell(1, 7).font = HDR_FONT
    ws.cell(1, 7).fill = HDR_FILL
    for i in range(2, 2 + len(p1)):
        c = ws.cell(i, 7, f"=ROUND(E{i}/$E$2,3)")
        c.number_format = "0.000"
        c.font = KPI_FONT
        c.fill = KPI_FILL
    ws.column_dimensions["G"].width = 20
    sheet_data(wb, "P2融合主表",
               ["event_id", "label", "n_evidence", "s_mean", "bel_final", "rho_measured", "rho_theory", "monotonic"],
               [[int(r_[0]), r_[1], int(r_[2]), round(float(r_[3]), 4), round(float(r_[4]), 4),
                 round(float(r_[5]), 4), round(float(r_[6]), 4), r_[7]] for _, r_ in ev.iterrows()],
               kpi_cols=[6, 7])
    sheet_data(wb, "P2冲突与门控", list(cf.columns),
               [[round(float(a), 2), round(float(b), 4), round(float(c), 4), round(float(d), 4)]
                for a, b, c, d in cf.values.tolist()], kpi_cols=[2, 3, 4])
    save(wb, "06_理论实验P1_P2.xlsx")


# ================= 07 ERA5 跨源对齐 =================
def wb07():
    df = read_plain("_bench_era5_alignment.csv")
    wb = Workbook()
    wb.remove(wb.active)
    sheet_doc(wb,
              {"book": "07 ERA5↔SCADA 时空对齐实验（t8）", "date": DATE},
              ["ERA5 再分析（UK 273 / DE 1073 格点，8784h/2020）与 Kelmarsh(6 台)/Penmanshiel(14 台) SCADA 风速的跨源对齐："
               "E1a 10min asof 逐机组、E1b 小时均值聚合、E2 滞后扫描（时钟偏差检测）、E3 双线性 vs 最近邻插值。",
               "站点对齐：Kelmarsh(52.408,-0.895)→格点(52.5,-1.0)；Penmanshiel(55.90,-2.52)→格点(56.0,-2.5)。"],
              ["data/lakehouse/_bench_era5_alignment.csv（68 行：E1a 20 / E1b 20 / E2 26 / E3 2）"],
              ["E1a 逐机组 r=0.833-0.898；E1b 小时均值 r=0.849-0.919（聚合平滑湍流噪声），跨机组站点聚合→0.93",
               "E2 滞后扫描峰值 lag=-1h 但与 0h 差 ≤0.005 = 无时钟偏差；残余是 SCADA 区间端点时间戳 vs ERA5 瞬时场半小时相位",
               "E3 双线性 vs 最近邻 r：kelmarsh 0.930/0.928、penmanshiel 0.882/0.868（复杂地形增益大）；正 bias（轮毂高 vs 10m 风切变）1.65/0.91 m/s",
               "ERA5 声明已纳入 TSG（17,568 条，confidence=0.9 先验 + q_accuracy=t8 实测 r）"])
    df = df.sort_values("exp", kind="stable")  # group experiments into contiguous blocks
    sheet_data(wb, "对齐明细", list(df.columns), df.values.tolist(), kpi_cols=[7])
    ws = wb.create_sheet("实验汇总", 1)
    ws.sheet_view.showGridLines = False
    heads = ["实验", "机组/配对组数", "n_pairs合计", "r均值", "r最小", "r最大", "耗时中位(ms)"]
    hdr_row(ws, heads, [13, 14, 13, 10, 10, 10, 14])
    spans = group_spans(df.exp)
    for i, (e, (st, cnt)) in enumerate(spans.items(), 2):
        a, b = 2 + st, 2 + st + cnt - 1
        ws.cell(i, 1, e)
        ws.cell(i, 2, cnt)
        ws.cell(i, 3, f"=SUM('对齐明细'!F{a}:F{b})").number_format = "#,##0"
        ws.cell(i, 4, f"=AVERAGE('对齐明细'!G{a}:G{b})").number_format = "0.000"
        ws.cell(i, 5, f"=MIN('对齐明细'!G{a}:G{b})").number_format = "0.000"
        ws.cell(i, 6, f"=MAX('对齐明细'!G{a}:G{b})").number_format = "0.000"
        ws.cell(i, 7, f"=MEDIAN('对齐明细'!J{a}:J{b})").number_format = "0"
        for j in (4, 5, 6):
            ws.cell(i, j).font = KPI_FONT
            ws.cell(i, j).fill = KPI_FILL
    save(wb, "07_ERA5跨源对齐.xlsx")


if __name__ == "__main__":
    wb01(); wb02(); wb03(); wb04(); wb05(); wb06(); wb07()
    print("all done")
