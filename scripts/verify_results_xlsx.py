# -*- coding: utf-8 -*-
"""Verify summary-sheet formulas in paper/results/*.xlsx via recursive evaluation."""
import re
import math
import statistics
from glob import glob
import os
from openpyxl import load_workbook
from openpyxl.utils import get_column_letter, column_index_from_string

OUT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "paper", "results")
RANGE = re.compile(r"(?:'([^']+)'|([A-Za-z0-9_]+))?!\$?([A-Z]+)\$?(\d+)(?::\$?([A-Z]+)\$?(\d+))?")
RANGE_TXT = r"(?:'[^']+'|[A-Za-z0-9_]+)?!\$?[A-Z]+\$?\d+(?::\$?[A-Z]+\$?\d+)?"


def xround(x, n=0):
    return math.floor(abs(x) * 10 ** n + 0.5) / 10 ** n * (1 if x >= 0 else -1)


class Evaluator:
    def __init__(self, wb):
        self.wb = wb
        self.cache = {}

    def get(self, sh, r, c):
        key = (sh, r, c)
        if key in self.cache:
            return self.cache[key]
        v = self.wb[sh].cell(r, c).value
        if isinstance(v, str) and v.startswith("="):
            self.cache[key] = None  # cycle guard
            self.cache[key] = self.eval_formula(sh, v)
        else:
            self.cache[key] = v
        return self.cache[key]

    def num(self, sh, ref):
        m = re.fullmatch(r"\$?([A-Z]+)\$?(\d+)", ref)
        v = self.get(sh, int(m.group(2)), column_index_from_string(m.group(1)))
        return 0.0 if v is None or v == "" else float(v)

    def range_vals(self, sh, txt):
        m = RANGE.fullmatch(txt.strip())
        sh = m.group(1) or m.group(2) or sh
        c1, r1 = column_index_from_string(m.group(3)), int(m.group(4))
        c2 = column_index_from_string(m.group(5)) if m.group(5) else c1
        r2 = int(m.group(6)) if m.group(6) else r1
        vals = []
        for r in range(r1, r2 + 1):
            for c in range(c1, c2 + 1):
                v = self.get(sh, r, c)
                if v is not None and v != "":
                    vals.append(float(v))
        return vals

    FUNCS = {"MEDIAN": statistics.median, "AVERAGE": lambda l: sum(l) / len(l),
             "SUM": sum, "MIN": min, "MAX": max, "SMALL": lambda l, k: sorted(l)[int(k) - 1]}

    def eval_formula(self, sheet, formula):
        f = formula.lstrip("=")

        def repl_func(m):
            fn, rngtxt, k = m.group(1).upper(), m.group(2), m.group(3)
            vals = self.range_vals(sheet, rngtxt)
            return repr(self.FUNCS[fn](vals, float(k)) if fn == "SMALL" else self.FUNCS[fn](vals))

        f = re.sub(r"(MEDIAN|AVERAGE|SUM|MIN|MAX|SMALL)\(\s*(" + RANGE_TXT + r")\s*(?:,\s*([\d.]+)\s*)?\)",
                   repl_func, f, flags=re.IGNORECASE)

        def repl_cell(m):
            sh = m.group(1) or m.group(2) or sheet
            return repr(self.num(sh, m.group(3) + m.group(4)))

        f = re.sub(RANGE.pattern + r"(?![\d:])", repl_cell, f)
        f = re.sub(r"(?<![!\w:])\$?([A-Z]{1,3})\$?(\d+)(?![\d(:])",
                   lambda m: repr(self.num(sheet, m.group(1) + m.group(2))), f)
        return eval(f, {"__builtins__": {}}, {"ROUND": xround})


errors = []
for path in sorted(glob(os.path.join(OUT, "*.xlsx"))):
    name = os.path.basename(path)
    wb = load_workbook(path)
    ev = Evaluator(wb)
    nf = 0
    for ws in wb.worksheets:
        for row in ws.iter_rows():
            for c in row:
                if isinstance(c.value, str) and c.value.startswith("="):
                    try:
                        ev.eval_formula(ws.title, c.value)
                        nf += 1
                    except Exception as e:
                        errors.append(f"{name}!{ws.title}!{c.coordinate}: {c.value} -> {type(e).__name__} {e}")
    print(f"{name}: {nf} formulas OK")

    def v(sheet, r, c):
        return ev.get(sheet, r, c)

    if name == "01_入库与JOIN基准.xlsx":
        ws = wb["JOIN汇总"]
        print("  " + ", ".join(f"{ws.cell(r,1).value}={v('JOIN汇总',r,3):.0f}ms" for r in range(2, 7)))
    if name == "02_TSG回放与预物化.xlsx":
        b50 = [v("预物化汇总", r, 4) for r in range(2, 18, 2)]
        p50 = [v("预物化汇总", r, 4) for r in range(3, 18, 2)]
        b99 = [v("预物化汇总", r, 6) for r in range(2, 18, 2)]
        p99 = [v("预物化汇总", r, 6) for r in range(3, 18, 2)]
        sp50 = [v("预物化汇总", r, 7) for r in range(3, 18, 2)]
        sp99 = [v("预物化汇总", r, 8) for r in range(3, 18, 2)]
        print(f"  baseline P50 {min(b50):.0f}-{max(b50):.0f} / P99 {min(b99):.0f}-{max(b99):.0f}")
        print(f"  precached P50 {min(p50):.0f}-{max(p50):.0f} / P99 {min(p99):.0f}-{max(p99):.0f}"
              f"  speedupP50 {min(sp50)}-{max(sp50)}x  speedupP99 {min(sp99)}-{max(sp99)}x")
        if not (27 <= min(p50) and max(p50) <= 48 and 50 <= min(p99) and max(p99) <= 117):
            errors.append("02 precached range mismatch")
        if not (4.5 <= min(sp50) and max(sp50) <= 10.6 and 2.0 <= min(sp99) and max(sp99) <= 11):
            errors.append("02 speedup range mismatch")
    if name == "03_版本化与版本爆炸.xlsx":
        ws = wb["里程碑"]
        vals = [(ws.cell(r, 1).value, v("里程碑", r, 2)) for r in range(2, 8)]
        print("  commit P50: " + ", ".join(f"{n}:{x:.1f}ms" for n, x in vals))
        if abs(vals[0][1] - 58.6) > 1 or abs(vals[-1][1] - 210.4) > 1:
            errors.append("03 milestone medians off")
    if name == "04_基线系统对比.xlsx":
        ws = wb["六方对照汇总"]
        for r in (2, 5, 9):
            vals = [v("六方对照汇总", r, c) for c in range(3, 19)]
            print(f"  {ws.cell(r,1).value}: " + " ".join(f"{x:.1f}" for x in vals))
        hdr = [ws.cell(1, c).value for c in range(3, 19)]
        if any(x is None for x in vals):
            errors.append("04 six-way has None cells")
    if name == "05_消融实验.xlsx":
        ws = wb["A段_千版本规模"]
        print("  ratio_rebuild: " + ", ".join(f"{v('A段_千版本规模',r,8):.2f}" for r in range(2, 6)))
    if name == "06_理论实验P1_P2.xlsx":
        ret = [v("P1对齐一致性", r, 7) for r in range(2, 7)]
        print(f"  C(d)/C(0): {[round(x,3) for x in ret]}")
        if abs(ret[-1] - 0.861) > 0.01:
            errors.append("06 retention off")
    if name == "07_ERA5跨源对齐.xlsx":
        ws = wb["实验汇总"]
        print("  " + ", ".join(f"{ws.cell(r,1).value}: r={v('实验汇总',r,4):.3f} [{v('实验汇总',r,5):.3f},{v('实验汇总',r,6):.3f}]"
                               for r in range(2, 6)))

print()
if errors:
    print("ERRORS:")
    for e in errors:
        print(" ", e)
else:
    print("ALL FORMULA CHECKS PASSED")
