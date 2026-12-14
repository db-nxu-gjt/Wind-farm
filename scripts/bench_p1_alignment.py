# -*- coding: utf-8 -*-
"""P1 对齐失真注入实验 (方案 §4.4 步骤5 / 创新点3 / Q1-3 "对齐到多准才够用")。

受控注入跨源时间对齐失真: B 侧风速信号时移 δ 分钟 (模拟时钟漂移/对齐映射偏差),
测联合查询语义一致率 C(δ), 对照漂移预算 (Lipschitz 均值) 理论下界:
  联合查询: kelmarsh_1 x penmanshiel_01 2022 同时刻风速比较 (10min 网格等值 JOIN)
  err0(t) = |ws_A(t) - ws_B(t)|      金标准残差
  errδ(t) = |ws_A(t) - ws_B(t+δ)|    失真后残差
  ε       = quantile(err0, 0.9)      一致性阈值 = 金标准噪声 P90
  m_δ     = E|ws_B(t+δ) - ws_B(t)|   漂移预算 (信号均值漂移模型)
  C(δ)    = P(errδ <= ε)             语义一致率 (实测)
  下界    = P(err0 <= ε - m_δ)       三角不等式: errδ <= err0 + m_δ
预期: 实测 C(δ) 落在理论界之上, 由曲线读出 δ*(C*) = 满足一致率要求的容许失真。
输出: data/lakehouse/_bench_p1_alignment.csv
"""
import csv
import statistics

from build_tsg import run_trino

# 同场相邻机组: 跨场残差(空间差异~3m/s)会淹没时移漂移(~1m/s), 语义一致率对失真不敏感
A = "iceberg.kelmarsh.turbine_data_kelmarsh_1_2022_01_01_2023_01_01_228"
B = "iceberg.kelmarsh.turbine_data_kelmarsh_2_2022_01_01_2023_01_01_229"
# δ 取格距 10min 的倍数: B 表时间戳全在网格上, 时移自 JOIN 仅整格有配对
DELTAS = (0, 10, 20, 30, 60)
OUT = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1\data\lakehouse\_bench_p1_alignment.csv"


def q(delta):
    return f"""
SELECT a."wind speed (m/s)" AS ws_a, b."wind speed (m/s)" AS ws_b0,
       d."wind speed (m/s)" AS ws_bd
FROM {A} a
JOIN {B} b ON a."date and time" = b."date and time"
JOIN {B} d ON d."date and time" = date_add('minute', {delta}, b."date and time")
WHERE a."wind speed (m/s)" IS NOT NULL AND b."wind speed (m/s)" IS NOT NULL
  AND d."wind speed (m/s)" IS NOT NULL"""


def fetch(delta):
    _, rows, _ = run_trino(q(delta))
    return [(float(r[0]), float(r[1]), float(r[2])) for r in rows]


def quantile(xs, p):
    s = sorted(xs)
    return s[min(len(s) - 1, int(p * len(s)))]


def main():
    print(f"P1 对齐失真注入: A=kelmarsh_1 B=kelmarsh_2 (同场相邻机组, 2022, 10min) δ∈{DELTAS}", flush=True)
    base = fetch(0)
    err0 = [abs(a - b0) for a, b0, _ in base]
    eps = quantile(err0, 0.9)
    print(f"配对样本 n={len(base)}  金标准残差 err0: mean={statistics.mean(err0):.4f} "
          f"P50={quantile(err0, .5):.4f} ε(P90)={eps:.4f} m/s", flush=True)

    recs = []
    for d in DELTAS:
        rows = fetch(d)
        errd = [abs(a - bd) for a, _, bd in rows]
        m = statistics.mean(abs(bd - b0) for _, b0, bd in rows)
        c = sum(1 for e in errd if e <= eps) / len(errd)
        bound = sum(1 for e in err0 if e <= eps - m) / len(err0)
        recs.append((d, d / 10.0, len(rows), m, c, max(bound, 0.0)))
        flag = "OK" if c >= max(bound, 0.0) - 1e-9 else "VIOLATE"
        print(f"δ={d:3d}min D={d / 10:.1f} m_δ={m:.4f} C(δ)={c:.4f} 下界={max(bound, 0.0):.4f} {flag}",
              flush=True)

    with open(OUT, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow("delta_min,D_norm,n_pairs,drift_budget_m,semantic_consistency_C,theoretical_lower_bound".split(","))
        w.writerows(recs)
    def dstar(ct):
        return next((r[0] for r in recs if r[0] > 0 and r[4] >= ct), None)
    print(f"\n容许失真: δ*(C≥0.85)={dstar(0.85)}min  δ*(C≥0.80)={dstar(0.80)}min  "
          f"δ*(C≥0.78)={dstar(0.78)}min", flush=True)
    print("P1 ALIGNMENT BENCH DONE", flush=True)


if __name__ == "__main__":
    main()
