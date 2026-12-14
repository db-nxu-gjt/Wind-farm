# -*- coding: utf-8 -*-
"""P2 D-S 证据融合收敛实验 (方案 §4.4 步骤5 / 创新点3 / Q1-3 置信度传播)。

用 CARE A 场故障事件窗功率样本构造多源证据, 验证 Dempster-Shafer 融合下:
  (1) 单调性: 同向证据下融合置信度 bel_n 随证据数 n 单调不减 (P2 命题)
  (2) 收敛速率: 1-bel_n 几何收敛, 实测 ρ (log 域拟合) vs 理论 ρ=exp(E[ln(1-s_i)])
  (3) 冲突行为: 注入反向证据产生冲突因子 K>0, 收敛放缓; 质量门控 (低质量反向证据
      按 q∈[0,0.5] 降权) 恢复置信度 —— 质量标签→置信度传播的实证
证据支持度: s_i = clip(1 - pw_i_pu, 0, 0.99), pw_pu = power_30_avg (Grid power 实际有功,
    CARE 匿名化后为归一化标幺 [0,1], 1.0=额定; 故障窗功率远低于额定 → 高支持度)。
    2026-10-27 核验修正 (scripts/verify_care_power.py): 原 P2 取 power_29_avg 系错列
    (feature_description: power_29 = "Possible grid active power" 可用容量, power_30 =
    "Grid power" 实际有功), 且基线池为事件窗自池化 (P75≈0 致 s 为噪声驱动) ——
    核验证实两列均为 [0,1] 归一化标幺 (max=1.0), 事件窗 p30_mean 0.09-0.48 并非≈0;
    换正确列 + 物理式 s, D-S 机制验证 (单调/收敛/门控) 逻辑不变。
D-S binary 证据: m(F)=s, m(Θ)=1-s; 同向合成闭式 bel = 1-∏(1-s_i)
输出: data/lakehouse/_bench_p2_ds_fusion.csv
"""
import csv
import math
import random
import re
import statistics

from build_tsg import run_trino

N_EVID = 100      # 每事件证据数上限
REPEATS = 50
OUT = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1\data\lakehouse\_bench_p2_ds_fusion.csv"


def pull_events():
    """A 场: event_info × datasets union, 事件窗功率样本"""
    _, tbls, _ = run_trino("SHOW TABLES FROM iceberg.care LIKE 'wind_farm_a_datasets_%'")
    cols = None
    parts = []
    for (t,) in tbls:
        if cols is None:
            _, cs, _ = run_trino(f"SHOW COLUMNS FROM iceberg.care.{t}")
            cols = [c[0] for c in cs]
        pwc = max((c for c in cols if re.fullmatch(r"power_\d+_avg", c)),
                  key=lambda c: int(re.search(r"\d+", c).group()))  # power_30_avg = Grid power (实际有功)
        parts.append(f"SELECT \"time_stamp\" AS ts, \"{pwc}\" AS pw FROM iceberg.care.{t}")
    ds = "\nUNION ALL\n".join(parts)
    sql = f"""
SELECT e.event_id AS eid, e.event_label AS label, d.pw
FROM (SELECT event_id, event_label, cast(event_start AS timestamp) t0,
             cast(event_end AS timestamp) t1
      FROM iceberg.care.wind_farm_a_event_info) e
JOIN ({ds}) d ON d.ts BETWEEN e.t0 AND e.t1
WHERE d.pw IS NOT NULL AND d.pw >= 0
ORDER BY eid, ts"""
    _, rows, _ = run_trino(sql)
    ev = {}
    for eid, label, pw in rows:
        ev.setdefault((eid, label), []).append(float(pw))
    return ev


def ds_step(mF, mNF, mTh, s=None, r=None):
    """Dempster 顺序合成一步: 新证据支持 F (m(F)=s) 或 ¬F (m(¬F)=r)
    冲突 K = mF·r (F∩¬F=∅); 反向时 F 质量按 (1-r) 保留"""
    if s is not None:
        k = mNF * s
        f = mF * s + mF * (1 - s) + mTh * s
        nf = mNF * s
        th = mTh * (1 - s)
    else:
        k = mF * r
        f = mF * (1 - r)
        nf = mNF * r + mNF * (1 - r) + mTh * r
        th = mTh * (1 - r)
    z = 1 - k
    return f / z, nf / z, th / z


def fuse(seq):
    """同向证据序列 → bel 曲线 (闭式)"""
    bel, out = 0.0, []
    for s in seq:
        bel = 1 - (1 - bel) * (1 - s)
        out.append(bel)
    return out


def fuse_conflict(evid, frac, rng, gate=False):
    """注入 frac 比例反向证据; gate=True 时反向证据按 q~U(0,0.5) 降权"""
    mF, mNF, mTh = 0.0, 0.0, 1.0
    bels, ksum = [], 0.0
    for s in evid:
        if rng.random() < frac:
            r = s if not gate else s * rng.uniform(0.0, 0.5)
            mF, mNF, mTh = ds_step(mF, mNF, mTh, r=r)
        else:
            mF, mNF, mTh = ds_step(mF, mNF, mTh, s=s)
        bels.append(mF)
    return bels


def rho_fit(bels):
    """log(1-bel_n) 对 n 线性拟合 → 收敛速率 ρ"""
    ys = [1 - b for b in bels]
    pts = [(n + 1, y) for n, y in enumerate(ys) if y > 1e-12]
    if len(pts) < 5:
        return 0.0
    xs = [p[0] for p in pts]
    ys = [math.log(p[1]) for p in pts]
    mx, my = statistics.mean(xs), statistics.mean(ys)
    b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum((x - mx) ** 2 for x in xs)
    return min(math.exp(b), 1.0)


def main():
    random.seed(7)
    ev = pull_events()
    anom = {k: v for k, v in ev.items() if "normal" not in k[1].lower() and len(v) >= 10}
    norm = {k: v for k, v in ev.items() if "normal" in k[1].lower() and len(v) >= 10}
    print(f"A 场事件: 异常 {len(anom)} / 正常 {len(norm)} (有样本)", flush=True)

    def evids(pws):
        # 归一化标幺 (1.0=额定): 深度故障功率→0 → s 高; 满发 → s 低; 0.99 饱和
        return [min(max(1.0 - pw, 0.0), 0.99) for pw in pws][:N_EVID]

    print("\n== (1)+(2) 同向融合: 单调性 + 收敛速率 ==", flush=True)
    recs = []
    for (eid, label), pws in sorted(anom.items())[:8]:
        s = evids(pws)
        if len(s) < 10:
            continue
        curves = [fuse(rng_s := random.sample(s, len(s))) for _ in range(REPEATS)]
        mono = all(all(c[i] <= c[i + 1] + 1e-12 for i in range(len(c) - 1)) for c in curves)
        rho_t = math.exp(statistics.mean(math.log(1 - x) for x in s))
        rho_m = statistics.mean(rho_fit(c) for c in curves)
        recs.append((eid, label[:24], len(s), statistics.mean(s), curves[0][-1], rho_m, rho_t, mono))
        print(f"  ev{eid} n={len(s):3d} s̄={statistics.mean(s):.3f} bel_final={curves[0][-1]:.4f} "
              f"ρ实测={rho_m:.4f} ρ理论={rho_t:.4f} 单调={mono}", flush=True)
    mono_all = all(r[7] for r in recs)
    gaps = [abs(r[5] - r[6]) / r[6] for r in recs if r[6] > 0]
    print(f"单调性: {'100% 成立' if mono_all else '存在违例'}  "
          f"ρ 相对误差 mean={statistics.mean(gaps):.1%} max={max(gaps):.1%}", flush=True)

    print("\n== (3) 冲突注入 + 质量门控 (最大事件) ==", flush=True)
    eid0, s0 = None, None
    for (eid, label), pws in sorted(anom.items(), key=lambda kv: -len(kv[1])):
        s0 = evids(pws)
        if len(s0) >= 50:
            eid0 = eid
            break
    rng = random.Random(11)
    print(f"  事件 ev{eid0}, n={len(s0)} 证据", flush=True)
    print(f"  {'反向比例':>8} {'bel终值':>10} {'单调比例':>10} {'门控后bel':>10}", flush=True)
    gate_rows = []
    for frac in (0.0, 0.1, 0.3, 0.5):
        runs = [fuse_conflict(s0, frac, rng) for _ in range(30)]
        bel = statistics.mean(c[-1] for c in runs)
        mono = statistics.mean(
            sum(1 for i in range(len(c) - 1) if c[i] <= c[i + 1] + 1e-12) / (len(c) - 1)
            for c in runs)
        runs_g = [fuse_conflict(s0, frac, rng, gate=True) for _ in range(30)]
        bel_g = statistics.mean(c[-1] for c in runs_g)
        gate_rows.append((frac, bel, mono, bel_g))
        print(f"  {frac:8.0%} {bel:10.4f} {mono:10.1%} {bel_g:10.4f}", flush=True)

    with open(OUT, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow("event_id,label,n_evidence,s_mean,bel_final,rho_measured,rho_theory,monotonic".split(","))
        w.writerows(recs)
        w.writerow([])
        w.writerow("conflict_frac,bel_final,monotonic_ratio,bel_final_gated".split(","))
        w.writerows(gate_rows)
    print("\nP2 DS FUSION BENCH DONE", flush=True)


if __name__ == "__main__":
    main()
