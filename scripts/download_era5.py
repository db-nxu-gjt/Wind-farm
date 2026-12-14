# -*- coding: utf-8 -*-
"""ERA5 再分析数据下载 (方案 §4.1 跨源对齐外部源)。

- 凭据: 硬编码 CDS API Key (用户已删除 ~/.cdsapirc, 勿重建)
- 网络: CDS 直连可达 (代理节点对该域名 TLS 握手失败), 显式绕过系统代理
- 负载: 2020 全年小时级, 变量 10m u/v 风速分量 + 2m 温度, 0.25° 网格
  UK bbox [57,-3,52,0] (Kelmarsh 52.4N/-0.9W, Penmanshiel 55.9N/-2.5W)
  DE bbox [55,6,48,15] (CARE 德国西北部; area 格式 N,W,S,E — 曾写反致经度环绕 361°)
- 请求格式 (探针实证 2026-10-23): year/month/day 键 + product_type=['reanalysis']
  必须显式给出 — 缺省时服务端按全部产品类型 (含 ensemble, number=all) 展开,
  同月多日期即触发 MARS "Duplicate value for month"; 跨月日期不受影响
- 执行模型: **顺序提交** — 并发提交即被拒 ("request data sequentially", 实测 54 拒)
- 粒度: 自适应二分 — cost 403 ("cost limits exceeded") 时自动拆半, 下探到可行粒度
  (实证: 月度 2,232 fields 通过, 半年 13,392 fields 被拒; 限额在两者之间)
- 用法:
  python download_era5.py --verify   # 最小请求验证凭据+许可 (单点单日)
  python download_era5.py            # 顺序下载, 断点续传, 自动拆分
"""
import os
import sys
import time

# CDS 直连可达 (实测 200/1s; 代理节点对该域名 TLS 握手失败), 显式绕过系统代理
os.environ["NO_PROXY"] = "*"
os.environ.pop("HTTPS_PROXY", None)
os.environ.pop("HTTP_PROXY", None)

import cdsapi

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(BASE, "data", "era5")
DATASET = "reanalysis-era5-single-levels"
VARS = ["10m_u_component_of_wind", "10m_v_component_of_wind", "2m_temperature"]

UK = [57, -3, 52, 0]
DE = [55, 6, 48, 15]
DAYS = [f"{d:02d}" for d in range(1, 32)]  # MARS 自动跳过不存在的年月日组合
HOURS = [f"{h:02d}:00" for h in range(24)]


def req(area, months):
    # y/m/d 规范键 + 显式 product_type (根因见文件头); 不给 download_format, 直接落单个 .nc
    return dict(
        product_type=["reanalysis"],
        variable=VARS, year=["2020"], month=months,
        day=DAYS, time=HOURS, area=area, grid=[0.25, 0.25], data_format="netcdf")


def client():
    return cdsapi.Client(url="https://cds.climate.copernicus.eu/api",
                         key="3a5b3594-c2b9-4b6d-8547-062f0c6bc680",
                         timeout=120, quiet=False)


def verify():
    """最小请求: 单点 2 天 1 变量, 验证凭据与许可"""
    os.makedirs(OUT, exist_ok=True)
    dst = os.path.join(OUT, "era5_verify.nc")
    client().retrieve(DATASET, dict(
        product_type=["reanalysis"], variable=["2m_temperature"],
        year=["2020"], month=["01"], day=["01"], time=["00:00", "06:00"],
        area=[52.5, -1.0, 52.25, -0.75], grid=[0.25, 0.25],
        data_format="netcdf")).download(dst)
    print(f"VERIFY OK ({os.path.getsize(dst)} B) — 凭据与 ERA5 许可均有效", flush=True)


def fname(tag, months):
    return f"era5_{tag}_2020{months[0]}-{months[-1]}.nc"


def main_seq():
    os.makedirs(OUT, exist_ok=True)
    halves = [[f"{m:02d}" for m in range(a, a + 6)] for a in (1, 7)]
    jobs = [("uk", UK, h) for h in halves] + [("de", DE, h) for h in halves]
    cl = client()
    missing, fails = [], {}
    idx = 0
    while idx < len(jobs):
        tag, area, months = jobs[idx]
        name = fname(tag, months)
        dst = os.path.join(OUT, name)
        if os.path.exists(dst) and os.path.getsize(dst) > 0:
            print(f"[{name}] 已存在, 跳过", flush=True)
            idx += 1
            continue
        label = f"{tag} {months[0]}-{months[-1]}"
        try:
            print(f"[{label}] 提交 ({time.strftime('%H:%M:%S')})", flush=True)
            cl.retrieve(DATASET, req(area, months)).download(dst)
            print(f"[{label}] 完成 ({os.path.getsize(dst) / 1048576:.1f} MB)", flush=True)
            idx += 1
        except Exception as e:
            msg = str(e)
            if "cost limits" in msg and len(months) > 1:
                mid = len(months) // 2
                a, b = months[:mid], months[mid:]
                print(f"[{label}] cost 超限, 拆分为 {a[0]}-{a[-1]} + {b[0]}-{b[-1]}",
                      flush=True)
                jobs[idx:idx + 1] = [(tag, area, a), (tag, area, b)]
            elif "Maximum number queued" in msg:
                print(f"[{label}] 排队上限, 等待 300s 重试", flush=True)
                time.sleep(300)
            elif fails.get(name, 0) >= 2:
                print(f"[{label}] 放弃: {msg.replace(chr(10), ' ')[:200]}", flush=True)
                missing.append(name)
                idx += 1
            else:
                fails[name] = fails.get(name, 0) + 1
                print(f"[{label}] 失败({fails[name]}/3): "
                      f"{msg.replace(chr(10), ' ')[:200]}", flush=True)
                time.sleep(120 * fails[name])
    if missing:
        print(f"缺失 {len(missing)} 个: {missing} (重跑本脚本断点续传)", flush=True)
    else:
        print("ERA5 DOWNLOAD ALL DONE", flush=True)


if __name__ == "__main__":
    if "--verify" in sys.argv:
        verify()
    else:
        main_seq()
