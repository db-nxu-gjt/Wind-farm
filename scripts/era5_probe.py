# -*- coding: utf-8 -*-
"""ERA5 date 语法探针 v3。

v2 结论: y/m/d 规范键同样失败 (适配器展开成离散日期列表, 同月多项即 duplicate month)。
QoS 情报: 每用户并发=1; 小请求可能秒级排队, 月级大请求 ~90min。

变体 D: year+month, 不给 day — 适配器可能合成 MARS 原生月区间 (关键假设)
变体 C: 两日期跨月 (2020-01-31, 2020-02-01) — 诊断 duplicate 是"同月"还是"多日期"
"""
import os
import threading

os.environ["NO_PROXY"] = "*"
os.environ.pop("HTTPS_PROXY", None)
os.environ.pop("HTTP_PROXY", None)

import cdsapi

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(BASE, "data", "era5")
CDS = dict(url="https://cds.climate.copernicus.eu/api",
           key="3a5b3594-c2b9-4b6d-8547-062f0c6bc680", timeout=120, quiet=True)

COMMON = dict(
    variable=["10m_u_component_of_wind", "10m_v_component_of_wind", "2m_temperature"],
    time=["00:00", "06:00", "12:00", "18:00"],
    area=[57, -3, 52, 0], grid=[0.25, 0.25], data_format="netcdf")

VARIANTS = {
    "d": dict(year=["2020"], month=["01"]),                       # 月粒度, 无 day
    "c": dict(date=["2020-01-31", "2020-02-01"]),                 # 跨月两日期
}


def run(tag, extra):
    dst = os.path.join(OUT, f"era5_probe_{tag}.nc")
    try:
        cdsapi.Client(**CDS).retrieve(
            "reanalysis-era5-single-levels", dict(COMMON, **extra)).download(dst)
        print(f"[{tag}] PROBE OK {os.path.getsize(dst)} B", flush=True)
    except Exception as e:
        print(f"[{tag}] PROBE FAIL: {str(e).replace(chr(10), ' ')[:300]}", flush=True)


threads = [threading.Thread(target=run, args=(t, ex)) for t, ex in VARIANTS.items()]
for th in threads:
    th.start()
for th in threads:
    th.join()
print("PROBE V3 DONE", flush=True)
