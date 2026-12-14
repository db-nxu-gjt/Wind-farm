# -*- coding: utf-8 -*-
"""CDS cost 端点探测: 不提交任务, 直接查请求开销与限额, 用于校准请求粒度。"""
import json
import os

os.environ["NO_PROXY"] = "*"
os.environ.pop("HTTPS_PROXY", None)
os.environ.pop("HTTP_PROXY", None)

import requests

URL = "https://cds.climate.copernicus.eu/api"
KEY = "3a5b3594-c2b9-4b6d-8547-062f0c6bc680"
DS = "reanalysis-era5-single-levels"
H = {"PRIVATE-TOKEN": KEY, "Content-Type": "application/json"}


def body(months):
    return {"inputs": dict(
        product_type=["reanalysis"],
        variable=["10m_u_component_of_wind", "10m_v_component_of_wind", "2m_temperature"],
        year=["2020"], month=months,
        day=[f"{d:02d}" for d in range(1, 32)],
        time=[f"{h:02d}:00" for h in range(24)],
        area=[57, -3, 52, 0], grid=[0.25, 0.25], data_format="netcdf")}


for n_months, months in [("1m", ["01"]), ("2m", ["01", "02"]), ("3m", ["01", "02", "03"]),
                         ("6m", [f"{m:02d}" for m in range(1, 7)])]:
    for path in (f"{URL}/retrieve/v1/processes/{DS}/cost",):
        try:
            r = requests.post(path, headers=H, json=body(months), timeout=30)
            txt = r.text[:400].replace("\n", " ")
            print(f"[{n_months}] {r.status_code} {txt}", flush=True)
        except Exception as e:
            print(f"[{n_months}] EXC {str(e)[:200]}", flush=True)
