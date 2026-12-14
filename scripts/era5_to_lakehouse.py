# -*- coding: utf-8 -*-
"""ERA5 NetCDF -> Iceberg `era5` namespace (pyiceberg 直写 S3, 无需 upload)。

表结构 (4 张):
- era5.uk_grid / era5.de_grid: 时间×格点长表, 每季度 1 append -> 文件级 min/max(valid_time) 剪枝
- era5.sites: 场址元数据 (坐标 + 最近格点 + havservine 距离)
- era5.site_wind: 场址最近格点小时序列 (Kelmarsh/Penmanshiel)
时间: valid_time 为 tz-naive UTC (与 Kelmarsh/Penmanshiel 'Date and time' 的
timestamp[ns] naive 同语义, Trino 可直接 JOIN)。

CARE 不做站点对齐 (README 实证): A 场=葡萄牙 EDP 开放数据, B/C=德国海上风电场,
坐标与时间戳均已匿名化, 无法与真实 ERA5 时空对齐 -> 仅网格表供区域统计;
对齐实验以 Kelmarsh/Penmanshiel (真实坐标+真实时间戳) 为对象。
"""
import glob
import os

import numpy as np
import pyarrow as pa
from netCDF4 import Dataset, num2date
from pyiceberg.catalog import load_catalog

from config import ICEBERG_S3_PROPS, NESSIE_ICEBERG_URI

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ERA5 = os.path.join(BASE, "data", "era5")

catalog = load_catalog("sr1", **{
    "type": "rest", "uri": NESSIE_ICEBERG_URI,
    **ICEBERG_S3_PROPS,
    "s3.region": "us-east-1"})

# 公开场址坐标 (0.25° 网格最近邻, 网格分辨率 ~27km, 坐标精度影响可忽略)
SITES = [("kelmarsh", 52.408, -0.895, "kelmarsh"),
         ("penmanshiel", 55.900, -2.520, "penmanshiel")]

SCHEMA_GRID = pa.schema([
    pa.field("valid_time", pa.timestamp("us")),
    pa.field("latitude", pa.float64()), pa.field("longitude", pa.float64()),
    pa.field("u10", pa.float32()), pa.field("v10", pa.float32()),
    pa.field("t2m", pa.float32()), pa.field("t2m_c", pa.float32()),
    pa.field("wind_speed", pa.float32())])

SCHEMA_SITES = pa.schema([
    pa.field("site_id", pa.string()), pa.field("latitude", pa.float64()),
    pa.field("longitude", pa.float64()), pa.field("grid_lat", pa.float64()),
    pa.field("grid_lon", pa.float64()), pa.field("distance_km", pa.float64()),
    pa.field("dataset", pa.string()), pa.field("note", pa.string())])

SCHEMA_SITE_WIND = pa.schema([
    pa.field("site_id", pa.string()), pa.field("valid_time", pa.timestamp("us")),
    pa.field("u10", pa.float32()), pa.field("v10", pa.float32()),
    pa.field("t2m", pa.float32()), pa.field("t2m_c", pa.float32()),
    pa.field("wind_speed", pa.float32()),
    pa.field("grid_lat", pa.float64()), pa.field("grid_lon", pa.float64())])


def rebuild(name, schema):
    try:
        catalog.create_namespace("era5")
    except Exception:
        pass
    ident = f"era5.{name}"
    try:
        catalog.drop_table(ident)
    except Exception:
        pass
    return catalog.create_table(ident, schema=schema)


def read_nc(path):
    """返回 (lat[f64], lon[f64], times[datetime64us], {var: (T,LA,LO) f32})"""
    ds = Dataset(path)
    lat = np.asarray(ds.variables["latitude"][:], dtype=np.float64)
    lon = np.asarray(ds.variables["longitude"][:], dtype=np.float64)
    tv = ds.variables["valid_time"]
    times = num2date(tv[:], tv.units, only_use_cftime_datetimes=False,
                     only_use_python_datetimes=True)
    times = np.array([np.datetime64(t, "us") for t in times])
    data = {}
    for v in ("u10", "v10", "t2m"):
        var = ds.variables[v]
        arr = var[:]
        if "expver" in var.dimensions:  # (expver,time,lat,lon) -> expver=1
            arr = arr[:, 0] if arr.shape[0] < arr.shape[1] else arr[0]
        data[v] = np.asarray(arr, dtype=np.float32)
    ds.close()
    return lat, lon, times, data


def grid_arrow(times, lat, lon, data):
    """(T,LA,LO) -> 长表 arrow (C 序展开: time-major, lat, lon)"""
    T, LA, LO = len(times), len(lat), len(lon)
    vt = np.repeat(times, LA * LO)
    la = np.tile(np.repeat(lat, LO), T)
    lo = np.tile(lon, T * LA)
    u10 = data["u10"].reshape(-1)
    v10 = data["v10"].reshape(-1)
    t2m = data["t2m"].reshape(-1)
    ws = np.sqrt(u10.astype(np.float64) ** 2 + v10.astype(np.float64) ** 2).astype(np.float32)
    cols = [vt, la, lo, u10, v10, t2m, (t2m - np.float32(273.15)).astype(np.float32), ws]
    return pa.Table.from_arrays([pa.array(c) for c in cols], schema=SCHEMA_GRID)


def haversine_km(la1, lo1, la2, lo2):
    r = 6371.0088
    p1, p2 = np.radians(la1), np.radians(la2)
    dp = p2 - p1
    dl = np.radians(lo2 - lo1)
    a = np.sin(dp / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dl / 2) ** 2
    return 2 * r * np.arcsin(np.sqrt(a))


def main():
    uk_tbl = rebuild("uk_grid", SCHEMA_GRID)
    de_tbl = rebuild("de_grid", SCHEMA_GRID)
    site_rows = {s[0]: {"valid_time": [], "u10": [], "v10": [], "t2m": []}
                 for s in SITES}
    grids = {}  # tag -> (lat, lon)
    n_uk = n_de = 0
    for p in sorted(glob.glob(os.path.join(ERA5, "era5_*.nc"))):
        fn = os.path.basename(p)
        tag = "uk" if "_uk_" in fn else "de"
        lat, lon, times, data = read_nc(p)
        arr = grid_arrow(times, lat, lon, data)
        (uk_tbl if tag == "uk" else de_tbl).append(arr)
        n_uk += arr.num_rows if tag == "uk" else 0
        n_de += arr.num_rows if tag == "de" else 0
        grids[tag] = (lat, lon)
        print(f"  {fn}: {arr.num_rows} rows -> {tag}_grid", flush=True)
        if tag == "uk":  # 场址最近格点序列 (uk 文件全含 SITES 覆盖窗)
            for sid, sla, slo, _ in SITES:
                ila = int(np.argmin(np.abs(lat - sla)))
                ilo = int(np.argmin(np.abs(lon - slo)))
                r = site_rows[sid]
                r["grid_lat"], r["grid_lon"] = float(lat[ila]), float(lon[ilo])
                r["valid_time"].append(times)
                for v in ("u10", "v10", "t2m"):
                    r[v].append(data[v][:, ila, ilo])

    # sites 元数据
    rows = {k: [] for k in SCHEMA_SITES.names}
    for sid, sla, slo, ds_name in SITES:
        r = site_rows[sid]
        glat, glon = r["grid_lat"], r["grid_lon"]
        rows["site_id"].append(sid)
        rows["latitude"].append(sla)
        rows["longitude"].append(slo)
        rows["grid_lat"].append(glat)
        rows["grid_lon"].append(glon)
        rows["distance_km"].append(float(haversine_km(sla, slo, glat, glon)))
        rows["dataset"].append(ds_name)
        rows["note"].append("nearest ERA5 0.25deg grid point")
    sites_tbl = rebuild("sites", SCHEMA_SITES)
    sites_tbl.append(pa.Table.from_pydict(rows, schema=SCHEMA_SITES))

    # site_wind 序列
    sw = rebuild("site_wind", SCHEMA_SITE_WIND)
    n_sw = 0
    for sid, *_ in SITES:
        r = site_rows[sid]
        vt = np.concatenate(r["valid_time"])
        u10 = np.concatenate(r["u10"])
        v10 = np.concatenate(r["v10"])
        t2m = np.concatenate(r["t2m"])
        ws = np.sqrt(u10.astype(np.float64) ** 2 + v10.astype(np.float64) ** 2).astype(np.float32)
        cols = [np.full(len(vt), sid), vt, u10, v10, t2m,
                (t2m - np.float32(273.15)).astype(np.float32), ws,
                np.full(len(vt), r["grid_lat"]), np.full(len(vt), r["grid_lon"])]
        sw.append(pa.Table.from_arrays([pa.array(c) for c in cols], schema=SCHEMA_SITE_WIND))
        n_sw += len(vt)

    print(f"DONE uk_grid={n_uk} de_grid={n_de} site_wind={n_sw} sites={len(SITES)}",
          flush=True)
    for sid, *_ in SITES:
        r = site_rows[sid]
        ws_all = np.concatenate([np.sqrt(u.astype(np.float64) ** 2 + v.astype(np.float64) ** 2)
                                 for u, v in zip(r["u10"], r["v10"])])
        print(f"  {sid}: grid=({r['grid_lat']},{r['grid_lon']}) "
              f"ws mean={ws_all.mean():.2f} p90={np.percentile(ws_all, 90):.2f} m/s",
              flush=True)


if __name__ == "__main__":
    main()
