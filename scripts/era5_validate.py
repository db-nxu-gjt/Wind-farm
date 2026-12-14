# -*- coding: utf-8 -*-
"""ERA5 NetCDF 校验 (下载后处理 ①②):
① 6 季度文件: dims/vars/bbox/时间覆盖/NaN/expver
② 交叉校验: uk_202008/uk_202010 月度文件 vs 季度文件同月数值逐点一致
注意: xarray 与 numpy 2.0 不兼容 (np.unicode_), 用 netCDF4。
"""
import os
import numpy as np
from netCDF4 import Dataset, num2date

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(BASE, "data", "era5")

# (tag, filename, lat范围, lon范围, 期望小时数)
QUARTERS = [
    ("uk", "era5_uk_202001-03.nc", (52, 57), (-3, 0), 91 * 24),
    ("uk", "era5_uk_202004-06.nc", (52, 57), (-3, 0), 91 * 24),
    ("uk", "era5_uk_202007-09.nc", (52, 57), (-3, 0), 92 * 24),
    ("uk", "era5_uk_202010-12.nc", (52, 57), (-3, 0), 92 * 24),
    ("de", "era5_de_202001-03.nc", (48, 55), (6, 15), 91 * 24),
    ("de", "era5_de_202004-06.nc", (48, 55), (6, 15), 91 * 24),
    ("de", "era5_de_202007-09.nc", (48, 55), (6, 15), 92 * 24),
    ("de", "era5_de_202010-12.nc", (48, 55), (6, 15), 92 * 24),
]
CROSS = [("era5_uk_202008.nc", "era5_uk_202007-09.nc", 8),
         ("era5_uk_202010.nc", "era5_uk_202010-12.nc", 10)]


def read(path):
    ds = Dataset(path)
    lat = ds.variables["latitude"][:]
    lon = ds.variables["longitude"][:]
    tv = ds.variables["valid_time"]
    times = num2date(tv[:], tv.units, only_use_cftime_datetimes=False,
                     only_use_python_datetimes=True)
    data = {}
    for v in ("u10", "v10", "t2m"):
        var = ds.variables[v]
        arr = var[:]
        if "expver" in var.dimensions:  # (expver,time,lat,lon) -> 取 expver=1
            arr = arr[:, 0] if arr.shape[0] < arr.shape[1] else arr[0]
        data[v] = np.asarray(arr)
    expver = None
    if "expver" in ds.variables:
        e = ds.variables["expver"][:]
        expver = int(np.ravel(e)[0])
    ds.close()
    return lat, lon, times, data, expver


def main():
    ok = True
    for tag, fn, (la0, la1), (lo0, lo1), nhr in QUARTERS:
        path = os.path.join(OUT, fn)
        lat, lon, times, data, expver = read(path)
        months = sorted({t.month for t in times})
        yrs = sorted({t.year for t in times})
        hrs = sorted({t.hour for t in times})
        nan = {v: int(np.isnan(data[v]).sum()) for v in data}
        lat_ok = la0 - 1e-6 <= lat.min() and lat.max() <= la1 + 1e-6
        lon_ok = lo0 - 1e-6 <= lon.min() and lon.max() <= lo1 + 1e-6
        checks = [
            ("n_time", len(times) == nhr),
            ("months", months == list(range(months[0], months[-1] + 1)) and len(months) == 3),
            ("year2020", yrs == [2020]),
            ("hourly", hrs == list(range(24))),
            ("bbox_lat", lat_ok), ("bbox_lon", lon_ok),
            ("vars_shape", all(data[v].shape == (len(times), len(lat), len(lon)) for v in data)),
            ("no_all_nan", all(nan[v] < data[v].size for v in data)),
        ]
        stat = " ".join(f"{k}={'OK' if v else 'FAIL(' + str(globals().get(k, '')) + ')'}"
                        for k, v in checks)
        print(f"[{fn}] lat={len(lat)} lon={len(lon)} pts={len(lat)*len(lon)} "
              f"t={len(times)} expver={expver} months={months} "
              f"nan={nan} -> {'PASS' if all(v for _, v in checks) else 'FAIL'}", flush=True)
        if not all(v for _, v in checks):
            ok = False
            for k, v in checks:
                if not v:
                    print(f"    FAIL: {k}", flush=True)

    print("-- 交叉校验 (月度 vs 季度) --", flush=True)
    for mfn, qfn, month in CROSS:
        ml, mo, mt, md, _ = read(os.path.join(OUT, mfn))
        ql, qo, qt, qd, _ = read(os.path.join(OUT, qfn))
        idx = [i for i, t in enumerate(qt) if t.month == month]
        same_grid = (np.array_equal(ml, ql) and np.array_equal(mo, qo))
        same_time = all(mt[i].isoformat() == qt[j].isoformat() for i, j in enumerate(idx))
        eq = all(np.array_equal(md[v], qd[v][idx], equal_nan=True) for v in md)
        print(f"[{mfn} vs {qfn}] month={month} grid={same_grid} time={same_time} "
              f"values_equal={eq} -> {'PASS' if same_grid and same_time and eq else 'FAIL'}",
              flush=True)
        ok = ok and same_grid and same_time and eq

    print("ERA5 VALIDATE " + ("ALL OK" if ok else "HAS FAILURES"), flush=True)


if __name__ == "__main__":
    main()
