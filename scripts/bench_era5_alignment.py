# -*- coding: utf-8 -*-
"""ERA5↔SCADA 时空对齐基准 (Q1-3 跨源对齐真实数据实验; P1 为受控注入, 本实验为真实外部源)。

- E1 时窗对齐 (逐机组): 10min asof (floor-hour, 6:1) vs 小时均值 (1:1), corr/bias/rmse
- E2 时钟偏差扫描 (场站级小时均值): ERA5 valid_time 平移 lag=-6..+6h, corr(lag) -> argmax
- E3 空间对齐 (场站级): 最近格点 (site_wind, =E2 lag0) vs 双线性 4 点插值 (uk_grid)
物理预期: SCADA 机舱风速(轮毂高) > ERA5 10m 风 (风切变正 bias); corr 小时级 ~0.7-0.9
输出: data/lakehouse/_bench_era5_alignment.csv
"""
import csv
import json
import math
import statistics
import urllib.request

from config import TRINO_STATEMENT_URL

SERVER = TRINO_STATEMENT_URL
OUT = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1\data\lakehouse\_bench_era5_alignment.csv"
REPEATS = 3

SITES = {
    "kelmarsh": dict(lat=52.408, lon=-0.895,
                     tables=[f"iceberg.kelmarsh.turbine_data_kelmarsh_{i}_2020_01_01_2021_01_01_{228 + i - 1}"
                             for i in range(1, 7)]),
    "penmanshiel": dict(lat=55.900, lon=-2.520,
                        tables=[f"iceberg.penmanshiel.turbine_data_penmanshiel_{t}_2020_01_01_2021_01_01_{id_}"
                                for t, id_ in [("01", 1042), ("02", 1043), ("04", 1044), ("05", 1045),
                                               ("06", 1046), ("07", 1047), ("08", 1048), ("09", 1049),
                                               ("10", 1050), ("11", 1051), ("12", 1052), ("13", 1053),
                                               ("14", 1054), ("15", 1056)]])}

TS = '"Date and time"'
WS = '"Wind speed (m/s)"'


def run(sql, timeout=900):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    req = urllib.request.Request(SERVER, data=sql.encode("utf-8"),
                                 headers={"X-Trino-User": "sr1-bench", "Content-Type": "text/plain"})
    cols, rows, stats = None, [], {}
    while True:
        d = json.load(opener.open(req, timeout=timeout))
        if d.get("error"):
            raise RuntimeError(d["error"].get("message", str(d["error"])))
        if d.get("columns") and cols is None:
            cols = [c["name"] for c in d["columns"]]
        rows.extend(d.get("data", []))
        if d.get("stats"):
            stats = d["stats"]
        uri = d.get("nextUri")
        if not uri:
            return cols, rows, stats
        req = urllib.request.Request(uri, headers={"X-Trino-User": "sr1-bench"})


def run_med(sql, n=REPEATS):
    """重复执行取 elapsed 中位 (末次结果为准)"""
    els, cols, rows = [], None, None
    for _ in range(n):
        cols, rows, stats = run(sql)
        els.append(stats.get("elapsedTimeMillis", -1))  # 端到端墙钟 (wallTimeMillis 是 split 累计)
    return cols, rows, statistics.median(els)


def scada_ts_union(tables):
    return "\n    UNION ALL ".join(
        f"SELECT {TS} AS ts, {WS} AS ws FROM {t} WHERE {WS} IS NOT NULL" for t in tables)


def site_hourly_sql(site):
    return (f"SELECT date_trunc('hour', ts) AS hr, avg(ws) AS ws FROM (\n  "
            f"{scada_ts_union(SITES[site]['tables'])}) u GROUP BY 1")


def bilinear_weights(lat, lon, step=0.25):
    la0, lo0 = math.floor(lat / step) * step, math.floor(lon / step) * step
    wy, wx = (lat - la0) / step, (lon - lo0) / step
    pts = [(la0, lo0, (1 - wy) * (1 - wx)), (la0, lo0 + step, wx * (1 - wy)),
           (la0 + step, lo0, (1 - wy) * wx), (la0 + step, lo0 + step, wx * wy)]
    return [(round(a, 2), round(b, 2), round(w, 4)) for a, b, w in pts]


def main():
    results = []

    def rec(exp, site, scope, strategy, lag, n, corr, bias, rmse, elapsed):
        results.append(dict(exp=exp, site=site, scope=scope, strategy=strategy, lag=lag,
                            n_pairs=n, corr=corr, bias_ms=bias, rmse_ms=rmse,
                            elapsed_ms=elapsed))
        print(f"  [{exp}/{site}/{scope}/{strategy} lag={lag}] n={n} r={corr} "
              f"bias={bias} rmse={rmse} elapsed={elapsed:.0f}ms", flush=True)

    # -- E1 时窗对齐 (逐机组) --
    print("== E1 时窗对齐 (逐机组) ==", flush=True)
    for site, cfg in SITES.items():
        for t in cfg["tables"]:
            turb = t.rsplit(".", 1)[1].replace("turbine_data_", "").rsplit("_2020", 1)[0]
            base = f"SELECT {TS} AS ts, {WS} AS ws FROM {t} WHERE {WS} IS NOT NULL"
            # E1a: 10min 原生 -> floor-hour asof (6:1)
            sql_a = (f"WITH s AS (SELECT ts, ws FROM ({base}) x), e AS "
                     f"(SELECT valid_time, wind_speed FROM iceberg.era5.site_wind "
                     f"WHERE site_id = '{site}') "
                     f"SELECT count(*) n, corr(s.ws, e.wind_speed) r, "
                     f"avg(s.ws - e.wind_speed) bias, "
                     f"sqrt(avg(pow(s.ws - e.wind_speed, 2))) rmse "
                     f"FROM s JOIN e ON date_trunc('hour', s.ts) = e.valid_time")
            _, r, el = run_med(sql_a, 1)
            rec("E1a_asof", site, turb, "10min_asof", 0, *r[0], el)
            # E1b: 小时均值 (1:1)
            sql_b = (f"WITH s AS (SELECT date_trunc('hour', ts) hr, avg(ws) ws FROM "
                     f"({base}) x GROUP BY 1), e AS "
                     f"(SELECT valid_time, wind_speed FROM iceberg.era5.site_wind "
                     f"WHERE site_id = '{site}') "
                     f"SELECT count(*) n, corr(s.ws, e.wind_speed) r, "
                     f"avg(s.ws - e.wind_speed) bias, "
                     f"sqrt(avg(pow(s.ws - e.wind_speed, 2))) rmse "
                     f"FROM s JOIN e ON s.hr = e.valid_time")
            _, r, el = run_med(sql_b, 1)
            rec("E1b_hourly", site, turb, "hourly_mean", 0, *r[0], el)

    # -- E2 时钟偏差扫描 (场站级, lag -6..+6) --
    print("== E2 时钟偏差扫描 ==", flush=True)
    lags = ",".join(str(x) for x in range(-6, 7))
    best = {}
    for site in SITES:
        sql = (f"WITH s AS ({site_hourly_sql(site)}), e AS "
               f"(SELECT valid_time, wind_speed FROM iceberg.era5.site_wind WHERE site_id = '{site}') "
               f"SELECT l.lag, count(*) n, corr(s.ws, e.wind_speed) r, "
               f"avg(s.ws - e.wind_speed) bias, "
               f"sqrt(avg(pow(s.ws - e.wind_speed, 2))) rmse "
               f"FROM (VALUES {lags}) AS l(lag) "
               f"JOIN e ON true JOIN s ON s.hr = date_add('hour', l.lag, e.valid_time) "
               f"GROUP BY l.lag ORDER BY l.lag")
        _, rows, el = run_med(sql)
        for lag, n, r, bias, rmse in rows:
            rec("E2_lagscan", site, "site", "lag_scan", lag, n, r, bias, rmse, el)
        ok = [(r, lag) for lag, n, r, *_ in rows if r is not None]
        best[site] = max(ok)[1] if ok else None
        print(f"  [{site}] argmax r @ lag={best[site]}h", flush=True)

    # -- E3 空间对齐: nearest (=E2 lag0) vs bilinear 4 点 --
    print("== E3 空间对齐 ==", flush=True)
    for site in SITES:
        w = bilinear_weights(SITES[site]["lat"], SITES[site]["lon"])
        vals = ",".join(f"({a},{b},{c})" for a, b, c in w)
        print(f"  {site} bilinear pts: {w}", flush=True)
        sql = (f"WITH s AS ({site_hourly_sql(site)}), g AS ("
               f"SELECT valid_time, sum(wind_speed * gp.w) / sum(gp.w) ws_idw "
               f"FROM iceberg.era5.uk_grid e JOIN (VALUES {vals}) AS gp(lat, lon, w) "
               f"ON cast(e.latitude AS double) = gp.lat AND cast(e.longitude AS double) = gp.lon "
               f"GROUP BY valid_time) "
               f"SELECT count(*) n, corr(s.ws, g.ws_idw) r, avg(s.ws - g.ws_idw) bias, "
               f"sqrt(avg(pow(s.ws - g.ws_idw, 2))) rmse FROM s JOIN g ON s.hr = g.valid_time")
        _, r, el = run_med(sql)
        rec("E3_bilinear", site, "site", "bilinear4", 0, *r[0], el)

    with open(OUT, "w", newline="", encoding="utf-8") as f:
        wtr = csv.DictWriter(f, fieldnames=list(results[0].keys()))
        wtr.writeheader()
        wtr.writerows(results)
    print(f"DONE {len(results)} rows -> {OUT}", flush=True)
    # 汇总
    for site in SITES:
        e1b = [r["corr"] for r in results if r["exp"] == "E1b_hourly" and r["site"] == site]
        e1a = [r["corr"] for r in results if r["exp"] == "E1a_asof" and r["site"] == site]
        r0 = [r["corr"] for r in results if r["exp"] == "E2_lagscan" and r["site"] == site
              and r["lag"] == 0][0]
        e3 = [r for r in results if r["exp"] == "E3_bilinear" and r["site"] == site][0]
        print(f"SUMMARY {site}: E1a r={min(e1a):.3f}-{max(e1a):.3f} "
              f"E1b r={min(e1b):.3f}-{max(e1b):.3f} "
              f"E2 lag0 r={r0:.3f} argmax_lag={best[site]}h "
              f"E3 bilinear r={e3['corr']:.3f} vs nearest r={r0:.3f}", flush=True)


if __name__ == "__main__":
    main()
