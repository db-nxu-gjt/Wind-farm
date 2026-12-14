# -*- coding: utf-8 -*-
"""ERA5 风速声明纳入 TSG (增量 append, 不重建既有 4 表)。

- 实体 +2: UK.KEL.MET / UK.PEN.MET (cim:WeatherStation, ERA5 最近格点)
- 本体 +2: cim:WeatherStation / cim:WeatherStation.windSpeed10m
- 声明 +17,568: 2 场址 x 8784h, valid_from=HH:00 -> valid_to=+1h (小时区间语义),
  confidence=0.9 (外部源先验, 同 CARE 档), q_accuracy=t8 实测对齐 r
  (kelmarsh 0.9285 / penmanshiel 0.8679, E2 lag0 最近格点), evidence_ref 锚定
  nessie://era5.site_wind#site_id=...&valid_time=...
- claim_id 续接既有 max; 本地 parquet 与 Iceberg 双写; evidence_packets/topo_index 不动
  (ERA5 为测点型声明, 非 CARE 事件型, 不参与 Allen/回放路由)
"""
import os

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog

from config import ICEBERG_S3_PROPS, NESSIE_ICEBERG_URI

BASE = r"d:\WORKSPACE\PERSONAL\research\SCIENCE\SR1"
TSG = os.path.join(BASE, "data", "lakehouse", "tsg")
NOW = pd.Timestamp.utcnow().tz_localize(None)

COLUMNS = ["claim_id", "subject_id", "predicate", "object_kind", "object_value", "unit",
           "topo_version", "valid_from", "valid_to", "duration_min",
           "confidence", "q_completeness", "q_consistency", "q_timeliness", "q_accuracy",
           "evidence_ref", "source_dataset", "ingested_at"]

# t8 E2 lag0 实测对齐 r (最近格点, 场站级小时) -> q_accuracy
Q_ACC = {"kelmarsh": 0.9285, "penmanshiel": 0.8679}
GRID = {"kelmarsh": (52.5, -1.0), "penmanshiel": (56.0, -2.5)}

catalog = load_catalog("sr1", **{
    "type": "rest", "uri": NESSIE_ICEBERG_URI,
    **ICEBERG_S3_PROPS,
    "s3.region": "us-east-1"})


def append_arrow(ident, df, already):
    """按 Iceberg 表 schema 逐列构造 arrow 并 append (build_evidence_cache 模式)。
    already(table_df)->bool 为幂等守卫 (本地双写先于 iceberg, 失败重跑防重复)"""
    table = catalog.load_table(ident)
    if already(table.scan().to_arrow().to_pandas()):
        print(f"{ident}: 已含 era5 行, 跳过 append", flush=True)
        return
    pa_schema = table.schema().as_arrow()  # Iceberg schema -> pyarrow schema
    arrays = []
    for fld in pa_schema:
        s = df[fld.name]
        if pa.types.is_integer(fld.type) and s.dtype.kind == "f":
            s = s.astype("Int64")
        arrays.append(pa.array(s, type=fld.type, from_pandas=True))
    table.append(pa.Table.from_arrays(arrays, schema=pa_schema))


def sync_local(name, df_new, already):
    """本地 parquet 追加重写 (baseline 脚本依赖本地副本, 保持同步)。
    already(old_df)->bool 为幂等守卫"""
    p = os.path.join(TSG, f"{name}.parquet")
    old = pq.read_table(p).to_pandas()
    if already(old):
        print(f"local {name}: 已含 era5 行, 跳过", flush=True)
        return len(old), len(old)
    all_df = pd.concat([old, df_new], ignore_index=True)
    all_df.to_parquet(p, compression="snappy", index=False)
    return len(old), len(all_df)


def main():
    # ---- 声明 ----
    sw = catalog.load_table("era5.site_wind").scan().to_arrow().to_pandas()
    sw = sw.sort_values(["site_id", "valid_time"]).reset_index(drop=True)
    assert len(sw) == 17568 and sw["valid_time"].isna().sum() == 0
    c_old = pq.read_table(os.path.join(TSG, "claims.parquet"),
                          columns=["claim_id", "source_dataset"]).to_pandas()
    old_max = int(c_old.loc[c_old["source_dataset"] != "era5", "claim_id"].max())
    vt = pd.to_datetime(sw["valid_time"])
    df = pd.DataFrame({
        "claim_id": range(old_max + 1, old_max + 1 + len(sw)),
        "subject_id": sw["site_id"].map(lambda s: f"UK.{s[:3].upper()}.MET"),
        "predicate": "cim:WeatherStation.windSpeed10m",
        "object_kind": "literal",
        "object_value": sw["wind_speed"].round(3).astype(str),
        "unit": "m/s", "topo_version": None,
        "valid_from": vt, "valid_to": vt + pd.Timedelta(hours=1),
        "duration_min": 60.0,
        "confidence": 0.9, "q_completeness": 1.0, "q_consistency": 1.0,
        "q_timeliness": 1.0, "q_accuracy": sw["site_id"].map(Q_ACC),
        "evidence_ref": ("nessie://era5.site_wind#site_id=" + sw["site_id"]
                         + "&valid_time=" + vt.dt.strftime("%Y-%m-%dT%H:%M:%S")),
        "source_dataset": "era5", "ingested_at": NOW})[COLUMNS]
    print(f"claims +{len(df)} (claim_id {old_max + 1}..{df['claim_id'].max()})", flush=True)

    # ---- 实体 +2 ----
    ent = pd.DataFrame([dict(
        entity_id=f"UK.{s[:3].upper()}.MET", l1_site=f"UK.{s[:3].upper()}",
        l2_unit="MET", l3_system="METEO", l4_component="ERA5",
        l5_point="10m_wind_speed", entity_class="cim:WeatherStation", source="era5",
        name=f"{s} ERA5 nearest grid point {GRID[s][0]}/{GRID[s][1]}")
        for s in ("kelmarsh", "penmanshiel")])
    # ---- 本体 +2 ----
    ont = pd.DataFrame([
        ("cim:WeatherStation", "cim:Sensor",
         "外部气象等值站实体类 (ERA5 最近格点, 跨源对齐证据源)"),
        ("cim:WeatherStation.windSpeed10m", "cim:WeatherStation",
         "ERA5 10m 风速小时区间声明 (valid_from=HH:00, valid_to=+1h)")],
        columns=["term", "parent", "description"])

    has_era5 = lambda o: (o["source_dataset"] == "era5").any() if "source_dataset" in o else False
    n_old, n_new = sync_local("claims", df, has_era5)
    n_old_e, n_new_e = sync_local("entities", ent, lambda o: o["entity_id"].eq("UK.KEL.MET").any())
    n_old_o, n_new_o = sync_local("ontology", ont,
                                  lambda o: o["term"].str.contains("WeatherStation").any())
    print(f"local: claims {n_old}->{n_new}, entities {n_old_e}->{n_new_e}, "
          f"ontology {n_old_o}->{n_new_o}", flush=True)

    append_arrow("tsg.claims", df, has_era5)
    append_arrow("tsg.entities", ent, lambda o: o["entity_id"].eq("UK.KEL.MET").any())
    append_arrow("tsg.ontology", ont,
                 lambda o: o["term"].astype(str).str.contains("WeatherStation").any())
    print("iceberg appended: claims/entities/ontology", flush=True)


if __name__ == "__main__":
    main()
