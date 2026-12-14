# SR1: A Temporal Claim Graph over an Iceberg Data Lakehouse for Wind-Farm Evidence Replay

Reproducible artifact for the SR1 study: a **temporal claim graph (TSG)** of 1.58 M
claims built on top of an **Apache Iceberg + Nessie + Trino + SeaweedFS** lakehouse,
with **pre-materialized evidence packets** and an **incremental version index** that
keep expert-facing evidence replay under a 100 ms interactive budget.

## Headline results

| Aspect | Result |
|---|---|
| Lakehouse | 4 public datasets, 494 Iceberg tables, 62.7 M rows, 10.7 GB parquet |
| Temporal claim graph | 1,582,843 claims, 59 entities, 8,930 Allen relations |
| Evidence replay (8 workloads) | baseline P50 149–454 ms / P99 181–546 ms → precached **P50 27–48 ms / conservative P99 48–74 ms**; speed-up **4.7–10.5× (P50)**, **2.1–10.9× (P99)**; 60-run replication confirms worst-case interpolated P99 **97.1 ms** < 100 ms |
| Version explosion (10⁴ Nessie commits) | cumulative-median commit latency 58.6 ms @100 → **210.4 ms @10k** (sublinear growth, fitted exponent 0.69); at-hash time-travel resolve **O(1)**, 9.1–12.4 ms across 4 decades of history depth |
| Ablation (10⁴ versions) | incremental index **12.5×** faster than full recompute (210 vs 2,625 ms) |
| Cross-engine baselines | 8-engine comparison: Trino (recompute / precached), DuckDB (full scan / precached), Neo4j, NebulaGraph, TimescaleDB (raw / compressed) |
| Theory P1 (alignment drift) | measured C(δ) decays 0.900 → 0.775 for δ = 0…60 min; drift-budget lower bound holds in **5/5** settings |
| Theory P2 (D–S fusion) | closed-form vs measured ρ closure error **mean 1.0 % / max 2.0 %**; conflict gating recovers belief under 10–50 % contradictory evidence |
| ERA5 cross-source alignment | Pearson r 0.833–0.919 (as-of / hourly), no clock bias (peak at −1 h), bilinear interpolation r 0.882–0.930 |

## Repository layout

```
├── scripts/              # all pipeline & benchmark code (single entry per experiment)
│   ├── config.py         # connection settings (SR1_* env vars override local defaults)
│   ├── start_seaweedfs.ps1 / start_nessie.ps1   # local object store + catalog stack
│   ├── load_to_lakehouse.py / register_iceberg_tables.py / build_tsg.py
│   ├── build_evidence_cache.py      # evidence packets + topo index (pre-materialization)
│   ├── bench_*.py                   # all benchmarks (see map below)
│   ├── tcypher.py                   # T-Cypher -> Trino SQL compiler prototype
│   ├── make_paper_figures.py        # all paper figures (PDF + 300-dpi PNG)
│   ├── build_paper_results_xlsx.py  # classified result workbooks (paper/results/)
│   └── verify_results_xlsx.py       # re-evaluates every formula in the workbooks
├── data/lakehouse/       # _bench_*.csv raw benchmark outputs + _catalog.csv (tracked);
│                         # parquet lakehouse itself is NOT tracked (regenerable, ~11 GB)
├── paper/figures/        # fig1–fig8, publication-ready (PDF + PNG)
└── paper/results/        # 7 classified Excel workbooks with live summary formulas
```

## Experiment map

| Step | Script(s) | Output |
|---|---|---|
| Ingest & JOIN benchmark | `load_to_lakehouse.py`, `trino_join_bench.py` | `_bench_trino_join.csv` |
| Build TSG (1.58 M claims) | `build_tsg.py` | `tsg.*` Iceberg tables |
| Pre-materialize evidence | `build_evidence_cache.py` | `tsg.evidence_packets`, `tsg.topo_index` |
| Replay benchmark (P1–P8) | `bench_replay.py` | `_bench_replay_precache.csv` |
| Version explosion | `bench_version_explosion.py` | `_bench_version_explosion.csv` |
| Time-travel / compaction | `nessie_timetravel_bench.py`, `nessie_ref_roundtrip_bench.py`, `iceberg_compaction_bench.py`, `iceberg_loop.py` | corresponding `_bench_*.csv` |
| T-Cypher prototype | `tcypher.py --demo` | console + SQL trace |
| Six-engine baselines | `bench_baselines.py`, `bench_neo4j.py`, `bench_nebula.py`, `bench_timescale.py` | `_bench_step4_baselines.csv` et al. |
| Ablation (incremental index) | `bench_ablation_incremental.py` | `_bench_ablation_incremental.csv` |
| P1 alignment-drift theory | `bench_p1_alignment.py` | `_bench_p1_alignment.csv` |
| P2 D–S evidence fusion | `bench_p2_ds_fusion.py` | `_bench_p2_ds_fusion.csv` |
| ERA5 alignment (E1–E3) | `bench_era5_alignment.py`, `era5_to_lakehouse.py` | `_bench_era5_alignment.csv` |
| Paper figures / workbooks | `make_paper_figures.py`, `build_paper_results_xlsx.py` | `paper/figures/`, `paper/results/` |

## Setup

```powershell
python -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 1. start the local stack (Docker + SeaweedFS binary required)
scripts\start_seaweedfs.ps1
scripts\start_nessie.ps1
#    + a Trino container with an Iceberg REST catalog pointing at Nessie (port 18180)

# 2. ingest data, build the claim graph, pre-materialize
python scripts/load_to_lakehouse.py
python scripts/build_tsg.py
python scripts/build_evidence_cache.py

# 3. run any benchmark, e.g.
python scripts/bench_replay.py            # add --only P1 for a single workload
python scripts/make_paper_figures.py      # regenerate paper/figures/
python scripts/build_paper_results_xlsx.py
python scripts/verify_results_xlsx.py     # re-evaluate all workbook formulas
```

### Data sources (all public)

- **Kelmarsh & Penmanshiel** wind-farm SCADA (Zenodo, C. Gray / ENGIE)
- **CARE** topline ensembles for wind turbines (fault-labelled events)
- **ERA5** reanalysis (Copernicus CDS; `cdsapi` key required)
- **Grid2Op / L2RPN WCCI 2022** topology switching episodes

Downloads may require an HTTP proxy — set `SR1_PROXY` (default `http://127.0.0.1:7897`).

### Configuration

All endpoints and credentials live in [`scripts/config.py`](scripts/config.py) and are
overridable via `SR1_*` environment variables:

| Variable | Default (local dev stack) |
|---|---|
| `SR1_S3_ENDPOINT` / `SR1_S3_ACCESS_KEY` / `SR1_S3_SECRET_KEY` | `http://127.0.0.1:9000` / `sr1admin` / `sr1lakehouse2026` |
| `SR1_NESSIE_URI` / `SR1_NESSIE_API` | `http://127.0.0.1:19120/iceberg` / `…/api/v2` |
| `SR1_TRINO_URL` | `http://127.0.0.1:18180/v1/statement` |
| `SR1_NEO4J_URI` / `SR1_NEO4J_USER` / `SR1_NEO4J_PASSWORD` | `bolt://127.0.0.1:7687` / `neo4j` / `sr1lakehouse2026` |
| `SR1_TS_HOST` / `SR1_TS_PORT` / `SR1_TS_USER` / `SR1_TS_PASSWORD` / `SR1_TS_DB` | `127.0.0.1` / `5434` / `postgres` / `sr1lakehouse2026` / `sr1` |
| `SR1_PROXY` | `http://127.0.0.1:7897` |

> **Security note.** The shipped defaults are throw-away credentials for the local
> single-node Docker stack only — they are not production secrets. Always override
> them in any shared or exposed deployment.

## License

[MIT](LICENSE)
