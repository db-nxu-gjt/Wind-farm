"""SR1 lakehouse connection settings (single source of truth).

Every value can be overridden through an environment variable so that no
host-specific setting has to be edited in code.  The shipped defaults point
at the local single-node development stack:

    SeaweedFS  (S3)   ->  http://127.0.0.1:9000
    Nessie     (REST) ->  http://127.0.0.1:19120  (Iceberg: /iceberg, API: /api/v2)
    Trino      (HTTP) ->  http://127.0.0.1:18180  (/v1/statement)
    Neo4j      (Bolt) ->  bolt://127.0.0.1:7687
    TimescaleDB(PSQL) ->  127.0.0.1:5434
    HTTP proxy        ->  http://127.0.0.1:7897   (external downloads only)

NOTE: the default credentials below are throw-away lab defaults for this
local Docker stack only.  They are NOT production secrets.  Override them
via the SR1_* environment variables in any shared or exposed deployment.
"""

import os

# ---------------------------------------------------------------- S3 / SeaweedFS
S3_ENDPOINT = os.environ.get("SR1_S3_ENDPOINT", "http://127.0.0.1:9000")
S3_ACCESS_KEY = os.environ.get("SR1_S3_ACCESS_KEY", "sr1admin")
S3_SECRET_KEY = os.environ.get("SR1_S3_SECRET_KEY", "sr1lakehouse2026")

# pyiceberg catalog property bundle (spread into any catalog properties dict)
ICEBERG_S3_PROPS = {
    "s3.endpoint": S3_ENDPOINT,
    "s3.access-key-id": S3_ACCESS_KEY,
    "s3.secret-access-key": S3_SECRET_KEY,
    "s3.path-style-access": "true",
}

# ---------------------------------------------------------------- Nessie catalog
NESSIE_ICEBERG_URI = os.environ.get("SR1_NESSIE_URI", "http://127.0.0.1:19120/iceberg")
NESSIE_API_V2 = os.environ.get("SR1_NESSIE_API", "http://127.0.0.1:19120/api/v2")

# ---------------------------------------------------------------- Trino
TRINO_STATEMENT_URL = os.environ.get(
    "SR1_TRINO_URL", "http://127.0.0.1:18180/v1/statement"
)

# ---------------------------------------------------------------- Neo4j (baseline)
NEO4J_URI = os.environ.get("SR1_NEO4J_URI", "bolt://127.0.0.1:7687")
NEO4J_USER = os.environ.get("SR1_NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.environ.get("SR1_NEO4J_PASSWORD", "sr1lakehouse2026")

# ---------------------------------------------------------------- TimescaleDB (baseline)
TIMESCALE_HOST = os.environ.get("SR1_TS_HOST", "127.0.0.1")
TIMESCALE_PORT = int(os.environ.get("SR1_TS_PORT", "5434"))
TIMESCALE_USER = os.environ.get("SR1_TS_USER", "postgres")
TIMESCALE_PASSWORD = os.environ.get("SR1_TS_PASSWORD", "sr1lakehouse2026")
TIMESCALE_DB = os.environ.get("SR1_TS_DB", "sr1")

# ---------------------------------------------------------------- HTTP proxy (downloads)
PROXY = os.environ.get("SR1_PROXY", "http://127.0.0.1:7897")
