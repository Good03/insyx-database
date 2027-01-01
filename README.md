# Lakehouse Stack

**Trino + Apache Iceberg + Nessie + PostgreSQL + MinIO**

Thesis: *Lakehouse Architecture for Science of Science: Database Model Design and Experimental Query Performance Evaluation*

## Requirements

- Docker Desktop ≥ 4.x with Compose v2
- 8 GB RAM allocated to Docker (Trino needs 4 GB)
- Python ≥ 3.11 for the scripts (required by the `trino` client)

## Quick Start

```bash
# 1. Clone the repo
git clone https://github.com/Good03/insyx-database.git && cd insyx-database

# 2. Create your local secrets file
cp .env.example .env
# Edit .env and fill in your credentials

uv venv .venv

source .venv/bin/activate

uv pip install -r requirements.txt

# 3. Start everything
make up

# 4. Connect to Trino
make shell-trino
```

On first startup, Compose builds MinIO and its bucket client (`mc`) from pinned
commits in the official upstream repositories. The build downloads Go dependencies
and takes several minutes. Later starts reuse the local images. After changing
[the source pins](conf/minio/Dockerfile), run `docker compose up -d --build`.
The server stores objects in the `minio_data` volume.

## Service URLs

| Service       | URL                        | Access         |
|---------------|----------------------------|----------------|
| Trino Web UI  | http://<server-ip>:8080    | Public         |
| MinIO Console | http://<server-ip>:9001    | Public         |
| Nessie UI     | http://localhost:19120     | Localhost only |
| PostgreSQL    | localhost:5432             | Localhost only |

## Common Commands

```bash
make up            # start all services
make down          # stop (keep data)
make reset         # stop + wipe all data
make logs          # tail all logs
make status        # show container health
make shell-trino   # open Trino CLI
make shell-postgres # open psql
make init-schema   # create Iceberg SciSci tables
make seed          # insert demo SciSci data with batched Trino inserts
make benchmark     # compare Iceberg+Trino with PostgreSQL baseline
```

Python helpers need:

```bash
uv pip install -r requirements.txt
```

## First Query

```sql
CREATE SCHEMA iceberg.demo
WITH (location = 's3://iceberg/demo/');

CREATE TABLE iceberg.demo.publications (
    id     BIGINT,
    title  VARCHAR,
    year   INTEGER,
    author VARCHAR
) WITH (format = 'PARQUET', partitioning = ARRAY['year']);

INSERT INTO iceberg.demo.publications VALUES
    (1, 'Science of Science Overview',     2022, 'Fortunato'),
    (2, 'OpenAlex: A fully-open index',    2022, 'Priem'),
    (3, 'Large language models in SciSci', 2025, 'Klarák');

SELECT * FROM iceberg.demo.publications WHERE year = 2022;
```

## Seed Data

The lakehouse seeder uses `scisci_lakehouse`. It streams rows into PostgreSQL with `COPY`, then loads Iceberg with bulk `INSERT SELECT` queries through Trino:

```bash
py scripts/seed.py --works 10000 --replace-iceberg --optimize
```

For a larger demo:

```bash
py scripts/seed.py --works 100000 --authors 20000 --institutions 5000 --sources 1000 --topics 500 --replace-iceberg --optimize
```

To load the OpenAlex AI subfield export with all work columns:

```bash
py scripts/seed.py --input-json ai_subfield_100k_all_columns.json --replace-iceberg --optimize
```

## Institution locations and work affiliations

`work_institutions` connects works to institutions through author affiliations,
allowing a work to belong to several institutions. Institution work/citation
counts count each work once per institution, even when several authors share it.
`institutions.latitude` and `institutions.longitude` are double precision.

Flattened exports lack institution coordinates. Supply a metadata JSON array
using the exact institution IDs present in `full_authors_info`:

```json
[
  {"institution_id": "I1", "display_name": "Institution 1", "latitude": 48.15, "longitude": 17.1},
  {"institution_id": "I2", "display_name": "Institution 2", "latitude": 50.08, "longitude": 14.43}
]
```

These are illustrative locations. Use actual institution coordinates for real
data. The metadata loader also accepts `id` and nested
`geo: {"latitude": ..., "longitude": ...}`. Coordinates must be supplied as a
pair within latitude −90…90 and longitude −180…180; invalid values abort staging.
Only institutions affiliated with imported works are loaded. Unknown coordinates
remain NULL and are excluded from the backend map. Synthetic seeders generate
demo coordinates, which do not represent real institutions.

```bash
python scripts/seed.py --input-json works.json --institutions-json institutions.json
# Or PostgreSQL-only:
python scripts/seed_postgres.py --input-json works.json --institutions-json institutions.json
```

Import commands append data unless replacement is explicitly requested; avoid
importing the same works twice. Application user tables are separate from these
scientific tables.

## PostgreSQL-Only Mode

`scisci_postgres` is an independent relational implementation. It does not use
Trino, Iceberg, MinIO, or the `scisci_lakehouse` staging database. The importer
creates the normalized `scisci` schema, bulk-loads the export with PostgreSQL
`COPY`, and builds indexes after loading:

```bash
make seed-postgres-json
```

For a 1,000-record smoke test:

```bash
make seed-postgres-small
```

The `works` table follows the export shape, including `field_name`, concepts,
keywords, funding, source host/ISSN, and embedding text. The loader also derives
sources, authors, institutions, citations, documents, topics, and work-topic
bridges where the JSON contains enough information.

For a quick parser check without touching PostgreSQL or Iceberg:

```bash
py scripts/seed.py --input-json ai_subfield_100k_all_columns.json --input-limit 1000 --skip-postgres-copy
```

## Application users

Application accounts live in `insyx.public.users`, separate from scientific
`authors`. The first start creates the `insyx` database and its tables from
[conf/postgres/migrations](conf/postgres/migrations). Data seeders do not change
them.

To store the accounts of the backend here, set its `DB_NAME=insyx` and point
`DB_HOST`, `DB_PORT`, `DB_USER`, and `DB_PASSWORD` at this PostgreSQL.

## Project Layout

```
.
├── docker-compose.yml
├── .env.example                         
├── Makefile
├── scripts/
│   ├── seed.py
│   └── benchmark.py
└── conf/
    ├── postgres/
    │   └── init.sql      ← creates the nessie DB on first boot
    └── trino/
        └── catalog/
            ├── iceberg.properties
            └── postgresql.properties
```
