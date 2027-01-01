# EV Charging Platform

An educational EV charging data project covering ACN-Data ingestion, PostgreSQL
loading, dbt analytics, forecasting experiments, and a FastAPI service.

## Project areas

- `ingest.py`, `ingest_full.py`, `ingest_incremental.py`: ACN-Data API ingestion.
- `transform.py` and `load.py`: clean session batches and upsert them into
  PostgreSQL.
- `ev_charging_dbt/`: staging, intermediate, mart, snapshot, seed, and test
  resources.
- `airflow-local/`: local Airflow Compose setup and ETL DAG.
- `forecasting/`: forecasting and MLflow learning notebooks.
- `api/`: FastAPI health, baseline forecast, and experimental model endpoints.

Raw API data, local databases, model artifacts, credentials, and runtime logs
are intentionally excluded from the repository. Do not commit `.env` files,
database profiles, API tokens, or downloaded datasets.

## Python environments

Use Python 3.13 or a compatible version supported by the pinned packages.
Separate requirements files keep the API, data pipeline, forecasting, dbt
worker, and test dependencies clear:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt -r api\requirements.txt `
  -r requirements-forecasting.txt -r requirements-test.txt
```

The Airflow worker installs its own ETL and dbt environments using
`airflow-local/requirements-dbt.txt`; do not install dbt into the Airflow
environment itself.

## API

Run the API from the repository root:

```powershell
uvicorn api.main:app --reload --host 127.0.0.1 --port 8000
```

Open `http://127.0.0.1:8000/docs` for interactive documentation. Routes include
`/`, `/health`, `/forecast/baseline`, and `/forecast/experimental-rf`.
The experimental random-forest endpoint requires a configured MLflow model
through `EV_FORECAST_MODEL_URI`; `MLFLOW_TRACKING_URI` can point to the tracking
server. No model artifact is bundled in this repository.

Build and run the API container from the repository root:

```powershell
docker build -t ev-charging-api -f Dockerfile .
docker run --rm -p 8000:8000 ev-charging-api
```

`api/Dockerfile` is an alternative Dockerfile path; it still expects the
repository root as the build context:

```powershell
docker build -t ev-charging-api -f api\Dockerfile .
```

## Data pipeline

Create a local `.env` file (never commit it) with `ACN_API_TOKEN` and either
`DATABASE_URL` or the database settings `DB_HOST`, `DB_PORT`, `DB_NAME`,
`DB_USER`, and `DB_PASSWORD`.

The incremental workflow fetches ACN sessions from the last successfully loaded
watermark, with a seven-day overlap for late arrivals:

```powershell
python ingest_incremental.py
python transform.py --incremental
python load.py --incremental
```

The loader advances the database watermark in the same transaction as the
session upsert. A failed load therefore does not advance it. The original
`ingest_full.py` command remains available for full-history ingestion.

The forecasting notebooks expect a daily aggregate CSV at
`forecasting/data/daily_energy.csv`. That local input is ignored by Git; export
the documented date, energy, and session-count columns from the database before
running those notebooks.

## Airflow and dbt

The Airflow Compose files are for local learning/development only. From
`airflow-local/`, configure the ignored local Airflow `.env` and the external
dbt profile at `~/.dbt/profiles.yml`, then run:

```powershell
docker compose -f docker-compose.yaml -f docker-compose.etl.yaml up --build
```

The ETL override also reads the project-root `.env` as a local Compose secret.
The dbt profile is intentionally outside the repository. Configure its dev
target for the database reachable from the worker before triggering the DAG.
The Compose file contains local-only development defaults and is not a
production deployment configuration.

## Tests

Install the requirements above, then run:

```powershell
python -m pytest tests -q
```

Tests use mocked API/database boundaries where applicable; they do not require
the live ACN API or write to a production database.

## Continuous integration

The Python CI workflow runs on pushes to `main`, pull requests targeting
`main`, and when manually triggered. It installs the project dependencies
and runs `python -m pytest tests -q` on an Ubuntu runner.

The current tests use mocks where needed. The workflow also builds the API
Docker image and checks its `/health` endpoint. After a successful push to
`main`, it publishes the image to GitHub Container Registry with a
commit-specific tag. It does not verify live PostgreSQL, Airflow, or MLflow
services.

## Public release notes

No license has been selected yet. Confirm ownership and any third-party data or
asset terms, then add a license before inviting reuse. Power BI `.pbix` reports
and generated forecasting outputs are ignored by default; review their embedded
data and metadata before deciding to publish them.
