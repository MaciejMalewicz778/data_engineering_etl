# data_engineering_etl

Learning project for building a modern, production-like data engineering stack:

- PySpark + Delta Lake over a local filesystem “data lake”
- Bronze → Silver → Gold layers
- Apache Airflow for orchestration
- GitHub Actions for CI (linting, type checking, tests)

## Layout (high level)

- `pyproject.toml` – project metadata and dependencies (managed with `uv`).
- `src/etl_core/` – reusable ETL library (jobs, config, Spark session helpers, CLI, runner).
- `config/pipelines/` – JSON pipeline definitions.
- `data/bronze|silver|gold/` – local data lake folders.
- `dags/` – Airflow DAGs that wrap the ETL jobs.
- `tests/` – unit/integration tests.
- `.github/workflows/ci.yml` – CI pipeline.

## Getting started (local, non-Airflow)

1. Install dependencies (with `uv`):
   - `uv sync --dev`
2. Run unit tests:
   - `uv run pytest`
3. Run a pipeline directly (once jobs/config are implemented):
   - `uv run python -m etl_core.cli run-pipeline products_bronze_silver_gold`

## Airflow (high level idea)

Airflow is expected to run separately (e.g. via Docker Compose) and mount:

- `dags/` for DAG definitions
- `src/` (installed as a package) so DAGs can import `etl_core`

The DAG `products_pipeline_dag.py` reads the JSON pipeline config and creates
one `PythonOperator` per ETL job, wiring dependencies according to the config.
