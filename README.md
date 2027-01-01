# OULAD Student Data Warehouse

[![CI](https://github.com/vinhnguyen161006/OULAD-Student-Datawarehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/vinhnguyen161006/OULAD-Student-Datawarehouse/actions/workflows/ci.yml)

End-to-end batch data platform that turns the [Open University Learning Analytics Dataset](https://analyse.kmi.open.ac.uk/open_dataset) (7 CSV files, ~10M VLE click events) into a tested star schema, analytical marts and BI dashboards.

## Architecture

```mermaid
flowchart LR
    CSV[("7 CSV<br/>OULAD")] -->|upload| BRONZE[("Bronze<br/>MinIO, CSV")]
    BRONZE -->|PySpark| SILVER[("Silver<br/>MinIO, Parquet")]
    SILVER -->|PySpark| DWH[("student_dwh<br/>MySQL star schema")]
    DWH -->|dbt| MART[("student_data_mart<br/>MySQL marts")]
    MART -->|PySpark checks| LOG[("monitoring_log")]
    MART --> BI[Metabase]
    DWH --> BI
    LOG --> BI
```

Five Airflow DAGs form the pipeline. Each one publishes an Airflow Dataset that triggers the next.

| DAG | Responsibility |
|---|---|
| `bronze_ingest` | Verify that all 7 source files are in the Bronze bucket |
| `silver_processing` | Validate and clean the CSV files, write Parquet |
| `dwh_load` | Build 4 dimensions and `Fact_Performance` (173,912 rows) |
| `gold_dbt_run` | Build 1 staging view and 5 marts, run 72 dbt tests |
| `monitoring` | Run 18 data health checks, log results to `monitoring_log` |

**Stack:** Airflow 2.9 · PySpark 3.5 · MinIO · MySQL 8.0 · dbt 1.7 · Metabase · Docker Compose · GitHub Actions

## Quick start

Requires Docker, Make, Python 3 and PowerShell (for the dataset download).

```bash
cp .env.example .env
make build        # build the Airflow and Spark images
make setup-data   # download the dataset into data/raw/
make all          # start services, run the pipeline, import dashboards
```

| Service | URL | Local credentials |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| Metabase | http://localhost:3000 | `admin@oulad.local` / `oulad12345` |
| MinIO | http://localhost:9001 | `minioadmin` / `minioadmin` |
| MySQL | `localhost:3307` | `root` / `rootpassword` |

These credentials are for local development only. Run `make help` to list all commands.

## Project structure

```text
├── .github/workflows/    CI: lint, dbt build and tests, DAG validation
├── dags/                 Airflow DAGs, one per pipeline stage
├── dbt_student/          dbt project: sources, staging, marts, tests
├── docker/               Airflow and Spark images, MySQL schema
├── docs/screenshots/     Dashboard screenshots
├── metabase/dashboards/  Version-controlled dashboard definitions
├── scripts/              PySpark jobs, data loading, Metabase setup
├── docker-compose.yml
└── Makefile
```

## Dashboards

Dashboards are stored as JSON and imported with `make metabase-setup`.

<details>
<summary>Executive Summary</summary>

![Executive Summary](docs/screenshots/00_executive_summary.png)
</details>

<details>
<summary>Student Performance</summary>

![Student Performance](docs/screenshots/01_student_performance.png)
</details>

<details>
<summary>Pipeline Health</summary>

![Pipeline Health](docs/screenshots/02_pipeline_health.png)
</details>

<details>
<summary>Demographics and Success Factors</summary>

![Demographics and Success Factors](docs/screenshots/03_demographics_success.png)
</details>

<details>
<summary>Module Performance Matrix</summary>

![Module Performance Matrix](docs/screenshots/04_module_performance.png)
</details>
