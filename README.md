# etl-airflow-demo

Apache Airflow 2.10 orchestration repository for the DIY ETL Auto-Remediation demo.

## How it works
- Runs on GitHub Actions (`Run Airflow ETL Demo` workflow via `workflow_dispatch`).
- Checks out the independent dbt transformations repo (`gkarray/etl-dbt-demo`) at `main` (or a PR branch for verification).
- Loads synthetic e-commerce CSVs into **Neon Postgres** (`raw` schema), then runs `dbt run` and `dbt test`.
- On any failure, exports a structured `incident-packet` artifact consumed by the local UI cockpit and DIY remediation agent.
