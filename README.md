# ECB exchange-rate pipeline (practice project)

Airflow pulls daily euro reference rates from the European Central Bank API, loads them into a
date-partitioned BigQuery table, and dbt builds tested staging and fact models on top.

```
ECB API ──► dags/ecb_to_bq.py ──► BigQuery raw.ecb_rates (one partition per day)
                                        │
                                   dbt build
                                        ▼
                    analytics.stg_ecb_rates (view) ──► analytics.fct_daily_rates (table)
Airflow DAG `ecb_rates` runs both steps every weekday at 15:30 UTC.
```

## Setup (macOS)

1. Tools: `brew install uv`, then install the Google Cloud CLI and run:
   ```bash
   gcloud init
   gcloud auth application-default login
   ```
2. Create a GCP project and open BigQuery (sandbox, no billing needed). Put the project ID in
   `dags/ecb_to_bq.py` (`PROJECT_ID`) and in `profiles.example.yml`.
3. Look at the raw data first:
   ```bash
   curl "https://data-api.ecb.europa.eu/service/data/EXR/D.USD+GBP.EUR.SP00.A?lastNObservations=2&format=csvdata"
   ```
4. Airflow environment + manual test of the loader:
   ```bash
   cd ~/ecb-pipeline
   uv venv .venv-airflow --python 3.12
   source .venv-airflow/bin/activate
   AIRFLOW_VERSION=3.4.1
   CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt"
   uv pip install "apache-airflow==${AIRFLOW_VERSION}" google-cloud-bigquery requests --constraint "${CONSTRAINT_URL}"
   python dags/ecb_to_bq.py 2026-12-15
   ```
5. dbt environment (separate, so Airflow and dbt dependencies don't clash):
   ```bash
   deactivate
   uv venv .venv-dbt --python 3.12
   source .venv-dbt/bin/activate
   uv pip install dbt-bigquery
   mkdir -p ~/.dbt && cp profiles.example.yml ~/.dbt/profiles.yml
   cd dbt_ecb && dbt debug && dbt build
   ```
6. Run Airflow:
   ```bash
   deactivate && cd ~/ecb-pipeline && source .venv-airflow/bin/activate
   export AIRFLOW_HOME=~/ecb-pipeline/airflow
   export AIRFLOW__CORE__DAGS_FOLDER=~/ecb-pipeline/dags
   export AIRFLOW__CORE__LOAD_EXAMPLES=False
   airflow standalone
   ```
   Open http://localhost:8080. The admin password is in `airflow/simple_auth_manager_passwords.json.generated`.
   If tasks crash or hang on macOS, also set `export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES` and
   `export NO_PROXY="*"` before starting.

## Design notes

- **Idempotent load:** each run overwrites only its own date partition (`ecb_rates$YYYYMMDD`) with a
  load job, so reruns and backfills never create duplicates.
- **BigQuery sandbox:** no DML (`INSERT/UPDATE/DELETE/MERGE`), so the loader uses load jobs and dbt
  uses view/table materializations. Tables and partitions expire after 60 days.
- **Tests:** not-null and accepted-values tests, plus singular tests for duplicates and non-positive rates.
