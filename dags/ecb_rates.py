"""Daily ECB exchange-rate pipeline: load raw rates into BigQuery, then build and test dbt models."""
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task

PROJECT_DIR = Path(__file__).resolve().parent.parent
DBT_DIR = PROJECT_DIR / "dbt_ecb"
DBT_BIN = PROJECT_DIR / ".venv-dbt" / "bin" / "dbt"


@dag(
    schedule="30 15 * * 1-5",  # weekdays 15:30 UTC (17:30 Riga), after ECB publishes around 16:00 CET
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["practice"],
)
def ecb_rates():

    @task
    def load_rates(ds: str | None = None) -> int:
        """Overwrite this run's date partition in raw.ecb_rates; returns rows loaded."""
        from ecb_to_bq import load_day  # imported here so DAG parsing stays fast

        return load_day(ds)

    @task.bash
    def dbt_build() -> str:
        """Build and test all dbt models."""
        return f"cd {DBT_DIR} && {DBT_BIN} build"

    load_rates() >> dbt_build()


ecb_rates()
