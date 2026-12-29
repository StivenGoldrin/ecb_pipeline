"""Fetch ECB euro reference rates for one day and load them into a BigQuery date partition."""
import csv
import io
import sys
from datetime import datetime, timezone

import requests
from google.cloud import bigquery

PROJECT_ID = "your-gcp-project-id"  # change to your GCP project ID
DATASET_ID = f"{PROJECT_ID}.raw"
TABLE_ID = f"{DATASET_ID}.ecb_rates"
CURRENCIES = ["USD", "GBP", "JPY", "CHF", "PLN", "SEK"]
ECB_URL = "https://data-api.ecb.europa.eu/service/data/EXR/D.{currencies}.EUR.SP00.A"

SCHEMA = [
    bigquery.SchemaField("rate_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("currency", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("rate", "NUMERIC", mode="REQUIRED"),
    bigquery.SchemaField("loaded_at", "TIMESTAMP", mode="REQUIRED"),
]


def fetch_rates(day: str) -> list[dict]:
    """Return one row per currency for `day` (YYYY-MM-DD); empty on weekends and holidays."""
    response = requests.get(
        ECB_URL.format(currencies="+".join(CURRENCIES)),
        params={"startPeriod": day, "endPeriod": day, "format": "csvdata"},
        timeout=30,
    )
    if response.status_code == 404:  # ECB answers 404 when there is no data for the period
        return []
    response.raise_for_status()
    return [
        {"rate_date": row["TIME_PERIOD"], "currency": row["CURRENCY"], "rate": row["OBS_VALUE"]}
        for row in csv.DictReader(io.StringIO(response.text))
    ]


def ensure_table(client: bigquery.Client) -> None:
    """Create the raw dataset and the day-partitioned table if they don't exist yet."""
    dataset = bigquery.Dataset(DATASET_ID)
    dataset.location = "EU"
    client.create_dataset(dataset, exists_ok=True)

    table = bigquery.Table(TABLE_ID, schema=SCHEMA)
    table.time_partitioning = bigquery.TimePartitioning(field="rate_date")
    client.create_table(table, exists_ok=True)


def load_day(day: str) -> int:
    """Replace the partition for `day` with fresh ECB rates; safe to rerun. Returns rows loaded."""
    rates = fetch_rates(day)
    if not rates:
        return 0

    loaded_at = datetime.now(timezone.utc).isoformat()
    rows = [rate | {"loaded_at": loaded_at} for rate in rates]

    client = bigquery.Client(project=PROJECT_ID)
    ensure_table(client)
    job_config = bigquery.LoadJobConfig(
        schema=SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    partition = f"{TABLE_ID}${day.replace('-', '')}"  # e.g. raw.ecb_rates$20261215
    client.load_table_from_json(rows, partition, job_config=job_config).result()
    return len(rows)


if __name__ == "__main__":
    print(f"Loaded {load_day(sys.argv[1])} rows")
