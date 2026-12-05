"""Publish the gold tables of one race to BigQuery, where the strategist queries them.

Spark builds gold in the lake (Delta on GCS); this step only copies a race's finished rows
into BigQuery, which does no transformation of its own. Every table is partitioned by
race_date, and a race is loaded into exactly its own day partition with WRITE_TRUNCATE:
one atomic load job per table, free of charge, and a rerun replaces only that race.

Enabled when BQ_DATASET is set (Terraform output `gold_dataset`, e.g. my-project.gold);
it needs the lake on GCS, because load jobs read the race's Parquet files from there.
"""

import os
from datetime import date

from google.cloud import bigquery
from google.cloud.exceptions import NotFound
from pyspark.sql import DataFrame

from .spark import lake

DATASET = os.environ.get("BQ_DATASET", "")
PARTITION_FIELD = "race_date"
# Clustering per table (see README, partitioning and clustering): empty for now, because
# a race's partition is far below the size at which BigQuery clustering pays off.
CLUSTERING: dict[str, list[str]] = {}


def enabled() -> bool:
    return bool(DATASET)


def _client() -> bigquery.Client:
    project = DATASET.split(".")[0]
    return bigquery.Client(project=project)


def publish(df: DataFrame, table: str, session_key: int, race_date: date) -> None:
    """Replace one race's rows of `table` in BigQuery with `df` (all rows of one race).

    `df` may be empty (a race without an undercut): the load then empties the partition.
    """
    if not str(lake()).startswith("gs://"):
        raise ValueError("BQ_DATASET needs the lake on GCS (LAKE_URI=gs://...)")
    other = df.where(f"{PARTITION_FIELD} <> DATE'{race_date}'").count()
    if other:
        raise ValueError(
            f"{table}: {other} rows with a race_date other than {race_date}"
        )

    # The race's rows as Parquet in the bucket, the source of the load job.
    staging = lake("_bq_staging", table, str(session_key))
    df.coalesce(1).write.mode("overwrite").parquet(str(staging))
    try:
        _load(f"{staging}/*.parquet", table, race_date)
    finally:
        staging.fs.rm(staging.path, recursive=True)


def _load(uri: str, table: str, race_date: date) -> None:
    client = _client()
    table_id = f"{DATASET}.{table}"
    schema_update_options = []
    try:
        client.get_table(table_id)
        # Existing table: write into the race's day partition only.
        destination = f"{table_id}${race_date:%Y%m%d}"
        # Spark marks some computed columns NOT NULL (REQUIRED in Parquet); another race
        # can come in as NULLABLE, which BigQuery only accepts with relaxation.
        schema_update_options = [bigquery.SchemaUpdateOption.ALLOW_FIELD_RELAXATION]
    except NotFound:
        destination = table_id  # first race: the load creates the table
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY, field=PARTITION_FIELD
        ),
        clustering_fields=CLUSTERING.get(table) or None,
        schema_update_options=schema_update_options,
    )
    client.load_table_from_uri(uri, destination, job_config=job_config).result()


def drop_tables(tables: list[str]) -> None:
    """Delete the gold tables (full refresh: a changed definition needs a new schema)."""
    client = _client()
    for table in tables:
        client.delete_table(f"{DATASET}.{table}", not_found_ok=True)
        print(f"full refresh: dropped BigQuery table {DATASET}.{table}")
