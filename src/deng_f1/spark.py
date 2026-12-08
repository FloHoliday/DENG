"""Spark session and lake paths shared by the bronze, silver and gold steps."""

import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from upath import UPath

# Google's Hadoop connector for gs:// paths, downloaded into the image (see Dockerfile).
GCS_CONNECTOR = os.environ.get("GCS_CONNECTOR_JAR", "/opt/jars/gcs-connector.jar")


def lake(*parts: str) -> UPath:
    """A path in the lake: gs://<bucket> (Terraform output `lake_uri`), from LAKE_URI.

    raw/, bronze/, silver/ and gold/ sit below it. Read here, not at import, because the
    image build runs the Spark smoke test without it.
    """
    root = os.environ.get("LAKE_URI", "")
    if not root.startswith("gs://"):
        raise ValueError(f"LAKE_URI must be gs://<bucket>, got {root!r}")
    # Delta only accepts absolute paths in delta.`<path>`.
    return UPath(root).absolute().joinpath(*parts)


def session(app: str) -> SparkSession:
    """A local Spark session (all executors in this process) with Delta Lake enabled.

    gs:// paths authenticate with Application Default Credentials: the service-account
    key in GOOGLE_APPLICATION_CREDENTIALS, the same key gcsfs and BigQuery use.
    """
    builder = (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # The largest input, one race's car_data, is about 0.8M rows; 4 GB leaves room
        # for the JVM's own memory and the other containers in an 8 GB Docker Desktop.
        .config("spark.driver.memory", "4g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        # BigQuery reads Parquet timestamps as TIMESTAMP only in this encoding.
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if os.path.exists(GCS_CONNECTOR):
        builder = (
            builder.config("spark.jars", GCS_CONNECTOR)
            .config(
                "spark.hadoop.fs.gs.impl",
                "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
            )
            .config(
                "spark.hadoop.fs.AbstractFileSystem.gs.impl",
                "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS",
            )
            .config("spark.hadoop.fs.gs.auth.type", "APPLICATION_DEFAULT")
            # Delta needs a log store that makes a commit file appear atomically on GCS.
            .config("spark.delta.logStore.gs.impl", "io.delta.storage.GCSLogStore")
            # The connector's vectored reads call a Hadoop method that Spark's Hadoop
            # client (3.4.2) does not have (NoSuchMethodError); our Parquet files are
            # small, so plain reads cost nothing.
            .config("spark.hadoop.parquet.hadoop.vectored.io.enabled", "false")
        )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
