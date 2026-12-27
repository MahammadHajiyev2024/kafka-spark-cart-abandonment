"""Spark session and Delta helpers shared by the streaming jobs."""

import config
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery


def build_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", config.SHUFFLE_PARTITIONS)
        .config("spark.databricks.delta.snapshotPartitions", config.DELTA_SNAPSHOT_PARTITIONS)
        .getOrCreate()
    )


def append_to_delta(df: DataFrame, path: str, name: str) -> StreamingQuery:
    """Append a stream to a Delta table. Delta skips a batch it has already written."""
    return (
        df.writeStream.format("delta")
        .queryName(name)
        .outputMode("append")
        .option("checkpointLocation", f"{config.CHECKPOINT_ROOT}/{name}")
        .trigger(processingTime=config.TRIGGER_INTERVAL)
        .start(path)
    )
