"""Bronze job: Kafka -> Delta, with valid events and dead letters in separate tables.

Each table has its own streaming query and checkpoint. Delta records the batch id of every
streaming append, so a batch replayed after a crash is skipped instead of written twice. The cost
is that Kafka is read twice, which is cheap here.
"""

import config
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from transforms import dead_letters, parse_events, valid_events


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("bronze_ingest")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_kafka(spark: SparkSession) -> DataFrame:
    # startingOffsets only applies to the first run; after that the checkpoint decides.
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", config.EVENTS_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", config.MAX_OFFSETS_PER_TRIGGER)
        .load()
    )


def append_to_delta(df: DataFrame, path: str, name: str) -> StreamingQuery:
    return (
        df.withColumn("ingested_at", F.current_timestamp())
        .writeStream.format("delta")
        .queryName(name)
        .outputMode("append")
        .option("checkpointLocation", f"{config.CHECKPOINT_ROOT}/{name}")
        .trigger(processingTime=config.TRIGGER_INTERVAL)
        .start(path)
    )


def main() -> None:
    spark = build_spark()
    parsed = parse_events(read_kafka(spark))

    append_to_delta(valid_events(parsed), config.BRONZE_EVENTS_PATH, "bronze_events")
    append_to_delta(dead_letters(parsed), config.BRONZE_DLQ_PATH, "bronze_dlq")

    # Raises if either query fails, so the container exits and Docker restarts the whole job.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
