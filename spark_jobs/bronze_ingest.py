"""Bronze job: Kafka -> Delta, with valid events and dead letters in separate tables.

Each table has its own streaming query and checkpoint. Delta records the batch id of every
streaming append, so a batch replayed after a crash is skipped instead of written twice. The cost
is that Kafka is read twice, which is cheap here.
"""

import config
from monitoring import start_monitoring
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from streaming import append_to_delta, build_spark
from transforms import dead_letters, parse_events, valid_events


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


def main() -> None:
    spark = build_spark("bronze_ingest")
    start_monitoring(spark)
    parsed = parse_events(read_kafka(spark))
    events = valid_events(parsed).withColumn("ingested_at", F.current_timestamp())
    rejected = dead_letters(parsed).withColumn("ingested_at", F.current_timestamp())

    append_to_delta(events, config.BRONZE_EVENTS_PATH, "bronze_events")
    append_to_delta(rejected, config.BRONZE_DLQ_PATH, "bronze_dlq")

    # Raises if either query fails, so the container exits instead of running half-working.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
