"""Pure DataFrame transformations. Kafka and Delta I/O stays in the job entrypoints."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
from schemas import EVENT_SCHEMA, EVENT_TYPES

CORRUPT_COLUMN = "_corrupt_record"
KAFKA_COLUMNS = ("kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp")


def parse_events(raw: DataFrame) -> DataFrame:
    """Parse Kafka records and set `error_reason`, which is null only for valid events.

    from_json does not return null for broken JSON: it returns a struct with null (or partially
    filled) fields. Spark reports the failure through the corrupt-record column instead.
    """
    schema = StructType([*EVENT_SCHEMA.fields, StructField(CORRUPT_COLUMN, StringType())])
    options = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT_COLUMN}

    parsed = raw.select(
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    ).withColumn("event", F.from_json("raw_value", schema, options))

    malformed = F.col("event").isNull() | F.col(f"event.{CORRUPT_COLUMN}").isNotNull()
    missing_field = F.lit(False)
    for name in EVENT_SCHEMA.fieldNames():
        missing_field = missing_field | F.col(f"event.{name}").isNull()

    return parsed.withColumn(
        "error_reason",
        F.when(malformed, "malformed_json")
        .when(missing_field, "missing_field")
        .when(~F.col("event.event_type").isin(*EVENT_TYPES), "invalid_event_type"),
    )


def valid_events(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.col("error_reason").isNull()).select(
        *[F.col(f"event.{name}").alias(name) for name in EVENT_SCHEMA.fieldNames()],
        *KAFKA_COLUMNS,
    )


def dead_letters(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.col("error_reason").isNotNull()).select(
        "raw_value", "error_reason", *KAFKA_COLUMNS
    )
