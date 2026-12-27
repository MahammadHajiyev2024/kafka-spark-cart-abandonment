"""Pure DataFrame transformations. Kafka and Delta I/O stays in the job entrypoints."""

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
from schemas import EVENT_SCHEMA, EVENT_TYPES, PRODUCT_SCHEMA

CORRUPT_COLUMN = "_corrupt_record"
MONEY = "decimal(12,2)"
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


def read_products(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.csv(path, header=True, schema=PRODUCT_SCHEMA)


def enrich_events(events: DataFrame, products: DataFrame) -> DataFrame:
    """Add category and price. A left join keeps events for products missing from the catalog."""
    catalog = products.select("product_id", "category", "unit_price")
    return events.join(F.broadcast(catalog), "product_id", "left")


def _items_left_in_cart(cart_events: Column) -> Column:
    """Distinct products added and not removed or bought afterwards.

    Compares event times, so the arrival order of events does not matter.
    """

    def still_in_cart(added: Column) -> Column:
        taken_out = F.exists(
            cart_events,
            lambda later: (later["event_time"] >= added["event_time"])
            & (
                (later["event_type"] == "purchase")
                | (
                    (later["event_type"] == "remove_from_cart")
                    & (later["product_id"] == added["product_id"])
                )
            ),
        )
        return (added["event_type"] == "add_to_cart") & ~taken_out

    return F.array_distinct(
        F.transform(
            F.filter(cart_events, still_in_cart),
            lambda item: F.struct(item["product_id"], item["unit_price"]),
        )
    )


def sessionize(events: DataFrame, gap: str) -> DataFrame:
    """One row per visit.

    A stream needs a watermark on event_time first; a row then appears once the watermark passes
    the last click plus the gap.
    """

    def count_of(event_type: str) -> Column:
        return F.count_if(F.col("event_type") == event_type)

    cart_event = F.when(
        F.col("event_type") != "page_view",
        F.struct("event_time", "event_type", "product_id", "unit_price"),
    )
    grouped = (
        events.groupBy("user_id", F.session_window("event_time", gap).alias("session"))
        .agg(
            F.max("event_time").alias("session_end"),
            count_of("page_view").alias("page_views"),
            count_of("add_to_cart").alias("add_to_cart_count"),
            count_of("remove_from_cart").alias("remove_from_cart_count"),
            count_of("purchase").alias("purchase_count"),
            F.sort_array(F.collect_set("category")).alias("categories_viewed"),
            F.collect_list(cart_event).alias("cart_events"),
        )
        .withColumn("items_left", _items_left_in_cart(F.col("cart_events")))
    )
    cart_value = F.aggregate(
        "items_left",
        F.lit(0).cast(MONEY),
        lambda total, item: (total + F.coalesce(item["unit_price"], F.lit(0))).cast(MONEY),
    )
    return grouped.select(
        "user_id",
        F.col("session.start").alias("session_start"),
        "session_end",
        "page_views",
        "add_to_cart_count",
        "remove_from_cart_count",
        "purchase_count",
        F.size("items_left").alias("cart_items_left"),
        cart_value.alias("estimated_cart_value"),
        "categories_viewed",
        ((F.col("purchase_count") == 0) & (F.size("items_left") > 0)).alias("is_abandoned"),
    )


def build_alerts(sessions: DataFrame) -> DataFrame:
    """Kafka messages for abandoned carts.

    The same session always gets the same alert_id, so a consumer can ignore a repeated alert.
    """
    start_micros = F.unix_micros("session_start").cast("string")
    alert = F.struct(
        F.sha2(F.concat_ws("|", "user_id", start_micros), 256).alias("alert_id"),
        "user_id",
        "session_start",
        "session_end",
        "cart_items_left",
        "estimated_cart_value",
    )
    return sessions.where("is_abandoned").select(
        F.col("user_id").alias("key"), F.to_json(alert).alias("value")
    )
