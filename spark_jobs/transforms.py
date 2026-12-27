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


def _value_of(items: str) -> Column:
    return F.aggregate(
        items,
        F.lit(0).cast(MONEY),
        lambda total, item: (total + F.coalesce(item["unit_price"], F.lit(0))).cast(MONEY),
    )


def _cart_outcomes(cart_events: Column) -> Column:
    """What happened to each product: `bought`, `removed` or `left`.

    An added product's outcome is the first later event that takes it out of the cart. A purchase
    buys the whole cart. Event times are compared, so the arrival order does not matter.
    """

    def outcome(event: Column) -> Column:
        taken_out = F.filter(
            cart_events,
            lambda later: (later["event_time"] >= event["event_time"])
            & (
                (later["event_type"] == "purchase")
                | (
                    (later["event_type"] == "remove_from_cart")
                    & (later["product_id"] == event["product_id"])
                )
            ),
        )
        first = F.array_min(
            F.transform(taken_out, lambda e: F.struct(e["event_time"], e["event_type"]))
        )
        result = (
            F.when(first.isNull(), "left")
            .when(first["event_type"] == "purchase", "bought")
            .otherwise("removed")
        )
        return F.struct(
            event["product_id"].alias("product_id"),
            event["category"].alias("category"),
            event["unit_price"].alias("unit_price"),
            result.alias("outcome"),
        )

    # Purchases are kept too: their product counts as bought even if its add event was rejected.
    added_or_bought = F.filter(cart_events, lambda e: e["event_type"] != "remove_from_cart")
    return F.transform(added_or_bought, outcome)


def _items_with(outcome: str) -> Column:
    matching = F.filter("cart_outcomes", lambda item: item["outcome"] == outcome)
    return F.array_distinct(F.transform(matching, lambda item: item.dropFields("outcome")))


def sessionize(events: DataFrame, gap: str) -> DataFrame:
    """One row per visit.

    A stream needs a watermark on event_time first; a row then appears once the watermark passes
    the last click plus the gap.
    """

    def count_of(event_type: str) -> Column:
        return F.count_if(F.col("event_type") == event_type)

    cart_event = F.when(
        F.col("event_type") != "page_view",
        F.struct("event_time", "event_type", "product_id", "category", "unit_price"),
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
        .withColumn("cart_outcomes", _cart_outcomes(F.col("cart_events")))
        .withColumn("items_left", _items_with("left"))
        .withColumn("items_bought", _items_with("bought"))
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
        _value_of("items_left").alias("estimated_cart_value"),
        "categories_viewed",
        "items_left",
        "items_bought",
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


def build_funnel_metrics(sessions: DataFrame, window: str) -> DataFrame:
    """Session outcomes per time window and category.

    A session counts for every category the shopper touched, but as converted or abandoned only
    for the categories of the items that were bought or left behind.
    """

    def in_category(items: str) -> Column:
        return F.filter(items, lambda item: item["category"] == F.col("category"))

    per_category = (
        sessions.withColumn("category", F.explode("categories_viewed"))
        .withColumn("left_here", in_category("items_left"))
        .withColumn("converted", F.size(in_category("items_bought")) > 0)
        .withColumn("abandoned", F.col("is_abandoned") & (F.size("left_here") > 0))
        .withColumn(
            "abandoned_value",
            F.when(F.col("abandoned"), _value_of("left_here")).otherwise(F.lit(0).cast(MONEY)),
        )
    )
    return (
        per_category.groupBy(F.window("session_end", window).alias("w"), "category")
        .agg(
            F.count("*").alias("total_sessions"),
            F.count_if("converted").alias("converted_sessions"),
            F.count_if("abandoned").alias("abandoned_sessions"),
            F.sum("abandoned_value").alias("abandoned_cart_value"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "category",
            "total_sessions",
            "converted_sessions",
            "abandoned_sessions",
            F.round(F.col("converted_sessions") / F.col("total_sessions"), 4).alias(
                "conversion_rate"
            ),
            "abandoned_cart_value",
        )
    )
