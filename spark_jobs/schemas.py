"""Schema contract for events on the `clickstream_events` topic."""

from pyspark.sql.types import StringType, StructField, StructType, TimestampType

EVENT_TYPES = ("page_view", "add_to_cart", "remove_from_cart", "purchase")

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("user_id", StringType()),
        StructField("product_id", StringType()),
        StructField("event_type", StringType()),
        StructField("event_time", TimestampType()),
    ]
)
