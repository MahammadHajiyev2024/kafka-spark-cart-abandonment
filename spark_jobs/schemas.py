"""Schemas for clickstream events and the product catalog."""

from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType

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

PRODUCT_SCHEMA = StructType(
    [
        StructField("product_id", StringType()),
        StructField("product_name", StringType()),
        StructField("category", StringType()),
        StructField("unit_price", DecimalType(10, 2)),
    ]
)
