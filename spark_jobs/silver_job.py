"""Silver job: Bronze events -> one row per finished shopping session."""

import config
from monitoring import start_monitoring
from pyspark.sql import functions as F
from streaming import append_to_delta, build_spark
from transforms import enrich_events, read_products, sessionize


def main() -> None:
    spark = build_spark("silver_job")
    start_monitoring(spark)
    products = read_products(spark, config.PRODUCTS_PATH)

    # On its first run the stream reads the whole existing table. Without event-time order, newer
    # files could move the watermark past older events, and those would be dropped as too late.
    events = (
        spark.readStream.format("delta")
        .option("withEventTimeOrder", "true")
        .load(config.BRONZE_EVENTS_PATH)
        .withWatermark("event_time", config.WATERMARK_DELAY)
    )
    sessions = sessionize(enrich_events(events, products), config.SESSION_GAP).withColumn(
        "processed_at", F.current_timestamp()
    )

    append_to_delta(sessions, config.SILVER_SESSIONS_PATH, "silver_sessions")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
