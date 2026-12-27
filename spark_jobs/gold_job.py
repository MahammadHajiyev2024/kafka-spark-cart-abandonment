"""Gold job: Silver sessions -> abandoned-cart alerts in Kafka and funnel metrics in Delta."""

import config
from delta.tables import DeltaTable
from monitoring import start_monitoring
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery
from streaming import build_spark
from transforms import build_alerts, build_funnel_metrics


def send_to_kafka(messages: DataFrame, topic: str, name: str) -> StreamingQuery:
    # At least once: a batch repeated after a crash is sent again. Consumers use alert_id to
    # ignore the repeat.
    return (
        messages.writeStream.format("kafka")
        .queryName(name)
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", topic)
        .option("checkpointLocation", f"{config.CHECKPOINT_ROOT}/{name}")
        .trigger(processingTime=config.TRIGGER_INTERVAL)
        .start()
    )


def upsert_metrics(spark: SparkSession, metrics: DataFrame, path: str, name: str) -> StreamingQuery:
    """Merge each batch's totals into the table.

    The rows are running totals, not increments, so merging a repeated batch changes nothing.
    """
    table = DeltaTable.createIfNotExists(spark).location(path).addColumns(metrics.schema).execute()
    same_row = "t.window_start = s.window_start AND t.category = s.category"

    def merge(batch: DataFrame, batch_id: int) -> None:
        (
            table.alias("t")
            .merge(batch.alias("s"), same_row)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    return (
        metrics.writeStream.foreachBatch(merge)
        .queryName(name)
        .outputMode("update")
        .option("checkpointLocation", f"{config.CHECKPOINT_ROOT}/{name}")
        .trigger(processingTime=config.TRIGGER_INTERVAL)
        .start()
    )


def main() -> None:
    spark = build_spark("gold_job")
    start_monitoring(spark)
    sessions = spark.readStream.format("delta").load(config.SILVER_SESSIONS_PATH)

    send_to_kafka(build_alerts(sessions), config.ALERTS_TOPIC, "abandoned_cart_alerts")

    # Event-time order matters only while the first run reads the existing table (see silver_job).
    timed_sessions = (
        spark.readStream.format("delta")
        .option("withEventTimeOrder", "true")
        .load(config.SILVER_SESSIONS_PATH)
        .withWatermark("session_end", config.METRICS_WATERMARK)
    )
    metrics = build_funnel_metrics(timed_sessions, config.METRICS_WINDOW)
    upsert_metrics(spark, metrics, config.GOLD_FUNNEL_PATH, "funnel_metrics")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
