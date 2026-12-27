"""Gold job: Silver sessions -> abandoned-cart alerts in Kafka."""

import config
from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery
from streaming import build_spark
from transforms import build_alerts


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


def main() -> None:
    spark = build_spark("gold_job")
    sessions = spark.readStream.format("delta").load(config.SILVER_SESSIONS_PATH)

    send_to_kafka(build_alerts(sessions), config.ALERTS_TOPIC, "abandoned_cart_alerts")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
