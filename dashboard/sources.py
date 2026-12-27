"""Read-only access to the Delta tables and the alerts topic. No Spark needed."""

import json
import os
import time
from datetime import datetime

import pandas as pd
from confluent_kafka import Consumer, KafkaException, TopicPartition
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

LAKEHOUSE_ROOT = os.environ.get("LAKEHOUSE_ROOT", "/app/lakehouse")
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
ALERTS_TOPIC = os.environ.get("ALERTS_TOPIC", "abandoned_carts")

SESSION_COLUMNS = ["session_end", "purchase_count", "estimated_cart_value", "is_abandoned"]


def _read(table: str, time_column: str, since: datetime | None, columns=None) -> pd.DataFrame:
    try:
        delta = DeltaTable(f"{LAKEHOUSE_ROOT}/{table}")
    except TableNotFoundError:
        return pd.DataFrame()
    filters = [(time_column, ">", since)] if since else None
    return delta.to_pandas(columns=columns, filters=filters)


def sessions(since: datetime | None) -> pd.DataFrame:
    return _read("silver/sessions", "session_end", since, SESSION_COLUMNS)


def funnel_metrics(since: datetime | None) -> pd.DataFrame:
    return _read("gold/funnel_metrics", "window_end", since)


def recent_alerts(per_partition: int = 30, timeout: float = 3.0) -> list[dict]:
    """The newest alerts of every partition. Reads by position, so no offsets are committed."""
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": "dashboard",
            "enable.auto.commit": False,
            "enable.partition.eof": False,
        }
    )
    try:
        topic = consumer.list_topics(ALERTS_TOPIC, timeout=timeout).topics[ALERTS_TOPIC]
        positions, expected = [], 0
        for partition in topic.partitions:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(ALERTS_TOPIC, partition), timeout=timeout
            )
            start = max(low, high - per_partition)
            positions.append(TopicPartition(ALERTS_TOPIC, partition, start))
            expected += high - start
        consumer.assign(positions)

        alerts, deadline = [], time.monotonic() + timeout
        while len(alerts) < expected and time.monotonic() < deadline:
            for message in consumer.consume(expected - len(alerts), timeout=0.5):
                if message.error() is None:
                    alerts.append(json.loads(message.value()))
        return alerts
    except KafkaException as error:
        raise ConnectionError("Kafka is not reachable") from error
    finally:
        consumer.close()
