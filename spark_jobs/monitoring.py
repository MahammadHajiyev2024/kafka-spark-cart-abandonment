"""Shows each streaming query's progress as Prometheus metrics.

Spark reports what every batch did: how long it took, how many rows it read and how far it is in
Kafka. A listener copies those numbers to a small web page that Prometheus reads.
"""

import json
import time

import config
from prometheus_client import REGISTRY, CollectorRegistry, Counter, Gauge, start_http_server
from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener


class ProgressMetrics:
    def __init__(self, registry: CollectorRegistry = REGISTRY) -> None:
        def gauge(name: str, text: str, *labels: str) -> Gauge:
            return Gauge(name, text, ["query", *labels], registry=registry)

        def counter(name: str, text: str) -> Counter:
            return Counter(name, text, ["query"], registry=registry)

        self.duration = gauge("stream_batch_duration_seconds", "Duration of the last batch")
        self.last_report = gauge("stream_last_report_timestamp_seconds", "Last sign of life")
        self.state_rows = gauge("stream_state_rows", "Rows Spark remembers between batches")
        self.position = gauge(
            "stream_kafka_position", "Next Kafka offset to read", "topic", "partition"
        )
        self.batches = counter("stream_batches_total", "Finished batches")
        self.rows = counter("stream_input_rows_total", "Rows read")
        self.late_rows = counter("stream_late_rows_dropped_total", "Rows dropped as too late")

    def record(self, progress: dict) -> None:
        """Update the metrics from one progress report."""
        query = progress["name"]
        self.last_report.labels(query).set(time.time())
        self.duration.labels(query).set(progress["durationMs"]["triggerExecution"] / 1000)
        self.batches.labels(query).inc()
        self.rows.labels(query).inc(progress["numInputRows"])

        operators = progress["stateOperators"]
        if operators:
            self.state_rows.labels(query).set(sum(o["numRowsTotal"] for o in operators))
            self.late_rows.labels(query).inc(sum(o["numRowsDroppedByWatermark"] for o in operators))

        for source in progress["sources"]:
            if source["description"].startswith("KafkaV2"):
                for topic, partitions in source["endOffset"].items():
                    for partition, offset in partitions.items():
                        self.position.labels(query, topic, partition).set(offset)


class MetricsListener(StreamingQueryListener):
    def __init__(self, metrics: ProgressMetrics) -> None:
        self.metrics = metrics
        self.names: dict[str, str] = {}

    def onQueryStarted(self, event) -> None:
        self.names[str(event.id)] = event.name

    def onQueryProgress(self, event) -> None:
        self.metrics.record(json.loads(event.progress.json))

    def onQueryIdle(self, event) -> None:
        # No new data: the query is healthy, but it has no batch to report.
        self.metrics.last_report.labels(self.names[str(event.id)]).set(time.time())

    def onQueryTerminated(self, event) -> None: ...


def start_monitoring(spark: SparkSession) -> None:
    """Call this before starting any query, so that none of its batches are missed."""
    spark.streams.addListener(MetricsListener(ProgressMetrics()))
    start_http_server(config.METRICS_PORT)
