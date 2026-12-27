"""Runtime settings for the Spark jobs, overridable through environment variables."""

import os

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
EVENTS_TOPIC = os.environ.get("EVENTS_TOPIC", "clickstream_events")

LAKEHOUSE_ROOT = os.environ.get("LAKEHOUSE_ROOT", "/app/lakehouse")
BRONZE_EVENTS_PATH = f"{LAKEHOUSE_ROOT}/bronze/events"
BRONZE_DLQ_PATH = f"{LAKEHOUSE_ROOT}/bronze/dlq"
CHECKPOINT_ROOT = f"{LAKEHOUSE_ROOT}/_checkpoints"

# Upper bound per micro-batch, so catching up on a backlog does not become one huge batch.
MAX_OFFSETS_PER_TRIGGER = int(os.environ.get("MAX_OFFSETS_PER_TRIGGER", "10000"))
TRIGGER_INTERVAL = os.environ.get("TRIGGER_INTERVAL", "10 seconds")
