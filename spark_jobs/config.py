"""Runtime settings for the Spark jobs, overridable through environment variables."""

import os

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
EVENTS_TOPIC = os.environ.get("EVENTS_TOPIC", "clickstream_events")
ALERTS_TOPIC = os.environ.get("ALERTS_TOPIC", "abandoned_carts")

PRODUCTS_PATH = os.environ.get("PRODUCTS_PATH", "/app/seed/products.csv")

LAKEHOUSE_ROOT = os.environ.get("LAKEHOUSE_ROOT", "/app/lakehouse")
BRONZE_EVENTS_PATH = f"{LAKEHOUSE_ROOT}/bronze/events"
BRONZE_DLQ_PATH = f"{LAKEHOUSE_ROOT}/bronze/dlq"
SILVER_SESSIONS_PATH = f"{LAKEHOUSE_ROOT}/silver/sessions"
GOLD_FUNNEL_PATH = f"{LAKEHOUSE_ROOT}/gold/funnel_metrics"
CHECKPOINT_ROOT = f"{LAKEHOUSE_ROOT}/_checkpoints"

METRICS_PORT = int(os.environ.get("METRICS_PORT", "9108"))

# Upper bound per micro-batch, so catching up on a backlog does not become one huge batch.
MAX_OFFSETS_PER_TRIGGER = int(os.environ.get("MAX_OFFSETS_PER_TRIGGER", "10000"))
TRIGGER_INTERVAL = os.environ.get("TRIGGER_INTERVAL", "10 seconds")

# A session ends after this much quiet time. The watermark is the extra wait for late events.
SESSION_GAP = os.environ.get("SESSION_GAP", "15 minutes")
WATERMARK_DELAY = os.environ.get("WATERMARK_DELAY", "10 minutes")

# Gold totals are kept per window, and stay open for sessions that arrive up to an hour late.
METRICS_WINDOW = os.environ.get("METRICS_WINDOW", "1 hour")
METRICS_WATERMARK = os.environ.get("METRICS_WATERMARK", "1 hour")

# Stateful queries keep the value from their first run; changing it needs a new checkpoint.
SHUFFLE_PARTITIONS = os.environ.get("SHUFFLE_PARTITIONS", "4")

# Delta rebuilds a table's file list after each write, in 50 tasks by default. These tables have a
# few hundred files and each job has one or two cores, so 50 tasks cost far more than the write.
DELTA_SNAPSHOT_PARTITIONS = os.environ.get("DELTA_SNAPSHOT_PARTITIONS", "2")
