# Real-Time Cart Abandonment Pipeline

[![CI](https://github.com/MahammadHajiyev2024/kafka-spark-cart-abandonment/actions/workflows/ci.yml/badge.svg)](https://github.com/MahammadHajiyev2024/kafka-spark-cart-abandonment/actions/workflows/ci.yml)

A streaming pipeline that follows shoppers through an online store and detects when someone fills a
cart but leaves without buying. It is built with Kafka, Spark Structured Streaming and Delta Lake,
and runs locally in Docker.

![Dashboard with conversion rates, cart values by category and live alerts](docs/images/dashboard.png)

**This project is in progress.** The table below shows what works today.

| Stage | What it does | Status |
|---|---|---|
| Event producer | Simulates shoppers, including late and broken events | Done |
| Infrastructure | Kafka, a Spark cluster with two workers, CI | Done |
| Bronze | Validates events and sets bad ones aside with a reason | Done |
| Silver | Groups each shopper's events into sessions and flags abandoned carts | Done |
| Alerts | Sends each abandoned cart to a Kafka topic | Done |
| Gold metrics | Hourly conversion and abandonment by category | Done |
| Performance tuning | Skewed traffic, backpressure, file compaction | Done |
| Dashboard | Live conversion rates, cart values and alerts | Done |
| Monitoring | Batch times and Kafka backlog in Prometheus and Grafana | Done |

## Architecture

```mermaid
flowchart LR
    P[Event producer] --> K[(Kafka<br/>clickstream_events)]
    K --> B[Bronze job]
    B -->|valid| E[(Bronze events)]
    B -->|rejected| D[(Dead-letter table)]
    E --> S[Silver sessions]
    S --> G[(Gold metrics)]
    S --> A[(Kafka<br/>abandoned_carts)]
    S --> U[Dashboard]
    G --> U
    A --> U
```

## Engineering Highlights

- **Bad data is expected.** By default the producer sends about 8% of events late and corrupts about
  2%. Rejected events keep their original text and a reason, so they can be investigated.
- **Broken JSON is caught reliably.** Spark does not return null for JSON it cannot parse, so a simple
  null check lets bad events through. The parser uses Spark's corrupt-record column instead.
- **Restarts don't lose or duplicate data.** The Bronze and Silver jobs were each killed three times in the
  middle of a batch. All 3,473 test events reached Bronze exactly once, and all 177 finished Silver sessions matched a separate
  recalculation from Bronze.
- **Repeated alerts are recognisable.** Sending to Kafka is not exactly-once, so every alert has a stable ID
  that lets a consumer ignore repeats.
- **Metrics can be recalculated safely.** Gold stores totals, not increments. Processing all of Silver a second
  time rewrote every row and changed no values.
- **Late events still count.** A session stays open long enough for a delayed purchase to arrive, so that
  shopper is not reported as having abandoned the cart.
- **Transformations are testable.** They are kept apart from Kafka and storage code, so CI tests them
  without a running cluster.
- **One Docker image for every Python and Spark service.** The driver and workers always run the same
  Python version, which PySpark requires.

The reasoning and trade-offs are in [docs/decisions.md](docs/decisions.md).

## Tech Stack

Kafka 4.2.0 (KRaft) · Spark 4.1.4 · Delta Lake 4.4.1 · Streamlit · Prometheus · Grafana · Python 3.12 · Docker Compose · uv · pytest ·
Ruff · GitHub Actions

## Run It

You need Docker with Compose.

```bash
docker compose build
docker compose up -d
```

See the simulated events arriving in Kafka:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic clickstream_events --max-messages 5
```

The Spark cluster page is at <http://localhost:8080>, and the Silver job's page is at
<http://localhost:4041>.

A session normally closes about 25 minutes after the shopper's last click. To see results sooner, use demo
mode, where results appear within a few minutes:

```bash
docker compose -f docker-compose.yml -f docker-compose.demo.yml up -d
```

Then open the dashboard at <http://localhost:8501>. The alerts can also be read straight from Kafka:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic abandoned_carts
```

To stop everything:

```bash
docker compose stop
```

Every batch adds small files. While the pipeline is stopped, merge them from time to time:

```bash
docker compose run --rm optimize-tables
```

For the demo tables, add the same two `-f` options as above.

## Monitoring

![Grafana page where the number of waiting events climbs and then drops](docs/images/monitoring.png)

Here the Bronze job was stopped for about 90 seconds. Unread events piled up in Kafka, and Bronze caught up
after its restart without losing any.

Monitoring is optional and uses about 300 MB of memory:

```bash
docker compose --profile monitoring up -d
```

Open Grafana at <http://localhost:3000>. No login is needed, and it only accepts connections from your own
computer. Stop everything with the same option, because a plain `docker compose stop` leaves the monitoring
running:

```bash
docker compose --profile monitoring stop
```

## Run the Tests

You need [uv](https://docs.astral.sh/uv/) and Java 17.

```bash
uv sync --group dev --group dashboard
uv run ruff check .
uv run pytest -v
```

## Repository Layout

| Path | Contents |
|---|---|
| `producer/` | Shopper simulator |
| `spark_jobs/` | Schemas, transformations and the streaming jobs |
| `dashboard/` | Streamlit dashboard |
| `observability/` | Prometheus settings and Grafana pages |
| `seed/` | Product catalog |
| `tests/` | Unit tests |
| `docs/` | Design decisions |

## Future Work

- Schema Registry with Avro. Strict validation and the dead-letter table cover the need for now.
- A Kafka cluster with several brokers. One is enough for a local demo.
