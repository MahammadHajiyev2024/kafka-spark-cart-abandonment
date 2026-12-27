# Real-Time Cart Abandonment Pipeline

[![CI](https://github.com/MahammadHajiyev2024/kafka-spark-cart-abandonment/actions/workflows/ci.yml/badge.svg)](https://github.com/MahammadHajiyev2024/kafka-spark-cart-abandonment/actions/workflows/ci.yml)

A streaming pipeline that follows shoppers through an online store and detects when someone fills a
cart but leaves without buying. It is built with Kafka, Spark Structured Streaming and Delta Lake,
and runs locally in Docker.

**This project is in progress.** The table below shows what works today.

| Stage | What it does | Status |
|---|---|---|
| Event producer | Simulates shoppers, including late and broken events | Done |
| Infrastructure | Kafka, a Spark cluster with two workers, CI | Done |
| Bronze | Validates events and sets bad ones aside with a reason | Done |
| Silver | Groups each shopper's events into sessions | Planned |
| Gold and alerts | Conversion metrics and abandoned-cart alerts | Planned |
| Performance tuning | Skewed traffic, backpressure, file compaction | Planned |
| Monitoring and dashboard | Grafana and Streamlit | Planned |

## Architecture

```mermaid
flowchart LR
    P[Event producer] --> K[(Kafka<br/>clickstream_events)]
    K --> B[Bronze job]
    B -->|valid| E[(Bronze events)]
    B -->|rejected| D[(Dead-letter table)]
    E -.-> S[Silver sessions]
    S -.-> G[(Gold metrics)]
    S -.-> A[(Kafka<br/>abandoned_carts)]
    G -.-> U[Dashboard]
    A -.-> U
```

Dotted lines are planned.

## Engineering Highlights

- **Bad data is expected.** By default the producer sends about 8% of events late and corrupts about
  2%. Rejected events keep their original text and a reason, so they can be investigated.
- **Broken JSON is caught reliably.** Spark does not return null for JSON it cannot parse, so a simple
  null check lets bad events through. The parser uses Spark's corrupt-record column instead.
- **Restarts don't lose or duplicate events.** I killed the Bronze job three times in the middle of a batch.
  All 3,473 events in Kafka ended up in Bronze exactly once.
- **Transformations are testable.** They are kept apart from Kafka and storage code, so CI tests them
  without a running cluster.
- **One Docker image for every Python and Spark service.** The driver and workers always run the same
  Python version, which PySpark requires.

The reasoning and trade-offs are in [docs/decisions.md](docs/decisions.md).

## Tech Stack

Kafka 4.2.0 (KRaft) · Spark 4.1.4 · Delta Lake 4.4.1 · Python 3.12 · Docker Compose · uv · pytest ·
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

The Spark cluster page is at <http://localhost:8080>. To stop everything:

```bash
docker compose stop
```

## Run the Tests

You need [uv](https://docs.astral.sh/uv/) and Java 17.

```bash
uv sync --group dev
uv run ruff check .
uv run pytest -v
```

## Repository Layout

| Path | Contents |
|---|---|
| `producer/` | Shopper simulator |
| `spark_jobs/` | Event schema, transformations and the Bronze streaming job |
| `seed/` | Product catalog |
| `tests/` | Unit tests |
| `docs/` | Design decisions |

## Future Work

- Schema Registry with Avro. Strict validation and the dead-letter table cover the need for now.
- A Kafka cluster with several brokers. One is enough for a local demo.
