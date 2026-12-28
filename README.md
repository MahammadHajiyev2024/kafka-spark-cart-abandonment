# Real-Time Cart Abandonment Pipeline

[![CI](https://github.com/MahammadHajiyev2024/kafka-spark-cart-abandonment/actions/workflows/ci.yml/badge.svg)](https://github.com/MahammadHajiyev2024/kafka-spark-cart-abandonment/actions/workflows/ci.yml)

A streaming pipeline that follows shoppers through an online store and detects when someone fills a
cart but leaves without buying. It is built with Kafka, Spark Structured Streaming and Delta Lake,
and runs locally in Docker.

![Dashboard with conversion rates, cart values by category and live alerts](docs/images/dashboard.png)

## Results

Measured on a 16 GB laptop with simulated shoppers:

| What was tested | Result |
|---|---|
| Bronze and Silver jobs killed three times each in the middle of a batch | No event or session lost or duplicated |
| Bronze stopped for 90 seconds while events kept coming | Caught up by itself, all 107,796 events stored exactly once |
| 30,000 events waiting after downtime | Read in batches of 10,000, caught up in about 75 seconds |
| Slow batches, traced to an unsuitable default setting in Delta | Typical Bronze batch down from 13.3 to 3.8 seconds |
| 1,018 small files merged in the Silver table | Reading it takes 0.13 seconds instead of about 3 |

How each test was done is described in [docs/decisions.md](docs/decisions.md).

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

- **Bronze** checks every event and sets bad ones aside with a reason.
- **Silver** groups each shopper's events into sessions and flags abandoned carts.
- **Gold** calculates hourly conversion and abandonment by category, and sends an alert for each abandoned cart.
- **Prometheus and Grafana** watch batch times and the Kafka backlog.

## Engineering Highlights

- **Bad data is expected.** By default the producer sends about 8% of events late and corrupts about
  2%. Rejected events keep their original text and a reason, so they can be investigated.
- **Broken JSON is caught reliably.** Spark does not return null for JSON it cannot parse, so a simple
  null check lets bad events through. The parser uses Spark's corrupt-record column instead.
- **Restarts don't lose or duplicate data.** Spark saves its position, and Delta skips a batch it has already
  written. The kill tests compared every session with a separate recalculation.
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

Kafka 4.2.0 (KRaft) · Spark 4.1.4 · Delta Lake 4.4.1 · Python 3.12 · Streamlit · Prometheus · Grafana ·
Docker Compose · uv · pytest · Ruff · GitHub Actions

## Run It

You need Docker with Compose, about 8 GB of memory for Docker, and about 12 GB of disk space.

```bash
git clone https://github.com/MahammadHajiyev2024/kafka-spark-cart-abandonment.git
cd kafka-spark-cart-abandonment
docker compose build
docker compose -f docker-compose.yml -f docker-compose.demo.yml up -d
```

This starts demo mode, where a session closes after about 90 quiet seconds. Open the dashboard at
<http://localhost:8501>. The build takes about 5 minutes, and the first results appear about 4 minutes after
starting.

The alerts can also be read straight from Kafka:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic abandoned_carts --from-beginning --max-messages 5
```

To stop everything and keep the data:

```bash
docker compose stop
```

**Normal mode** waits about 25 minutes after a shopper's last click, which is more realistic. It uses its own
tables:

```bash
docker compose up -d
```

**Maintenance:** every batch adds small files. Merge them from time to time while the pipeline is stopped. For
the demo tables, add the same two `-f` options as above.

```bash
docker compose run --rm optimize-tables
```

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

You need [uv](https://docs.astral.sh/uv/) and Java 17 or 21.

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
| `docs/` | Design decisions and test results |

## Future Work

- Schema Registry with Avro. Strict validation and the dead-letter table cover the need for now.
- A Kafka cluster with several brokers. One is enough for a local demo.

## License

[MIT](LICENSE)
