# Real-Time Cart Abandonment Pipeline

[![CI](https://github.com/MahammadHajiyev2024/kafka-spark-cart-abandonment/actions/workflows/ci.yml/badge.svg)](https://github.com/MahammadHajiyev2024/kafka-spark-cart-abandonment/actions/workflows/ci.yml)

This project watches simulated shoppers move through an online store and picks out the ones who fill a
cart and leave without buying. Events go through Kafka into Spark Structured Streaming and end up in
Delta Lake tables. An alert goes back to Kafka for each abandoned cart. Everything runs in Docker on one
laptop.

![Dashboard with the conversion trend, a table by category and the latest alerts](docs/images/dashboard.png)

## How It Works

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

The Bronze job checks every event. Anything it can't use goes to a dead-letter table with the original
text and the reason it was rejected. The producer corrupts about 2% of events on purpose, so that table
always has something in it.

Silver groups each shopper's events into sessions. About 8% of events are delivered late, by up to 15
minutes, so it waits before closing a session. Otherwise it would miss a late purchase and report the shopper
by mistake. Gold keeps hourly totals per category and sends the alerts.

Spark can crash after sending alerts but before saving its progress, and then it sends them again. I
accepted that and gave every alert a fixed ID, so whatever reads the topic can skip repeats. The Delta tables
don't have this problem because Delta skips a batch it has already written.

## Does It Survive a Crash?

I killed the Bronze and Silver jobs three times each in the middle of a batch. After the restarts I compared
the tables with Kafka and with a separate recalculation of the sessions. Nothing was missing or stored twice.

Killing jobs also turned up a bug in Spark 4.1.1, which crashed whenever it had to repeat an unfinished Kafka
batch ([SPARK-57438](https://issues.apache.org/jira/browse/SPARK-57438)). That is why the project is on 4.1.4.

## Making It Faster

Early on, batches of about 100 rows could take up to 27 seconds. Most of that time went to Delta, which rebuilds
its list of table files in 50 tasks by default. That is far too many for tables this small. With 2 tasks
and lower memory limits, the median Bronze batch went from 13.3 seconds to 3.8.

Small files were the other problem. The Silver table had collected 1,018 of them and took about 3 seconds to
read. After merging it takes 0.13.

I kept notes on each decision, with its test and its downside, in [docs/decisions.md](docs/decisions.md).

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

The build takes about 5 minutes. After starting, give it about 4 more before looking at the dashboard on
<http://localhost:8501>. These commands use demo mode, where a session closes after about 90 quiet seconds.

The alerts can also be read straight from Kafka:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic abandoned_carts --from-beginning --max-messages 5
```

`docker compose stop` stops everything and keeps the data.

Without the demo file, a session closes about 25 minutes after the last click, which is closer to how a
real store would work. This mode has its own tables:

```bash
docker compose up -d
```

Every batch leaves a few small files behind. Stop the pipeline now and then and merge them (for the demo
tables, add the same two `-f` options as above):

```bash
docker compose run --rm optimize-tables
```

## Monitoring

![Grafana page where the number of waiting events climbs and then drops](docs/images/monitoring.png)

I stopped the Bronze job for about 90 seconds here. The backlog kept growing until the restarted job finished
its first batches. All 107,796 events were in the tables exactly once afterwards.

Prometheus and Grafana are optional and use about 300 MB of memory:

```bash
docker compose --profile monitoring up -d
```

Grafana is on <http://localhost:3000> and needs no login, since it only accepts connections from your own
computer. A plain `docker compose stop` leaves the monitoring running, so use the same option to stop it:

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

## Not Included

There is no Schema Registry or Avro. Validation in the Bronze job and the dead-letter table have been enough
so far. Kafka runs as a single broker, so it isn't a test of what happens when a broker is lost for good.

## License

[MIT](LICENSE)
