# Design Decisions

Why the pipeline is built this way, and what each choice costs. Newest decisions go at the bottom.

## 1. One Docker Image for Every Python and Spark Service

**Status:** in use

**Problem:** PySpark needs the same Python version on the driver and every worker. The Spark base image
ships Python 3.10, while this project uses 3.12.

**Decision:** build one image with its own Python 3.12, and give each service a different start command.

**Trade-off:** the producer's image is larger than it needs to be, because it also contains Spark.

## 2. Spark 4.1.1 Instead of 4.1.2

**Status:** in use

**Problem:** `delta-spark` 4.2.0 only accepts PySpark up to 4.1.1.

**Decision:** pin Spark, PySpark and the Kafka connector to 4.1.1.

**Trade-off:** Spark can only be upgraded once a compatible Delta release is available.

## 3. Detect Broken JSON With the Corrupt-Record Column

**Status:** in use

**Problem:** the first design treated a null parse result as broken JSON. In testing, Spark's `from_json`
returned a row with empty fields instead of null, so broken events would have passed that check.

**Decision:** ask Spark to report unparseable input in a corrupt-record column. Then check for missing
fields and unknown event types. Each rejected event gets one reason: `malformed_json`, `missing_field`
or `invalid_event_type`.

**Trade-off:** an unreadable timestamp is also reported as `malformed_json`, even if the rest of the JSON
is fine. The original text is kept, so the real cause can still be found.

## 4. Separate Streaming Queries for Valid and Rejected Events

**Status:** written, not yet tested against a live cluster

**Problem:** one stream has to fill two tables without duplicates after a restart.

**Decision:** run one streaming query per table, each with its own checkpoint. Delta remembers which
batches it has already written, so a repeated batch is skipped.

**Trade-off:** Kafka is read twice, and one table can briefly be ahead of the other. This only prevents
duplicates between Kafka and Delta: if the producer creates the same event twice, both are stored.

## 5. Keep Kafka Data and Checkpoints Together

**Status:** written, not yet tested against a live cluster

**Problem:** Spark's checkpoints store positions in Kafka. If Kafka's data is deleted but the checkpoints
survive, they point to events that no longer exist.

**Decision:** store both in named Docker volumes, so `docker compose down` keeps both and
`docker compose down -v` removes both.

**Trade-off:** starting clean needs the explicit `-v` flag.

## 6. Abandoned-Cart Alerts May Be Sent Twice

**Status:** planned

**Problem:** publishing to Kafka from Spark is not exactly-once. A retry can send the same alert again.

**Decision:** give each alert a stable key, so consumers can recognise and drop repeats.

**Trade-off:** every consumer has to remove duplicates itself.
