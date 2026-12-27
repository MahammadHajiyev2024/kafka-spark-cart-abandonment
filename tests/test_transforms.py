import json

import pytest
from pyspark.sql import functions as F
from transforms import dead_letters, parse_events, valid_events

GOOD = {
    "event_id": "e-1",
    "user_id": "user_001",
    "product_id": "P101",
    "event_type": "add_to_cart",
    "event_time": "2026-12-26T18:00:00.123456+00:00",
}
GOOD_JSON = json.dumps(GOOD)


def kafka_rows(spark, *payloads):
    """Mimic the Kafka source's columns.

    Built from literals rather than createDataFrame(list), which needs a Python worker process
    (unreliable on Windows). The streaming jobs never use Python workers either.
    """
    values = F.array(*[F.lit(p).cast("binary") for p in payloads])
    return spark.range(1).select(
        F.posexplode(values).alias("offset", "value"),
        F.lit("clickstream_events").alias("topic"),
        F.lit(0).alias("partition"),
        F.current_timestamp().alias("timestamp"),
    )


def test_valid_event_is_flattened_and_typed(spark):
    parsed = parse_events(kafka_rows(spark, GOOD_JSON))
    events = valid_events(parsed)

    row = events.withColumn("event_time_text", F.col("event_time").cast("string")).first()
    assert {k: row[k] for k in GOOD if k != "event_time"} == {
        k: v for k, v in GOOD.items() if k != "event_time"
    }
    assert dict(events.dtypes)["event_time"] == "timestamp"
    assert row["event_time_text"] == "2026-12-26 18:00:00.123456"
    assert row["kafka_offset"] == 0
    assert dead_letters(parsed).count() == 0


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        (GOOD_JSON[: len(GOOD_JSON) // 2], "malformed_json"),
        ("not-a-json-payload{{{", "malformed_json"),
        ("", "malformed_json"),
        (None, "malformed_json"),
        (json.dumps(GOOD | {"event_time": "yesterday-ish"}), "malformed_json"),
        (json.dumps({k: v for k, v in GOOD.items() if k != "user_id"}), "missing_field"),
        (json.dumps(GOOD | {"event_type": "refund"}), "invalid_event_type"),
    ],
    ids=["truncated", "garbage", "empty", "null", "bad_time", "no_user", "bad_type"],
)
def test_bad_payload_goes_to_dlq_with_reason_and_original_text(spark, payload, reason):
    parsed = parse_events(kafka_rows(spark, payload))

    assert valid_events(parsed).count() == 0
    row = dead_letters(parsed).first()
    assert row["error_reason"] == reason
    assert row["raw_value"] == payload


def test_every_row_lands_in_exactly_one_output(spark):
    parsed = parse_events(kafka_rows(spark, GOOD_JSON, "junk", GOOD_JSON[:60], None, GOOD_JSON))

    good = {r["kafka_offset"] for r in valid_events(parsed).select("kafka_offset").collect()}
    bad = {r["kafka_offset"] for r in dead_letters(parsed).select("kafka_offset").collect()}
    assert good == {0, 4}
    assert bad == {1, 2, 3}
