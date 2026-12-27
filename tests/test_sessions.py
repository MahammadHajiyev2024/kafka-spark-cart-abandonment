import json
import os
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from pyspark.sql import functions as F
from schemas import EVENT_SCHEMA
from transforms import (
    build_alerts,
    build_funnel_metrics,
    enrich_events,
    read_products,
    sessionize,
)

START = datetime(2026, 12, 27, 14, 0, tzinfo=UTC)
GAP = "15 minutes"
WATERMARK = "10 minutes"


def event(user, minute, event_type, product="P101"):
    at = START + timedelta(minutes=minute)
    return {
        "event_id": f"{user}-{minute}-{event_type}-{product}",
        "user_id": user,
        "product_id": product,
        "event_type": event_type,
        "event_time": at.isoformat(),
    }


@pytest.fixture(scope="module")
def products(spark):
    return read_products(spark, "seed/products.csv")


def as_frame(spark, events):
    # Literals plus from_json avoid Spark's Python workers, as in test_transforms.py.
    payloads = F.array(*[F.lit(json.dumps(e)) for e in events])
    rows = spark.range(1).select(F.explode(payloads).alias("value"))
    return rows.select(F.from_json("value", EVENT_SCHEMA).alias("e")).select("e.*")


def sessions(spark, products, *events):
    enriched = enrich_events(as_frame(spark, events), products)
    result = sessionize(enriched, GAP).withColumn("start", F.date_format("session_start", "HH:mm"))
    return (
        result.withColumn("end", F.date_format("session_end", "HH:mm"))
        .orderBy("user_id", "session_start")
        .collect()
    )


def test_enrich_adds_price_and_keeps_unknown_products(spark, products):
    frame = as_frame(spark, [event("ana", 0, "page_view"), event("ana", 1, "page_view", "P999")])
    rows = {r["product_id"]: r for r in enrich_events(frame, products).collect()}
    assert rows["P101"]["category"] == "Electronics"
    assert rows["P101"]["unit_price"] == Decimal("24.99")
    assert rows["P999"]["category"] is None


def test_enrich_uses_a_broadcast_join(spark, products):
    joined = enrich_events(as_frame(spark, [event("ana", 0, "page_view")]), products)
    joined.createOrReplaceTempView("joined")
    plan = spark.sql("EXPLAIN FORMATTED SELECT * FROM joined").first()[0]
    assert "BroadcastHashJoin" in plan
    assert "SortMergeJoin" not in plan


def test_quiet_gap_splits_sessions_and_users_stay_apart(spark, products):
    rows = sessions(
        spark,
        products,
        event("ana", 0, "page_view"),
        event("ana", 14, "page_view"),
        event("ana", 30, "page_view"),
        event("bob", 5, "page_view"),
    )
    assert [(r["user_id"], r["start"], r["end"], r["page_views"]) for r in rows] == [
        ("ana", "14:00", "14:14", 2),
        ("ana", "14:30", "14:30", 1),
        ("bob", "14:05", "14:05", 1),
    ]


@pytest.mark.parametrize(
    ("steps", "abandoned", "items_left", "value"),
    [
        ([("page_view", "P101")], False, 0, "0.00"),
        ([("add_to_cart", "P101"), ("add_to_cart", "P102")], True, 2, "114.98"),
        ([("add_to_cart", "P101"), ("remove_from_cart", "P101")], False, 0, "0.00"),
        (
            [("add_to_cart", "P101"), ("add_to_cart", "P102"), ("remove_from_cart", "P101")],
            True,
            1,
            "89.99",
        ),
        (
            [("add_to_cart", "P101"), ("remove_from_cart", "P101"), ("add_to_cart", "P101")],
            True,
            1,
            "24.99",
        ),
        ([("add_to_cart", "P101"), ("add_to_cart", "P101")], True, 1, "24.99"),
        ([("add_to_cart", "P101"), ("purchase", "P101")], False, 0, "0.00"),
        (
            [("add_to_cart", "P101"), ("purchase", "P101"), ("add_to_cart", "P102")],
            False,
            1,
            "89.99",
        ),
        ([("add_to_cart", "P999")], True, 1, "0.00"),
    ],
    ids=[
        "only_browsed",
        "left_two_items",
        "emptied_cart",
        "removed_one_of_two",
        "removed_then_added_again",
        "same_item_twice",
        "bought",
        "bought_then_added_more",
        "unknown_price",
    ],
)
def test_abandoned_means_items_left_and_nothing_bought(
    spark, products, steps, abandoned, items_left, value
):
    # Reversed on purpose: the result must follow event time, not arrival order.
    events = [event("ana", i, kind, product) for i, (kind, product) in enumerate(steps)][::-1]
    (row,) = sessions(spark, products, *events)
    assert row["is_abandoned"] is abandoned
    assert row["cart_items_left"] == items_left
    assert row["estimated_cart_value"] == Decimal(value)


def test_counts_and_categories(spark, products):
    (row,) = sessions(
        spark,
        products,
        event("ana", 0, "page_view"),
        event("ana", 1, "add_to_cart"),
        event("ana", 2, "remove_from_cart"),
        event("ana", 3, "add_to_cart", "P102"),
        event("ana", 4, "purchase", "P102"),
    )
    counts = ("page_views", "add_to_cart_count", "remove_from_cart_count", "purchase_count")
    assert [row[c] for c in counts] == [1, 2, 1, 1]
    assert row["categories_viewed"] == ["Electronics"]


@pytest.mark.skipif(sys.platform == "win32", reason="Spark state store needs winutils on Windows")
def test_stream_waits_for_late_events_before_closing_a_session(spark, products, tmp_path):
    source = tmp_path / "in"
    source.mkdir()
    batches = [
        [event("ana", 0, "add_to_cart")],
        [event("bob", 14, "page_view")],
        [event("ana", 1, "purchase")],  # 13 minutes late, but Ana's session is still open
        [event("bob", 27, "page_view")],  # the watermark passes Ana's session end
        [event("bob", 28, "page_view")],
    ]
    for i, batch in enumerate(batches):
        path = source / f"{i}.json"
        path.write_text("\n".join(json.dumps(e) for e in batch), encoding="utf-8")
        os.utime(path, (1_700_000_000 + i, 1_700_000_000 + i))

    events = spark.readStream.schema(EVENT_SCHEMA).option("maxFilesPerTrigger", 1).json(str(source))
    query = (
        sessionize(enrich_events(events.withWatermark("event_time", WATERMARK), products), GAP)
        .writeStream.format("memory")
        .queryName("closed_sessions")
        .outputMode("append")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .trigger(availableNow=True)
        .start()
    )
    assert query.awaitTermination(90)

    rows = spark.table("closed_sessions").collect()
    assert [(r["user_id"], r["purchase_count"], r["is_abandoned"]) for r in rows] == [
        ("ana", 1, False)
    ]


def test_alerts_are_sent_only_for_abandoned_carts_with_a_stable_id(spark, products):
    visits = as_frame(
        spark,
        [
            event("ana", 0, "add_to_cart"),
            event("ana", 40, "add_to_cart", "P102"),
            event("bob", 0, "page_view"),
            event("cat", 0, "add_to_cart"),
            event("cat", 1, "purchase"),
        ],
    )
    alerts = build_alerts(sessionize(enrich_events(visits, products), GAP))
    first = [(r["key"], json.loads(r["value"])) for r in alerts.collect()]
    second = [(r["key"], json.loads(r["value"])) for r in alerts.collect()]

    assert {key for key, _ in first} == {"ana"}
    by_start = {a["session_start"]: a for _, a in first}
    assert by_start["2026-12-27T14:00:00.000Z"] == {
        "alert_id": by_start["2026-12-27T14:00:00.000Z"]["alert_id"],
        "user_id": "ana",
        "session_start": "2026-12-27T14:00:00.000Z",
        "session_end": "2026-12-27T14:00:00.000Z",
        "cart_items_left": 1,
        "estimated_cart_value": 24.99,
    }
    assert len({a["alert_id"] for _, a in first}) == 2
    assert sorted(a["alert_id"] for _, a in first) == sorted(a["alert_id"] for _, a in second)


@pytest.mark.parametrize(
    ("steps", "bought", "left"),
    [
        ([("add_to_cart", "P101"), ("purchase", "P101")], {"P101"}, set()),
        (
            [("add_to_cart", "P101"), ("add_to_cart", "P102"), ("purchase", "P101")],
            {"P101", "P102"},
            set(),
        ),
        (
            [("add_to_cart", "P101"), ("remove_from_cart", "P101"), ("purchase", "P102")],
            {"P102"},
            set(),
        ),
        (
            [("add_to_cart", "P101"), ("purchase", "P101"), ("add_to_cart", "P101")],
            {"P101"},
            {"P101"},
        ),
    ],
    ids=["one", "whole_cart", "removed_item_not_bought", "bought_then_added_again"],
)
def test_purchase_buys_everything_in_the_cart(spark, products, steps, bought, left):
    events = [event("ana", i, kind, product) for i, (kind, product) in enumerate(steps)][::-1]
    (row,) = sessions(spark, products, *events)
    assert {i["product_id"] for i in row["items_bought"]} == bought
    assert {i["product_id"] for i in row["items_left"]} == left


def test_funnel_counts_a_purchase_only_for_the_category_bought(spark, products):
    catalog = {r["product_id"]: r["category"] for r in products.collect()}
    toy = next(p for p, c in sorted(catalog.items()) if c == "Toys")
    visits = as_frame(
        spark,
        [
            event("ana", 0, "page_view"),
            event("ana", 1, "add_to_cart", toy),
            event("ana", 2, "purchase", toy),
            event("bob", 0, "add_to_cart"),
            event("bob", 1, "page_view", toy),
            event("cat", 70, "page_view"),
        ],
    )
    metrics = build_funnel_metrics(sessionize(enrich_events(visits, products), GAP), "1 hour")
    rows = {
        (r["hour"], r["category"]): (
            r["total_sessions"],
            r["converted_sessions"],
            r["abandoned_sessions"],
            r["conversion_rate"],
            r["abandoned_cart_value"],
        )
        for r in metrics.withColumn("hour", F.date_format("window_start", "HH:mm")).collect()
    }
    assert rows == {
        ("14:00", "Electronics"): (2, 0, 1, 0.0, Decimal("24.99")),
        ("14:00", "Toys"): (2, 1, 0, 0.5, Decimal("0.00")),
        ("15:00", "Electronics"): (1, 0, 0, 0.0, Decimal("0.00")),
    }
