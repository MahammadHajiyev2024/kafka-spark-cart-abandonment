import json
import random
import sys
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "producer"))

from clickstream_sim import (  # noqa: E402
    ShopperPool,
    UserState,
    build_event,
    corrupt_payload,
    main,
    pick_event_type,
    pool_size,
    pop_due,
)

NOW = datetime(2026, 12, 27, 14, 0, tzinfo=UTC)
MINUTE = 60


def test_pick_event_type_empty_cart_never_removes_or_purchases():
    rng = random.Random(42)
    state = UserState()
    seen = {pick_event_type(state, rng) for _ in range(200)}
    assert seen <= {"page_view", "add_to_cart"}


def test_build_event_add_to_cart_mutates_state():
    rng = random.Random(1)
    state = UserState()
    for _ in range(20):
        event = build_event("user_001", ["P101", "P102"], state, rng, NOW)
        if event["event_type"] == "add_to_cart":
            assert event["product_id"] in state.cart
            break
    else:
        raise AssertionError("expected at least one add_to_cart in 20 tries")


def test_build_event_purchase_clears_cart():
    rng = random.Random(7)
    state = UserState()
    state.cart = {"P101", "P102"}
    event = None
    for _ in range(50):
        event = build_event("user_002", ["P101", "P102"], state, rng, NOW)
        if event["event_type"] == "purchase":
            break
    assert event is not None
    if event["event_type"] == "purchase":
        assert state.cart == set()


def test_corrupt_payload_truncate_is_not_valid_json():
    rng = random.Random(0)
    valid = json.dumps({"event_id": "x", "event_type": "page_view"})
    for _ in range(20):
        corrupted = corrupt_payload(valid, rng)
        try:
            parsed = json.loads(corrupted)
        except json.JSONDecodeError:
            continue
        # the "wrong_type" branch stays valid JSON but with a disallowed event_type
        allowed = {"page_view", "add_to_cart", "remove_from_cart", "purchase"}
        assert parsed["event_type"] not in allowed


def test_build_event_uses_the_given_time():
    event = build_event("user_003", ["P101"], UserState(), random.Random(3), NOW)
    assert event["event_time"] == "2026-12-27T14:00:00+00:00"


def test_pop_due_returns_only_events_whose_delay_has_passed():
    held = [(10.0, 1, "u1", b"a"), (20.0, 2, "u2", b"b"), (30.0, 3, "u3", b"c")]
    assert pop_due(held, 20.0) == [("u1", b"a"), ("u2", b"b")]
    assert held == [(30.0, 3, "u3", b"c")]


def test_shoppers_rest_longer_than_the_session_gap_between_visits():
    """Three simulated hours at 10 events/s: visits must be separable by a 15-minute gap."""
    rng = random.Random(5)
    size = pool_size(rate=10, active=100, max_rest=30 * MINUTE)
    pool = ShopperPool(size, active=100, rest=(20 * MINUTE, 30 * MINUTE), rng=rng)

    clicks = defaultdict(list)
    bought = defaultdict(bool)
    added = defaultdict(bool)
    idle_ticks = 0
    visit_ids = {}
    for tick in range(3 * 60 * MINUTE * 10):
        now = tick / 10
        shopper = pool.next_shopper(now)
        if shopper is None:
            idle_ticks += 1
            continue
        user_id, state = shopper
        visit = visit_ids.setdefault(id(state), (user_id, state))
        event = build_event(user_id, ["P101", "P102"], state, rng, NOW)
        clicks[user_id].append((now, id(visit[1])))
        added[id(state)] |= event["event_type"] == "add_to_cart"
        bought[id(state)] |= event["event_type"] == "purchase"

    assert idle_ticks == 0
    returning = 0
    for history in clicks.values():
        for (t1, v1), (t2, v2) in zip(history, history[1:], strict=False):
            if v1 == v2:
                assert t2 - t1 < 15 * MINUTE
            else:
                assert t2 - t1 >= 20 * MINUTE
                returning += 1
    assert returning > 1000

    with_cart = [v for v in added if added[v]]
    abandoned = sum(not bought[v] for v in with_cart) / len(with_cart)
    assert 0.2 < abandoned < 0.8


def test_main_sends_every_event_once_and_flushes_late_ones(monkeypatch):
    sent = []

    class FakeProducer:
        def __init__(self, config): ...
        def produce(self, topic, key, value, callback):
            sent.append((key, value))

        def poll(self, timeout): ...
        def flush(self, timeout):
            return 0

    monkeypatch.setattr("clickstream_sim.Producer", FakeProducer)
    monkeypatch.setattr(
        sys,
        "argv",
        "sim --rate 5000 --max-events 300 --late-rate 0.5 --malformed-rate 0 --skew-bot".split(),
    )
    main()

    events = [json.loads(value) for _, value in sent]
    assert len(events) == 300
    assert len({e["event_id"] for e in events}) == 300
    times = [e["event_time"] for e in events]
    assert times != sorted(times)
    bot_share = sum(key == b"bot_001" for key, _ in sent) / 300
    assert 0.2 < bot_share < 0.4


def test_main_stops_with_an_error_when_an_event_cannot_be_delivered(monkeypatch):
    produced = []

    class BrokenProducer:
        def __init__(self, config): ...
        def produce(self, topic, key, value, callback):
            produced.append(value)
            callback("Local: Message timed out", None)

        def poll(self, timeout): ...
        def flush(self, timeout):
            return 0

    monkeypatch.setattr("clickstream_sim.Producer", BrokenProducer)
    monkeypatch.setattr(sys, "argv", "sim --rate 5000 --max-events 300 --late-rate 0".split())
    with pytest.raises(SystemExit, match="not delivered"):
        main()
    assert len(produced) == 1
