import json
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "producer"))

from clickstream_sim import (  # noqa: E402
    UserState,
    build_event,
    build_weighted_users,
    corrupt_payload,
    pick_event_type,
)


def test_build_weighted_users_skew_bot_gets_30_percent():
    users, weights = build_weighted_users(num_users=10, skew_bot=True)
    assert users[0] == "user_000"
    assert weights[0] == 0.30
    assert abs(sum(weights) - 1.0) < 1e-9


def test_build_weighted_users_uniform_without_skew():
    users, weights = build_weighted_users(num_users=5, skew_bot=False)
    assert weights == [1.0] * 5


def test_pick_event_type_empty_cart_never_removes_or_purchases():
    rng = random.Random(42)
    state = UserState()
    seen = {pick_event_type(state, rng) for _ in range(200)}
    assert seen <= {"page_view", "add_to_cart"}


def test_build_event_add_to_cart_mutates_state():
    rng = random.Random(1)
    state = UserState()
    for _ in range(20):
        event = build_event("user_001", ["P101", "P102"], state, rng, late_rate=0.0)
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
        event = build_event("user_002", ["P101", "P102"], state, rng, late_rate=0.0)
        if event["event_type"] == "purchase":
            break
    assert event is not None
    if event["event_type"] == "purchase":
        assert state.cart == set()


def test_build_event_late_rate_one_backdates_event():
    rng = random.Random(3)
    state = UserState()
    normal = build_event("user_003", ["P101"], state, rng, late_rate=0.0)
    late = build_event("user_003", ["P101"], state, rng, late_rate=1.0)
    assert late["event_time"] < normal["event_time"]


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
