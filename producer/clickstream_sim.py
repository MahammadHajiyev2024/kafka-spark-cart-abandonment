"""Synthetic e-commerce clickstream generator.

Emits a continuous stream of per-user funnel events (page_view -> add_to_cart ->
remove_from_cart -> purchase) to Kafka, keyed by user_id. A small fraction of events are
deliberately backdated (late arrivals) or corrupted (malformed JSON) so the downstream Bronze
job has something real to route to its dead-letter queue and something real to watermark against.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import random
import signal
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

from confluent_kafka import Producer

EVENT_TYPES = ("page_view", "add_to_cart", "remove_from_cart", "purchase")
REPO_ROOT = Path(__file__).resolve().parent.parent


@dataclass
class UserState:
    cart: set[str] = field(default_factory=set)


def load_product_ids(seed_path: Path) -> list[str]:
    with seed_path.open(newline="", encoding="utf-8") as f:
        return [row["product_id"] for row in csv.DictReader(f)]


def pick_event_type(state: UserState, rng: random.Random) -> str:
    if not state.cart:
        return rng.choices(["page_view", "add_to_cart"], weights=[0.85, 0.15])[0]
    return rng.choices(
        ["page_view", "add_to_cart", "remove_from_cart", "purchase"],
        weights=[0.45, 0.20, 0.15, 0.20],
    )[0]


def build_event(
    user_id: str,
    product_ids: list[str],
    state: UserState,
    rng: random.Random,
    late_rate: float,
) -> dict:
    event_type = pick_event_type(state, rng)

    if event_type == "add_to_cart":
        product_id = rng.choice(product_ids)
        state.cart.add(product_id)
    elif event_type == "remove_from_cart" and state.cart:
        product_id = rng.choice(sorted(state.cart))
        state.cart.discard(product_id)
    elif event_type == "purchase":
        product_id = rng.choice(sorted(state.cart)) if state.cart else rng.choice(product_ids)
        state.cart.clear()
    else:
        product_id = rng.choice(product_ids)

    event_time = datetime.now(UTC)
    if rng.random() < late_rate:
        event_time -= timedelta(minutes=rng.uniform(5, 15))

    return {
        "event_id": str(uuid.uuid4()),
        "user_id": user_id,
        "product_id": product_id,
        "event_type": event_type,
        "event_time": event_time.isoformat(),
    }


def corrupt_payload(valid_json: str, rng: random.Random) -> bytes:
    """Return a deliberately broken payload to exercise the Bronze DLQ path."""
    choice = rng.choice(["truncate", "not_json", "wrong_type"])
    if choice == "truncate":
        cut = max(1, len(valid_json) // 2)
        return valid_json[:cut].encode("utf-8")
    if choice == "not_json":
        return b"not-a-json-payload{{{"
    # wrong_type: event_type outside the allowed enum, still valid JSON
    payload = json.loads(valid_json)
    payload["event_type"] = "checkout_abandoned_unexpectedly"
    return json.dumps(payload).encode("utf-8")


def build_weighted_users(num_users: int, skew_bot: bool) -> tuple[list[str], list[float]]:
    users = [f"user_{i:03d}" for i in range(num_users)]
    if not skew_bot:
        return users, [1.0] * num_users
    weights = [0.70 / (num_users - 1)] * num_users
    weights[0] = 0.30
    return users, weights


def delivery_report(err, msg) -> None:
    if err is not None:
        print(f"[producer] delivery failed: {err}", file=sys.stderr)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
    )
    parser.add_argument("--topic", default="clickstream_events")
    parser.add_argument("--rate", type=float, default=5.0, help="events per second")
    parser.add_argument("--num-users", type=int, default=60)
    parser.add_argument(
        "--skew-bot",
        action="store_true",
        help="one bot user_id generates 30%% of traffic, for skew/stress testing",
    )
    parser.add_argument("--late-rate", type=float, default=0.08)
    parser.add_argument("--malformed-rate", type=float, default=0.02)
    parser.add_argument("--seed-path", default=str(REPO_ROOT / "seed" / "products.csv"))
    parser.add_argument(
        "--max-events", type=int, default=None, help="stop after N events (default: run forever)"
    )
    args = parser.parse_args()

    rng = random.Random()
    product_ids = load_product_ids(Path(args.seed_path))
    users, weights = build_weighted_users(args.num_users, args.skew_bot)
    user_states = {u: UserState() for u in users}

    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
        }
    )

    running = True

    def handle_shutdown(signum, frame) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    print(
        f"[producer] starting: topic={args.topic} rate={args.rate}/s "
        f"users={args.num_users} skew_bot={args.skew_bot} "
        f"late_rate={args.late_rate} malformed_rate={args.malformed_rate}",
        flush=True,
    )

    interval = 1.0 / args.rate
    sent = 0
    while running and (args.max_events is None or sent < args.max_events):
        user_id = rng.choices(users, weights=weights)[0]
        event = build_event(user_id, product_ids, user_states[user_id], rng, args.late_rate)
        valid_json = json.dumps(event)

        if rng.random() < args.malformed_rate:
            value = corrupt_payload(valid_json, rng)
        else:
            value = valid_json.encode("utf-8")

        producer.produce(
            args.topic,
            key=user_id.encode("utf-8"),
            value=value,
            callback=delivery_report,
        )
        producer.poll(0)
        sent += 1

        if sent % 500 == 0:
            print(f"[producer] sent {sent} events", flush=True)

        time.sleep(max(0.0, interval + rng.uniform(-interval * 0.3, interval * 0.3)))

    print(f"[producer] shutting down after {sent} events, flushing...", flush=True)
    producer.flush(30)


if __name__ == "__main__":
    main()
