"""Synthetic e-commerce clickstream generator.

Shoppers visit the store, browse, and either buy or leave. After a visit they stay away for longer
than the pipeline's session gap; otherwise no session would ever close. Events go to Kafka keyed by
user_id. A small fraction are delivered late or corrupted, so the Bronze job has something real to
route to its dead-letter queue and the Silver job something real to watermark against.
"""

from __future__ import annotations

import argparse
import csv
import heapq
import json
import math
import os
import random
import signal
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from confluent_kafka import Producer

EVENT_TYPES = ("page_view", "add_to_cart", "remove_from_cart", "purchase")
REPO_ROOT = Path(__file__).resolve().parent.parent

BOT_USER = "bot_001"
BOT_SHARE = 0.30
VISIT_EVENTS = (3, 13)  # fewest and most events in one visit


@dataclass
class UserState:
    cart: set[str] = field(default_factory=set)


@dataclass(eq=False)
class Visit:
    user_id: str
    events_left: int
    state: UserState = field(default_factory=UserState)


class ShopperPool:
    """Decides who clicks next. Times are plain seconds, so tests can use a fake clock."""

    def __init__(
        self, size: int, active: int, rest: tuple[float, float], rng: random.Random
    ) -> None:
        self._active_target = active
        self._rest = rest
        self._rng = rng
        self._active: list[Visit] = []
        self._resting = [(0.0, f"user_{i:05d}") for i in range(size)]  # heap of (ready_at, user)

    def next_shopper(self, now: float) -> tuple[str, UserState] | None:
        """Return the next shopper to click, or None if everyone is resting."""
        while (
            len(self._active) < self._active_target
            and self._resting
            and self._resting[0][0] <= now
        ):
            _, user_id = heapq.heappop(self._resting)
            self._active.append(Visit(user_id, self._rng.randint(*VISIT_EVENTS)))
        if not self._active:
            return None

        visit = self._rng.choice(self._active)
        visit.events_left -= 1
        if visit.events_left == 0:
            self._active.remove(visit)
            heapq.heappush(self._resting, (now + self._rng.uniform(*self._rest), visit.user_id))
        return visit.user_id, visit.state


def pool_size(rate: float, active: int, max_rest: float) -> int:
    """Enough shoppers that someone is always rested, with 20% to spare."""
    visits_per_second = rate / (sum(VISIT_EVENTS) / 2)
    return active + math.ceil(visits_per_second * max_rest * 1.2)


def pop_due(held: list[tuple[float, int, str, bytes]], now: float) -> list[tuple[str, bytes]]:
    """Remove and return the held-back (late) events that should be delivered by now."""
    due = []
    while held and held[0][0] <= now:
        _, _, user_id, value = heapq.heappop(held)
        due.append((user_id, value))
    return due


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
    event_time: datetime,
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
    )
    parser.add_argument("--topic", default="clickstream_events")
    parser.add_argument("--rate", type=float, default=5.0, help="events per second")
    parser.add_argument("--active-shoppers", type=int, default=100, help="visits at one time")
    parser.add_argument(
        "--rest-minutes",
        type=float,
        nargs=2,
        default=(20, 30),
        metavar=("MIN", "MAX"),
        help="time between two visits by one shopper; keep MIN above the session gap",
    )
    parser.add_argument(
        "--skew-bot",
        action="store_true",
        help="one bot that never leaves generates 30%% of traffic, for skew/stress testing",
    )
    parser.add_argument("--late-rate", type=float, default=0.08)
    parser.add_argument(
        "--late-minutes", type=float, nargs=2, default=(5, 15), metavar=("MIN", "MAX")
    )
    parser.add_argument("--malformed-rate", type=float, default=0.02)
    parser.add_argument("--seed-path", default=str(REPO_ROOT / "seed" / "products.csv"))
    parser.add_argument(
        "--max-events", type=int, default=None, help="stop after N events (default: run forever)"
    )
    args = parser.parse_args()

    rng = random.Random()
    product_ids = load_product_ids(Path(args.seed_path))
    rest = (args.rest_minutes[0] * 60, args.rest_minutes[1] * 60)
    size = pool_size(args.rate, args.active_shoppers, rest[1])
    pool = ShopperPool(size, args.active_shoppers, rest, rng)
    bot_state = UserState()

    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
            # After a short broker outage the client can keep believing there is no partition
            # leader. Refreshing often lets it notice that the broker is back.
            "topic.metadata.refresh.interval.ms": 10_000,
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
        f"shoppers={size} active={args.active_shoppers} skew_bot={args.skew_bot} "
        f"late_rate={args.late_rate} malformed_rate={args.malformed_rate}",
        flush=True,
    )

    failures: list[str] = []

    def delivery_report(err, msg) -> None:
        if err is not None:
            failures.append(str(err))

    def send(user_id: str, value: bytes) -> None:
        producer.produce(
            args.topic,
            key=user_id.encode("utf-8"),
            value=value,
            callback=delivery_report,
        )
        producer.poll(0)

    interval = 1.0 / args.rate
    created = 0
    held: list[tuple[float, int, str, bytes]] = []  # late events, waiting to be delivered
    while running and not failures and (args.max_events is None or created < args.max_events):
        now = time.time()
        for late_user, late_value in pop_due(held, now):
            send(late_user, late_value)

        if args.skew_bot and rng.random() < BOT_SHARE:
            shopper = (BOT_USER, bot_state)
        else:
            shopper = pool.next_shopper(now)

        if shopper is not None:
            user_id, state = shopper
            event_time = datetime.fromtimestamp(now, UTC)
            valid_json = json.dumps(build_event(user_id, product_ids, state, rng, event_time))
            if rng.random() < args.malformed_rate:
                value = corrupt_payload(valid_json, rng)
            else:
                value = valid_json.encode("utf-8")

            created += 1
            if rng.random() < args.late_rate:
                delay = rng.uniform(*args.late_minutes) * 60
                heapq.heappush(held, (now + delay, created, user_id, value))
            else:
                send(user_id, value)

            if created % 500 == 0:
                print(f"[producer] {created} events, {len(held)} held back as late", flush=True)

        time.sleep(max(0.0, interval + rng.uniform(-interval * 0.3, interval * 0.3)))

    print(
        f"[producer] shutting down after {created} events, sending {len(held)} held back...",
        flush=True,
    )
    for late_user, late_value in pop_due(held, math.inf):
        send(late_user, late_value)
    unsent = producer.flush(30)
    if failures or unsent:
        reason = failures[0] if failures else "timed out while flushing"
        sys.exit(f"[producer] {len(failures) + unsent} events were not delivered: {reason}")


if __name__ == "__main__":
    main()
