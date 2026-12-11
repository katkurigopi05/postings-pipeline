"""CLI producer that publishes synthetic job postings to Kafka topic postings.raw.

Each message is keyed by event_id so replays for the same event always land on
the same Kafka partition, and delivery callbacks verify broker acknowledgement.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from pathlib import Path

# Support both `python producer/produce.py` and `python -m producer.produce`.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from producer.events import DEFAULT_SPREAD_DAYS, generate_events

LOGGER = logging.getLogger("postings.producer")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Publish synthetic job-posting events to Kafka."
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        help="Kafka bootstrap servers (default: $KAFKA_BOOTSTRAP_SERVERS or 127.0.0.1:9092).",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "postings.raw"),
        help="Target Kafka topic (default: $KAFKA_TOPIC or postings.raw).",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=100,
        help="Number of synthetic events to produce (default: 100).",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=float(os.getenv("PRODUCER_RATE", "5")),
        help="Target events per second; 0 disables throttling (default: $PRODUCER_RATE or 5).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=int(os.getenv("PRODUCER_SEED", "42")),
        help="PRNG seed for deterministic event generation (default: $PRODUCER_SEED or 42).",
    )
    parser.add_argument(
        "--spread-days",
        type=int,
        default=DEFAULT_SPREAD_DAYS,
        help="Number of calendar days to spread posted_at timestamps across (default: 14).",
    )
    return parser.parse_args(argv)


def produce_events(
    *,
    bootstrap_servers: str,
    topic: str,
    count: int,
    rate: float,
    seed: int,
    spread_days: int = DEFAULT_SPREAD_DAYS,
) -> tuple[int, int]:
    """Generate and publish `count` events; return (delivered_count, failed_count)."""
    from confluent_kafka import Producer

    events = generate_events(count, seed=seed, spread_days=spread_days)
    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            # Idempotent producer prevents duplicate broker writes on transient retries.
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
        }
    )

    stats = {"delivered": 0, "failed": 0}

    def on_delivery(err, msg) -> None:
        if err is not None:
            stats["failed"] += 1
            LOGGER.error("Delivery failed for key=%s: %s", msg.key(), err)
            return
        stats["delivered"] += 1
        if stats["delivered"] % 25 == 0 or stats["delivered"] == len(events):
            LOGGER.info(
                "Delivered %d/%d (topic=%s partition=%d offset=%d)",
                stats["delivered"],
                len(events),
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )

    interval = (1.0 / rate) if rate > 0 else 0.0

    for event in events:
        key = event.event_id.encode("utf-8")
        value = event.to_json().encode("utf-8")

        while True:
            try:
                producer.produce(
                    topic=topic,
                    key=key,
                    value=value,
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                # Local librdkafka queue is full; drain delivery callbacks and retry.
                producer.poll(0.1)

        # Serve completed delivery callbacks without blocking.
        producer.poll(0)
        if interval > 0:
            time.sleep(interval)

    remaining = producer.flush(timeout=15.0)
    if remaining > 0:
        LOGGER.error("Timed out with %d undelivered messages still in queue.", remaining)
        stats["failed"] += remaining

    return stats["delivered"], stats["failed"]


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    args = parse_args(argv)
    LOGGER.info(
        "Producing %d events to %s on %s (rate=%.2f/s, seed=%d)",
        args.count,
        args.topic,
        args.bootstrap_servers,
        args.rate,
        args.seed,
    )
    delivered, failed = produce_events(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        count=args.count,
        rate=args.rate,
        seed=args.seed,
        spread_days=args.spread_days,
    )
    LOGGER.info("Finished producing: delivered=%d failed=%d", delivered, failed)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
