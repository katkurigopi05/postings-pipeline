"""Bounded Kafka batch consumer with idempotent PostgreSQL upsert.

Delivery guarantee:
1. Kafka auto-commit is disabled (enable.auto.commit=False).
2. The batch is upserted into raw.postings with ON CONFLICT (event_id) DO NOTHING
   and committed in a single PostgreSQL transaction.
3. Kafka consumer offsets are committed synchronously ONLY AFTER the database
   transaction succeeds. If the process crashes between DB commit and Kafka
   offset commit, the next run re-reads the batch and Postgres deduplicates it.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from typing import Any, Iterable, Mapping

LOGGER = logging.getLogger("postings.consumer")

CREATE_RAW_SCHEMA_SQL = "CREATE SCHEMA IF NOT EXISTS raw;"

CREATE_RAW_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS raw.postings (
    event_id        TEXT PRIMARY KEY,
    role            TEXT NOT NULL,
    title           TEXT NOT NULL,
    company         TEXT NOT NULL,
    city            TEXT NOT NULL,
    work_mode       TEXT NOT NULL,
    skills          JSONB NOT NULL,
    salary_min_usd  INTEGER NOT NULL,
    salary_max_usd  INTEGER NOT NULL,
    posted_at       TIMESTAMPTZ NOT NULL,
    ingested_source TEXT NOT NULL,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""

# Idempotent upsert: each event_id is stored at most once even if Airflow
# retries this task or Kafka replays an already-loaded batch.
UPSERT_POSTING_SQL = """
INSERT INTO raw.postings (
    event_id,
    role,
    title,
    company,
    city,
    work_mode,
    skills,
    salary_min_usd,
    salary_max_usd,
    posted_at,
    ingested_source
) VALUES (
    %(event_id)s,
    %(role)s,
    %(title)s,
    %(company)s,
    %(city)s,
    %(work_mode)s,
    %(skills)s::jsonb,
    %(salary_min_usd)s,
    %(salary_max_usd)s,
    %(posted_at)s,
    %(ingested_source)s
)
ON CONFLICT (event_id) DO NOTHING;
"""

REQUIRED_FIELDS: tuple[str, ...] = (
    "event_id",
    "role",
    "title",
    "company",
    "city",
    "work_mode",
    "skills",
    "salary_min_usd",
    "salary_max_usd",
    "posted_at",
    "ingested_source",
)


def parse_posting_payload(raw_value: bytes | str) -> dict[str, Any]:
    """Decode and validate a Kafka message payload into a DB parameter dict."""
    text = raw_value.decode("utf-8") if isinstance(raw_value, bytes) else raw_value
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("Posting payload must be a JSON object")

    missing = [field for field in REQUIRED_FIELDS if field not in data]
    if missing:
        raise ValueError(f"Posting payload missing required fields: {missing}")

    if not isinstance(data["skills"], list):
        raise ValueError("Posting payload field 'skills' must be a list")

    return {
        "event_id": str(data["event_id"]),
        "role": str(data["role"]),
        "title": str(data["title"]),
        "company": str(data["company"]),
        "city": str(data["city"]),
        "work_mode": str(data["work_mode"]),
        # Serialize list to JSON string so Postgres casts %(skills)s::jsonb cleanly.
        "skills": json.dumps(data["skills"]),
        "salary_min_usd": int(data["salary_min_usd"]),
        "salary_max_usd": int(data["salary_max_usd"]),
        "posted_at": str(data["posted_at"]),
        "ingested_source": str(data["ingested_source"]),
    }


def ensure_raw_table(cursor: Any) -> None:
    """Create raw schema and raw.postings table if they do not already exist."""
    cursor.execute(CREATE_RAW_SCHEMA_SQL)
    cursor.execute(CREATE_RAW_TABLE_SQL)


def upsert_postings(cursor: Any, rows: Iterable[Mapping[str, Any]]) -> int:
    """Execute idempotent upsert for a batch of parsed posting records.

    Returns the number of records submitted to the database cursor.
    """
    batch = list(rows)
    if not batch:
        return 0
    cursor.executemany(UPSERT_POSTING_SQL, batch)
    return len(batch)


def get_warehouse_conninfo() -> dict[str, Any]:
    """Read PostgreSQL connection parameters from environment variables."""
    password = os.getenv("WAREHOUSE_DB_PASSWORD", "")
    if not password:
        raise RuntimeError(
            "WAREHOUSE_DB_PASSWORD is not set. Copy .env.example to .env and export it."
        )
    return {
        "host": os.getenv("WAREHOUSE_DB_HOST", "127.0.0.1"),
        "port": int(os.getenv("WAREHOUSE_DB_PORT", "5434")),
        "dbname": os.getenv("WAREHOUSE_DB_NAME", "warehouse"),
        "user": os.getenv("WAREHOUSE_DB_USER", "warehouse"),
        "password": password,
    }


def consume_batch(
    *,
    bootstrap_servers: str,
    topic: str,
    group_id: str,
    batch_size: int,
    idle_timeout_sec: float,
) -> int:
    """Consume up to `batch_size` messages from Kafka and upsert into Postgres."""
    import psycopg
    from confluent_kafka import Consumer, KafkaError

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            # Manual commit lets us commit offsets strictly after Postgres commits.
            "enable.auto.commit": False,
        }
    )

    records: list[dict[str, Any]] = []
    consumed_count = 0

    try:
        consumer.subscribe([topic])
        idle_started: float | None = None

        while len(records) < batch_size:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                if idle_started is None:
                    idle_started = time.monotonic()
                if time.monotonic() - idle_started >= idle_timeout_sec:
                    break
                continue

            if msg.error():
                code = msg.error().code()
                if code in (
                    KafkaError._PARTITION_EOF,
                    KafkaError.UNKNOWN_TOPIC_OR_PART,
                ):
                    if idle_started is None:
                        idle_started = time.monotonic()
                    if time.monotonic() - idle_started >= idle_timeout_sec:
                        break
                    continue
                raise RuntimeError(f"Kafka consumer error: {msg.error()}")

            idle_started = None
            records.append(parse_posting_payload(msg.value()))
            consumed_count += 1

        # Always ensure raw.postings exists so downstream dbt build succeeds even on
        # an empty batch (e.g., an Airflow tick before new postings arrive).
        with psycopg.connect(**get_warehouse_conninfo()) as conn:
            with conn.cursor() as cur:
                ensure_raw_table(cur)
                if records:
                    upsert_postings(cur, records)
            conn.commit()

        if consumed_count > 0:
            # Synchronous commit guarantees offsets are persisted before exiting.
            consumer.commit(asynchronous=False)

        LOGGER.info(
            "Batch complete: consumed=%d topic=%s group=%s",
            consumed_count,
            topic,
            group_id,
        )
        return consumed_count
    finally:
        consumer.close()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Consume a bounded Kafka batch and upsert into raw.postings."
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        help="Kafka bootstrap servers (default: $KAFKA_BOOTSTRAP_SERVERS or 127.0.0.1:9092).",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "postings.raw"),
        help="Kafka topic to consume (default: $KAFKA_TOPIC or postings.raw).",
    )
    parser.add_argument(
        "--group-id",
        default=os.getenv("KAFKA_CONSUMER_GROUP", "postings-warehouse-loader"),
        help="Kafka consumer group id (default: $KAFKA_CONSUMER_GROUP).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=int(os.getenv("CONSUMER_BATCH_SIZE", "500")),
        help="Maximum messages to load per run (default: $CONSUMER_BATCH_SIZE or 500).",
    )
    parser.add_argument(
        "--idle-timeout",
        type=float,
        default=float(os.getenv("CONSUMER_POLL_TIMEOUT_SEC", "5")),
        help="Seconds of empty polls before finishing the batch (default: 5).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    args = parse_args(argv)
    consume_batch(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        group_id=args.group_id,
        batch_size=args.batch_size,
        idle_timeout_sec=args.idle_timeout,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
