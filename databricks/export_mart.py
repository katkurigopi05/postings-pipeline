"""Export the dbt skill_demand_daily mart from PostgreSQL to a Parquet file.

The resulting Parquet file is uploaded to a Databricks Unity Catalog Volume
so the PySpark notebook can compute 7-day moving averages without needing
network access from Databricks back to your local laptop.
"""

from __future__ import annotations

import argparse
import logging
import os
from pathlib import Path
from typing import Any

LOGGER = logging.getLogger("postings.export")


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


def export_skill_demand_daily(
    *,
    output_path: Path,
    mart_schema: str,
) -> int:
    """Query skill_demand_daily and write a typed Parquet file. Returns row count."""
    import psycopg
    from psycopg import sql
    import pyarrow as pa
    import pyarrow.parquet as pq

    query = sql.SQL(
        """
        SELECT
            posted_date,
            skill,
            posting_count,
            avg_salary_mid_usd
        FROM {}
        ORDER BY posted_date, skill
        """
    ).format(sql.Identifier(mart_schema, "skill_demand_daily"))

    with psycopg.connect(**get_warehouse_conninfo()) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            rows = cur.fetchall()

    # Cast Postgres NUMERIC (Python Decimal) to float64 for clean Spark/Arrow interop.
    schema = pa.schema(
        [
            ("posted_date", pa.date32()),
            ("skill", pa.string()),
            ("posting_count", pa.int64()),
            ("avg_salary_mid_usd", pa.float64()),
        ]
    )

    table = pa.Table.from_pydict(
        {
            "posted_date": [row[0] for row in rows],
            "skill": [str(row[1]) for row in rows],
            "posting_count": [int(row[2]) for row in rows],
            "avg_salary_mid_usd": [
                float(row[3]) if row[3] is not None else None for row in rows
            ],
        },
        schema=schema,
    )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, output_path, compression="snappy")
    LOGGER.info("Exported %d rows to %s", len(rows), output_path)
    return len(rows)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Export skill_demand_daily from Postgres to Parquet for Databricks."
    )
    parser.add_argument(
        "--output",
        default=os.getenv("EXPORT_PATH", "exports/skill_demand_daily.parquet"),
        help="Destination Parquet file path (default: $EXPORT_PATH or exports/skill_demand_daily.parquet).",
    )
    parser.add_argument(
        "--mart-schema",
        default=os.getenv("WAREHOUSE_MART_SCHEMA", "analytics_marts"),
        help="Postgres schema containing skill_demand_daily (default: analytics_marts).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    args = parse_args(argv)
    export_skill_demand_daily(
        output_path=Path(args.output),
        mart_schema=args.mart_schema,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
