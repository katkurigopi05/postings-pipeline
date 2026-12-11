"""Print the URL of Airflow's metadata database, built from the environment.

docker-compose.yml sets AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD to run this
script, and Airflow uses what it prints as [database] sql_alchemy_conn.
Building the URL here instead of writing it into docker-compose.yml:

- escapes characters such as "@", ":" or "/" in the user name or password,
  which would break a URL written by hand;
- keeps credentials-in-a-URL strings out of the repository, so secret
  scanners have nothing to flag.

Usage: python scripts/airflow_db_url.py <sqlalchemy-driver>
       e.g. python scripts/airflow_db_url.py postgresql+psycopg
"""

from __future__ import annotations

import os
import sys
from collections.abc import Mapping
from urllib.parse import quote

DEFAULTS = {
    "AIRFLOW_DB_USER": "airflow",
    "AIRFLOW_DB_HOST": "airflow-postgres",
    "AIRFLOW_DB_PORT": "5432",
    "AIRFLOW_DB_NAME": "airflow",
}


def _setting(env: Mapping[str, str], name: str) -> str:
    return env.get(name) or DEFAULTS[name]


def build_url(driver: str, env: Mapping[str, str]) -> str:
    """Return the SQLAlchemy URL for the metadata database that env describes."""
    password = env.get("AIRFLOW_DB_PASSWORD", "")
    if not password:
        raise ValueError("AIRFLOW_DB_PASSWORD is not set")
    port = _setting(env, "AIRFLOW_DB_PORT")
    if not port.isdigit():
        raise ValueError(f"AIRFLOW_DB_PORT must be a number, got {port!r}")
    # quote(..., safe="") percent-encodes every reserved character, and
    # SQLAlchemy decodes them again when it parses the URL.
    credentials = ":".join(
        quote(value, safe="") for value in (_setting(env, "AIRFLOW_DB_USER"), password)
    )
    location = f"{_setting(env, 'AIRFLOW_DB_HOST')}:{port}"
    database = quote(_setting(env, "AIRFLOW_DB_NAME"), safe="")
    return f"{driver}://{credentials}@{location}/{database}"


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: airflow_db_url.py <sqlalchemy-driver>", file=sys.stderr)
        return 2
    try:
        # No trailing newline: Airflow uses the output as it is, and a newline
        # would end up in the database name.
        sys.stdout.write(build_url(argv[1], os.environ))
    except ValueError as error:
        print(f"airflow_db_url.py: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
