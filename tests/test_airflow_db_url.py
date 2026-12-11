"""Unit tests for scripts/airflow_db_url.py, which Airflow runs for its database URL."""

from __future__ import annotations

from urllib.parse import unquote, urlsplit

import pytest

from scripts.airflow_db_url import build_url, main

DRIVER = "postgresql+psycopg"
# Not a secret: a made-up value with every character a hand-written URL breaks on.
AWKWARD = "a@b:c/d%e?f#g"


def test_defaults_point_at_the_compose_service() -> None:
    parts = urlsplit(build_url(DRIVER, {"AIRFLOW_DB_PASSWORD": "x"}))

    assert parts.scheme == DRIVER
    assert parts.username == "airflow"
    assert parts.hostname == "airflow-postgres"
    assert parts.port == 5432
    assert parts.path == "/airflow"


def test_reserved_characters_survive_the_round_trip() -> None:
    env = {"AIRFLOW_DB_USER": AWKWARD, "AIRFLOW_DB_PASSWORD": AWKWARD}

    parts = urlsplit(build_url(DRIVER, env))

    assert unquote(parts.username or "") == AWKWARD
    assert unquote(parts.password or "") == AWKWARD
    assert parts.hostname == "airflow-postgres"


def test_settings_override_the_defaults() -> None:
    env = {
        "AIRFLOW_DB_PASSWORD": "x",
        "AIRFLOW_DB_HOST": "db.internal",
        "AIRFLOW_DB_PORT": "6543",
        "AIRFLOW_DB_NAME": "meta",
    }

    parts = urlsplit(build_url(DRIVER, env))

    assert (parts.hostname, parts.port, parts.path) == ("db.internal", 6543, "/meta")


@pytest.mark.parametrize(
    ("env", "message"),
    [
        ({}, "AIRFLOW_DB_PASSWORD is not set"),
        ({"AIRFLOW_DB_PASSWORD": "x", "AIRFLOW_DB_PORT": "five"}, "must be a number"),
    ],
)
def test_bad_settings_are_refused(env: dict[str, str], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        build_url(DRIVER, env)


def test_main_needs_exactly_one_driver(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["airflow_db_url.py"]) == 2
    assert "usage" in capsys.readouterr().err


def test_main_prints_the_url_without_a_newline(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("AIRFLOW_DB_PASSWORD", "x")
    monkeypatch.delenv("AIRFLOW_DB_NAME", raising=False)

    assert main(["airflow_db_url.py", DRIVER]) == 0

    out = capsys.readouterr().out
    assert out.endswith("/airflow")
