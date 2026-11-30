"""SQLite connection helpers and small time utilities."""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from . import config

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


def utc_now() -> str:
    """Return an ISO-8601 UTC timestamp with millisecond precision."""
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def iso_from_ms(value: int | float | str | None) -> str | None:
    """Convert an epoch-millisecond value into the timestamp format used in SQLite."""
    if value is None or value == "":
        return None
    try:
        milliseconds = int(value)
    except (TypeError, ValueError):
        return None
    moment = datetime.fromtimestamp(milliseconds / 1000, tz=timezone.utc)
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def ms_from_iso(value: str | None) -> int:
    if not value:
        return int(datetime.now(timezone.utc).timestamp() * 1000)
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return int(datetime.now(timezone.utc).timestamp() * 1000)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return int(moment.timestamp() * 1000)


def connect(db_path: str | Path | None = None) -> sqlite3.Connection:
    """Open a configured SQLite connection with sensible local defaults."""
    path = Path(db_path) if db_path is not None else config.DB_PATH
    if str(path) != ":memory:":
        path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(path), timeout=30)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA busy_timeout = 30000")
    if str(path) != ":memory:":
        connection.execute("PRAGMA journal_mode = WAL")
        connection.execute("PRAGMA synchronous = NORMAL")
    return connection


@contextmanager
def transaction(connection: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Commit on success and roll back on failure."""
    try:
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise


def init_db(connection: sqlite3.Connection) -> None:
    """Create the schema, register the CDC connector, and seed the demo data."""
    from .ingestion import cdc, seed

    schema_sql = SCHEMA_PATH.read_text(encoding="utf-8")
    with transaction(connection):
        connection.executescript(schema_sql)
    cdc.register_connector(connection)
    seed.seed_if_empty(connection)
    connection.commit()


def scalar(connection: sqlite3.Connection, sql: str, params: tuple = ()) -> object:
    row = connection.execute(sql, params).fetchone()
    return row[0] if row is not None else None


def table_exists(connection: sqlite3.Connection, table: str) -> bool:
    row = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)
    ).fetchone()
    return row is not None


def count(connection: sqlite3.Connection, table: str) -> int:
    return int(scalar(connection, f"SELECT COUNT(*) FROM {table}") or 0)


def rows(connection: sqlite3.Connection, sql: str, params: tuple = ()) -> list[dict]:
    return [dict(row) for row in connection.execute(sql, params).fetchall()]
