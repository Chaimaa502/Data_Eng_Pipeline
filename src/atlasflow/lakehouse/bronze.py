"""Bronze layer: raw CDC envelopes plus Kafka-style metadata."""
from __future__ import annotations

import sqlite3

from .. import db
from ..ingestion import cdc


def count(connection: sqlite3.Connection) -> int:
    return int(db.scalar(connection, "SELECT COUNT(*) FROM bronze_cdc_events") or 0)


def ingest(connection: sqlite3.Connection, limit: int = 5000) -> int:
    """Alias kept explicit for readers who expect a Bronze ingestion step."""
    return cdc.relay(connection, limit=limit)


def recent(connection: sqlite3.Connection, limit: int = 10) -> list[dict]:
    return db.rows(
        connection,
        """SELECT bronze_id, kafka_key, topic_name, partition_id, offset_value,
                  kafka_timestamp, ingested_at
           FROM bronze_cdc_events
           ORDER BY bronze_id DESC
           LIMIT ?""",
        (limit,),
    )


def raw_payload(connection: sqlite3.Connection, bronze_id: int) -> str | None:
    row = connection.execute(
        "SELECT raw_payload FROM bronze_cdc_events WHERE bronze_id = ?", (bronze_id,)
    ).fetchone()
    return row["raw_payload"] if row else None
