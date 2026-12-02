"""Deterministic backfill for the delivery timestamps.

Older generator batches marked shipments ``delivered`` at ``now`` even when the
promised date was several days ahead.  Those rows have an
``actual_delivery_at`` far *before* ``promised_delivery_at``, which makes the
late/on-time label meaningless and leaves the temporal validation split without
any positive class.

The repair recomputes the promise as ``actual_delivery_at - offset`` with the
same deterministic offsets as the generator, clamped to the order creation
time.  It is applied to Silver and Gold through Iceberg ``MERGE`` so the
lakehouse is immediately consistent, and to PostgreSQL through
:func:`atlasflow.ingestion.postgres_generator.repair_premature_deliveries` so
future CDC events carry the corrected value.

The operation is idempotent: a repaired row no longer matches the selection
predicate.
"""
from __future__ import annotations

from typing import Any

from .trino import TrinoClient, trino_client

SILVER = "iceberg.silver.shipments_current"
ORDERS = "iceberg.silver.orders_current"
GOLD = "iceberg.gold.shipment_control_tower"
PERFORMANCE = "iceberg.gold.delivery_performance"
MAPPING = "iceberg.gold._repair_premature"

PREMATURE = (
    "from_iso8601_timestamp({actual}) < "
    "from_iso8601_timestamp({promised}) - INTERVAL '2' HOUR"
)

OFFSET_CASE = """CASE CAST(substr({shipment}, 5) AS INTEGER) % 5
        WHEN 0 THEN INTERVAL '-120' MINUTE
        WHEN 1 THEN INTERVAL '0' MINUTE
        WHEN 2 THEN INTERVAL '45' MINUTE
        WHEN 3 THEN INTERVAL '180' MINUTE
        ELSE INTERVAL '480' MINUTE
    END"""


def _new_promise(shipment: str, actual: str, created: str) -> str:
    return (
        "format_datetime(GREATEST("
        f"from_iso8601_timestamp({created}) + INTERVAL '1' HOUR, "
        f"from_iso8601_timestamp({actual}) - "
        f"{OFFSET_CASE.format(shipment=shipment)}"
        "), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''')"
    )


def _premature_filter(alias: str, actual: str, promised: str) -> str:
    return (
        f"{alias}.is_deleted = FALSE "
        f"AND {alias}.actual_delivery_at IS NOT NULL "
        f"AND {PREMATURE.format(actual=actual, promised=promised)}"
    )


def count_premature_silver(client: TrinoClient | None = None) -> int:
    client = client or trino_client()
    row = client.query(
        f"""
        SELECT count(*) AS rows
        FROM {SILVER} AS s
        WHERE {_premature_filter('s', 's.actual_delivery_at', 's.promised_delivery_at')}
        """
    )[0]
    return int(row["rows"] or 0)


def count_premature_gold(client: TrinoClient | None = None) -> int:
    client = client or trino_client()
    row = client.query(
        f"""
        SELECT count(*) AS rows
        FROM {GOLD} AS g
        WHERE g.actual_delivery_at IS NOT NULL
          AND {PREMATURE.format(
              actual='g.actual_delivery_at', promised='g.promised_delivery_at'
          )}
        """
    )[0]
    return int(row["rows"] or 0)


def _build_mapping(client: TrinoClient) -> int:
    """Materialise the Silver repair mapping into a separate Iceberg table.

    Trino's ``MERGE`` fails with ``ICEBERG_BAD_DATA`` when the source and the
    target are the same Flink-written table (hidden ``_file`` column).  Writing
    the mapping to its own table avoids the self-join.
    """
    new_promised = _new_promise(
        "s.shipment_id", "s.actual_delivery_at", "o.order_created_at"
    )
    client.execute(f"DROP TABLE IF EXISTS {MAPPING}")
    client.execute(
        f"""
        CREATE TABLE {MAPPING} AS
        SELECT s.shipment_id, {new_promised} AS new_promised
        FROM {SILVER} AS s
        JOIN {ORDERS} AS o
          ON o.order_id = s.order_id AND o.is_deleted = FALSE
        WHERE {_premature_filter('s', 's.actual_delivery_at', 's.promised_delivery_at')}
        """
    )
    return int(client.scalar(f"SELECT count(*) FROM {MAPPING}") or 0)


def repair_silver(client: TrinoClient | None = None) -> dict[str, int]:
    """Rewrite Silver promises that were set after the actual delivery."""
    client = client or trino_client()
    before = count_premature_silver(client)
    if before == 0:
        return {"before": 0, "repaired": 0}
    mapped = _build_mapping(client)
    client.execute(
        f"""
        MERGE INTO {SILVER} AS t
        USING (SELECT shipment_id, new_promised FROM {MAPPING}) AS s
        ON t.shipment_id = s.shipment_id
        WHEN MATCHED THEN UPDATE SET promised_delivery_at = s.new_promised
        """
    )
    after = count_premature_silver(client)
    return {"before": before, "mapped": mapped, "repaired": before - after, "remaining": after}


def repair_gold(client: TrinoClient | None = None) -> dict[str, int]:
    """Rewrite Gold promises and recompute the ``is_late`` label."""
    client = client or trino_client()
    before = count_premature_gold(client)
    if before == 0:
        return {"before": 0, "repaired": 0}
    if not client.query(
        f"""
        SELECT table_name
        FROM iceberg.information_schema.tables
        WHERE table_schema = 'gold' AND table_name = '_repair_premature'
        """
    ):
        _build_mapping(client)
    client.execute(
        f"""
        MERGE INTO {GOLD} AS t
        USING (SELECT shipment_id, new_promised FROM {MAPPING}) AS s
        ON t.shipment_id = s.shipment_id
        WHEN MATCHED THEN UPDATE SET
            promised_delivery_at = s.new_promised,
            is_late = from_iso8601_timestamp(t.actual_delivery_at)
                      > from_iso8601_timestamp(s.new_promised)
        """
    )
    after = count_premature_gold(client)
    return {"before": before, "repaired": before - after, "remaining": after}


def rebuild_delivery_performance(client: TrinoClient | None = None) -> int:
    """Recompute the Gold carrier/region aggregate after a label repair."""
    client = client or trino_client()
    client.execute(f"DELETE FROM {PERFORMANCE}")
    client.execute(
        f"""
        INSERT INTO {PERFORMANCE} (
            carrier_name, warehouse_region, shipments, late_shipments,
            late_rate, avg_tracking_delay_minutes, refreshed_at
        )
        SELECT
            COALESCE(carrier_name, 'UNKNOWN'),
            COALESCE(warehouse_region, 'UNKNOWN'),
            CAST(count(*) AS BIGINT),
            CAST(sum(CASE WHEN is_late THEN 1 ELSE 0 END) AS BIGINT),
            CAST(sum(CASE WHEN is_late THEN 1 ELSE 0 END) AS DOUBLE)
                / CAST(count(*) AS DOUBLE),
            CAST(avg(COALESCE(tracking_delay_minutes, 0)) AS DOUBLE),
            current_timestamp
        FROM {GOLD}
        GROUP BY 1, 2
        """
    )
    return int(client.scalar(f"SELECT count(*) FROM {PERFORMANCE}") or 0)


def verification(client: TrinoClient | None = None) -> dict[str, Any]:
    """Prove the label is now consistent and the premature rows are gone."""
    client = client or trino_client()
    row = client.query(
        f"""
        SELECT count(*) AS gold_rows,
               sum(CASE WHEN is_late THEN 1 ELSE 0 END) AS late_rows,
               sum(CASE WHEN actual_delivery_at IS NOT NULL
                         AND promised_delivery_at IS NOT NULL
                         AND (from_iso8601_timestamp(actual_delivery_at)
                              > from_iso8601_timestamp(promised_delivery_at))
                             <> is_late
                        THEN 1 ELSE 0 END) AS label_mismatch,
               sum(CASE WHEN actual_delivery_at IS NOT NULL
                         AND {PREMATURE.format(
                             actual='actual_delivery_at',
                             promised='promised_delivery_at',
                         )}
                        THEN 1 ELSE 0 END) AS premature
        FROM {GOLD}
        """
    )[0]
    rows = int(row["gold_rows"] or 0)
    late = int(row["late_rows"] or 0)
    return {
        "gold_rows": rows,
        "late_rows": late,
        "late_rate_pct": round(100.0 * late / rows, 2) if rows else 0.0,
        "label_mismatch": int(row["label_mismatch"] or 0),
        "premature": int(row["premature"] or 0),
    }


def repair_lakehouse(client: TrinoClient | None = None) -> dict[str, Any]:
    """Repair Silver, Gold and the performance aggregate, then verify."""
    client = client or trino_client()
    try:
        silver = repair_silver(client)
        gold = repair_gold(client)
    finally:
        client.execute(f"DROP TABLE IF EXISTS {MAPPING}")
    groups = rebuild_delivery_performance(client)
    return {
        "silver": silver,
        "gold": gold,
        "performance_groups": groups,
        "verification": verification(client),
    }
