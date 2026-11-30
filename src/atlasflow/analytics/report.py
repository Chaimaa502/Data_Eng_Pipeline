"""Write a Markdown snapshot of the control tower."""
from __future__ import annotations

import sqlite3
from pathlib import Path

from .. import config, db
from ..lakehouse import gold, pipeline, silver


def _cell(value) -> str:
    if value is None or value == "":
        return "—"
    return str(value).replace("|", "\\|").replace("\n", " ")


def write_report(
    connection: sqlite3.Connection,
    output: str | Path | None = None,
) -> Path:
    config.ensure_directories()
    path = Path(output) if output else config.REPORT_DIR / "control_tower_report.md"
    path.parent.mkdir(parents=True, exist_ok=True)

    summary = gold.summary(connection)
    status = pipeline.status(connection)
    rows = gold.all_rows(connection)
    events = silver.recent_changes(connection, limit=10)

    risk_lines = [
        "| Risque | Expéditions |",
        "|---|---:|",
    ]
    for level in config.RISK_LEVELS:
        risk_lines.append(f"| {level} | {summary['by_risk'].get(level, 0)} |")

    shipment_lines = [
        "| Risque | Expédition | Client | Transporteur | Statut | Retard | Stock | Disruptions | Raison |",
        "|---|---|---|---|---|---:|---|---:|---|",
    ]
    for row in rows:
        shipment_lines.append(
            "| "
            + " | ".join(
                [
                    _cell(row["risk_level"]),
                    _cell(row["shipment_id"]),
                    _cell(row["customer_name"]),
                    _cell(row["carrier_name"]),
                    _cell(row["shipment_status"]),
                    _cell(row["tracking_delay_minutes"]),
                    "Oui" if row["inventory_shortage_flag"] else "Non",
                    _cell(row["active_disruption_count"]),
                    _cell(row["primary_risk_reason"]),
                ]
            )
            + " |"
        )

    event_lines = [
        "| Table source | Opération | Entité | Qualité | Horodatage |",
        "|---|---|---|---|---|",
    ]
    for event in events:
        event_lines.append(
            "| "
            + " | ".join(
                [
                    _cell(event["source_table"]),
                    _cell(event["operation"]),
                    _cell(event["entity_id"]),
                    _cell(event["quality_status"]),
                    _cell(event["event_time"]),
                ]
            )
            + " |"
        )

    content = f"""# AtlasFlow — Rapport de la tour de contrôle

Généré le **{db.utc_now()}** par l'édition Python d'AtlasFlow.

## Indicateurs clés

| Indicateur | Valeur |
|---|---:|
| Expéditions suivies | {summary['total_shipments']} |
| Risque élevé | {summary['high_risk']} |
| Expéditions à surveiller (HIGH + MEDIUM) | {summary['attention']} |
| Ruptures de stock | {summary['inventory_shortages']} |
| Liens disruptions actives | {summary['active_disruption_links']} |
| Lignes Bronze | {status['bronze_rows']} |
| Lignes Silver | {status['silver_rows']} |
| Lignes Gold | {status['gold_rows']} |
| Outbox en attente | {status['pending_outbox']} |
| Dernier rafraîchissement Gold | {_cell(status['last_gold_refresh'])} |

## Répartition du risque

{chr(10).join(risk_lines)}

## Expéditions

{chr(10).join(shipment_lines)}

## Derniers événements CDC

{chr(10).join(event_lines)}

## Pipeline

- Connecteur : `{status['connector_status']}`
- Sujet : `{status['topic']}` ({status['partitions']} partitions)
- Déclencheurs CDC : {status['trigger_count']}
- Base : `{config.DB_PATH}`

---

*Rapport généré automatiquement. Le dashboard interactif est disponible avec
`python atlasflow.py serve`.*
"""
    path.write_text(content, encoding="utf-8")
    return path
