# AtlasFlow — Python Edition

**A real-time logistics control tower rewritten in pure Python.**

This repository converts the original AtlasFlow stack (PostgreSQL, Debezium, Kafka, Flink SQL,
Iceberg, Trino, Superset, Prometheus, Grafana) into a dependency-free Python application.

- **Python 3.10+**, standard library only
- **SQLite** as the operational database and lakehouse
- **21 SQLite triggers** as the CDC connector
- **Bronze → Silver → Gold** layers kept intact
- **Built-in dashboard** with server-rendered HTML (no blank page)
- **19 health checks** and **8 unit tests**

---

## Quick start

```powershell
cd C:\Users\chaim\Projects\AtlasFlow-Python
python atlasflow.py demo
python atlasflow.py serve
```

Open <http://127.0.0.1:8000>.

One-shot reset + demo + dashboard:

```powershell
python atlasflow.py demo --reset --yes --serve
```

---

## Architecture

```text
7 SQLite tables
      │  triggers
      ▼
cdc_outbox ──► Bronze ──► Silver ──► Gold ──► Dashboard / API / Metrics
```

| Layer | Table | Purpose |
|---|---|---|
| Bronze | `bronze_cdc_events` | Raw Debezium-shaped CDC envelopes |
| Silver | `silver_cdc_changes` | Normalized append-only change history |
| Gold | `gold_shipment_control_tower` | One current row per shipment, with risk |

The risk priority is identical to the original Flink SQL:

1. shipment status `delayed` / `exception` → HIGH
2. tracking `exception` / `customs_hold` / `delivery_attempt_failed` → HIGH
3. active disruption → HIGH
4. available inventory < order quantity → HIGH
5. delivered → LOW
6. tracking delay → MEDIUM
7. otherwise → WATCH

---

## Commands

| Command | Purpose |
|---|---|
| `python atlasflow.py init` | Create schema, triggers, seed, and Gold |
| `python atlasflow.py demo` | End-to-end demo + Markdown report |
| `python atlasflow.py serve` | Dashboard on `127.0.0.1:8000` |
| `python atlasflow.py generate baseline --count 12` | Normal tracking events |
| `python atlasflow.py generate fault-bundle` | SHP-008 delay + exception + disruption |
| `python atlasflow.py run --stage all` | Run Bronze → Silver → Gold |
| `python atlasflow.py status` | Pipeline and risk status |
| `python atlasflow.py verify` | Health checks |
| `python atlasflow.py selftest` | Unit tests |
| `python atlasflow.py export --format csv` | Export Gold |
| `python atlasflow.py reset --yes` | Delete the local database |

---

## API

| Endpoint | Description |
|---|---|
| `GET /api/health` | Health and counters |
| `GET /api/summary` | KPI and risk distribution |
| `GET /api/shipments?risk=HIGH` | Gold shipments |
| `GET /api/events?limit=20` | Recent CDC events |
| `GET /api/pipeline` | Connector, partitions, runs |
| `GET /metrics` | Prometheus text |
| `GET /export/shipments.csv` | CSV export |
| `POST /actions/refresh` | Re-run the pipeline |
| `POST /actions/baseline` | Generate 4 baseline events |
| `POST /actions/fault` | Replay the SHP-008 incident |

---

## Documentation

- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)
- [`docs/RUNBOOK.md`](docs/RUNBOOK.md)
- [`docs/DATA-MODEL.md`](docs/DATA-MODEL.md)
- [`docs/API.md`](docs/API.md)
- [`docs/MIGRATION.md`](docs/MIGRATION.md)
- [`docs/TROUBLESHOOTING.md`](docs/TROUBLESHOOTING.md)

---

## Tests

```powershell
python atlasflow.py selftest
python atlasflow.py verify
```

---

## Credits

Original project: **AtlasFlow — Real-Time Logistics Control Tower** by
[Jaya Chandra Kadiveti](https://github.com/Jay61616).

Python rewrite: AtlasFlow Python Edition, 2026. MIT License.
