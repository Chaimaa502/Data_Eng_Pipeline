# AtlasFlow 2.0 — Real-Time AI Logistics Platform

**Data Engineering + MLOps + Analytics with a single entry point:** `python atlasflow.py`.

This repository follows a real logistics use case:

- CDC ingestion (PostgreSQL + Debezium + Kafka in Docker, SQLite triggers locally);
- Bronze / Silver / Gold Lakehouse layers (Flink SQL + Iceberg + RustFS + Trino);
- delay prediction with scikit-learn (Logistic Regression, Random Forest, XGBoost);
- experiment tracking, model registry and `champion` alias with MLflow;
- FastAPI serving and a server-rendered control-tower dashboard;
- Pandera data-quality gates and an Airflow batch DAG;
- Prometheus and Grafana observability.

## Quick start (local, no Docker)

```powershell
python -m pip install -e ".[full]"
python -m pip install xgboost
python atlasflow.py setup
python atlasflow.py demo
python atlasflow.py serve      # http://127.0.0.1:8000
python atlasflow.py api        # http://127.0.0.1:8100/docs
```

ML lifecycle:

```powershell
python atlasflow.py ml generate-history
python atlasflow.py validate
python atlasflow.py ml train
python atlasflow.py ml evaluate
python atlasflow.py ml score
python atlasflow.py ml status
```

## Docker profiles

```powershell
python atlasflow.py docker up --profile core          # data engineering
python atlasflow.py docker up --profile ml            # MLflow + Airflow + API
python atlasflow.py docker up --profile observability # Prometheus + Grafana
python atlasflow.py docker up --profile full          # everything
```

## Measured champion

`logistic_regression`, MLflow version 2, alias `champion`, threshold 0.6077.

| Metric | Validation | Future test |
|---|---|---|
| ROC-AUC | 0.7870 | 0.7296 |
| F1 | 0.6529 | 0.5732 |

The target is `is_late = actual_delivery_at > promised_delivery_at`.
`actual_delivery_at` and `is_late` are never used as features (verified by tests).

## Documentation

The complete documentation is in French:

- [README.md](README.md)
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- [docs/DATA-MODEL.md](docs/DATA-MODEL.md)
- [docs/API.md](docs/API.md)
- [docs/RUNBOOK.md](docs/RUNBOOK.md)

MIT License. Based on the AtlasFlow business case by Jaya Chandra Kadiveti.
