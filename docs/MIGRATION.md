# Migration AtlasFlow v1 → AtlasFlow 2.0

## 1. Principe

La v1 était une réécriture Python/SQLite volontairement autonome. La 2.0 conserve ce socle
exécutable et ajoute une vraie dimension **MLOps** et une infrastructure **Docker Compose**.
Aucun comportement métier existant n'a été supprimé : les 8 tests v1 passent toujours, complétés
par 8 tests ML.

## 2. Correspondance des fichiers

| v1 | v2.0 |
|---|---|
| `atlasflow/*.py` | `src/atlasflow/**` (layout `src`) |
| `atlasflow/cli.py` (argparse) | `src/atlasflow/cli.py` (Typer, sous-commandes) |
| `atlasflow/generator.py` | `src/atlasflow/ingestion/generator.py` |
| `atlasflow/cdc.py` | `src/atlasflow/ingestion/cdc.py` |
| `atlasflow/bronze.py` | `src/atlasflow/lakehouse/bronze.py` |
| `atlasflow/silver.py` | `src/atlasflow/lakehouse/silver.py` |
| `atlasflow/gold.py` | `src/atlasflow/lakehouse/gold.py` |
| `atlasflow/pipeline.py` | `src/atlasflow/lakehouse/pipeline.py` |
| `atlasflow/verify.py` | `src/atlasflow/lakehouse/verify.py` |
| `atlasflow/web.py` | `src/atlasflow/analytics/web.py` |
| `atlasflow/templates.py` | `src/atlasflow/analytics/templates.py` |
| `atlasflow/report.py` | `src/atlasflow/analytics/report.py` |
| `atlasflow/metrics.py` | `src/atlasflow/analytics/metrics.py` |
| `atlasflow/schema.sql` | `src/atlasflow/schema.sql` (+ tables ML) |
| scripts `.ps1` | CLI Typer unique |
| `requirements.txt` | `pyproject.toml` avec extras `ml`, `api`, `cli`, `full` |

## 3. Correspondance des commandes

| Ancienne commande | Nouvelle commande |
|---|---|
| `python atlasflow.py init` | `python atlasflow.py setup` |
| `python atlasflow.py demo` | `python atlasflow.py demo` |
| `python atlasflow.py serve` | `python atlasflow.py serve` |
| `python atlasflow.py generate baseline` | identique |
| `python atlasflow.py run --stage all` | `python atlasflow.py pipeline start` |
| `python atlasflow.py run --watch` | `python atlasflow.py pipeline start --watch` |
| `python atlasflow.py status` | identique |
| `python atlasflow.py verify` | identique |
| `python atlasflow.py selftest` | identique |
| `python atlasflow.py reset` | identique |
| — | `python atlasflow.py api` |
| — | `python atlasflow.py ml ...` |
| — | `python atlasflow.py validate` |
| — | `python atlasflow.py docker ...` |
| — | `python atlasflow.py streaming ...` |

## 4. Ce qui a été ajouté

### Structure

- `src/atlasflow/ml/` : data, features, models, quality, tracking, store.
- `src/atlasflow/serving/api/` : FastAPI.
- `src/atlasflow/streaming/` : Kafka et templates Flink.
- `sql/` : templates Bronze, Silver, Gold, ML.
- `connectors/debezium/` : connecteur PostgreSQL.
- `orchestration/dags/` : DAG Airflow.
- `infrastructure/` : Docker, Trino, Superset, monitoring.
- `configs/` : `app.yaml`, `logging.yaml`.

### ML

- génération de 5 000 parcours synthétiques ;
- split temporel 70 / 15 / 15 ;
- Pandera ;
- Logistic Regression, Random Forest, XGBoost ;
- MLflow Tracking + Registry + alias `champion` ;
- API FastAPI ;
- scoring Gold et table `ml_delay_predictions` ;
- carte ML et colonne « Risque ML » dans le dashboard.

### Infrastructure

- `compose.yaml` avec profils `core`, `ml`, `observability`, `full` ;
- PostgreSQL, Debezium, Kafka, Flink, Iceberg REST, RustFS, Trino, Superset ;
- MLflow, Airflow, API, dashboard ;
- Prometheus, Grafana.

## 5. Ce qui n'a pas été ajouté volontairement

| Technologie | Raison |
|---|---|
| Spark | Flink couvre le streaming et le batch du périmètre |
| dbt | les transformations Flink SQL existent déjà |
| MinIO | RustFS fournit déjà S3 |
| Redis | aucun besoin métier démontré |
| Kubernetes | Docker Compose suffit pour la démonstration |

## 6. Compatibilité

- Python 3.10+.
- Les imports v1 `from atlasflow import gold` ne fonctionnent plus : utiliser
  `from atlasflow.lakehouse import gold`.
- Les tests v1 ont été adaptés aux nouveaux chemins ; leur sémantique est inchangée.
- La base SQLite v1 reste lisible : les nouvelles tables ML sont créées à la demande par
  `ml.store.ensure_ml_tables`.

## 7. Validation de la migration

```powershell
python -m compileall -q src tests
python -m unittest discover -s tests -v      # 16/16
python atlasflow.py verify                   # contrôles pipeline
python atlasflow.py validate                 # Pandera
python atlasflow.py demo
python atlasflow.py ml status
```
