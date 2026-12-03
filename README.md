# 🚚 AtlasFlow 2.0 — Real-Time AI Logistics Platform

**Data Engineering + MLOps + Analytics**, avec un seul point d'entrée : `python atlasflow.py`.

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![MLflow](https://img.shields.io/badge/MLflow-3.x-0194E2?logo=mlflow&logoColor=white)
![scikit-learn](https://img.shields.io/badge/scikit--learn-1.5-F7931E?logo=scikitlearn&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.165-009688?logo=fastapi&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.9-017CEE?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-v5-2496ED?logo=docker&logoColor=white)
![Tests](https://img.shields.io/badge/tests-16%2F16-22c55e)
![License](https://img.shields.io/badge/license-MIT-blue)

AtlasFlow suit des expéditions logistiques de bout en bout, détecte les risques **déjà observés**
avec des règles métier, et **prédit les retards futurs** avec un modèle entraîné, versionné et servi
via MLflow, scikit-learn et FastAPI.
<p align="center">
  <img
    src="assests/atlasflow-architecture.png"
    alt="AtlasFlow 2.0 Architecture"
    width="100%"
  />
</p>
Le projet se démontre **sans Docker** (SQLite + Python) et fournit une infrastructure **Docker
Compose complète** pour exécuter la stack cible : PostgreSQL, Debezium, Kafka, Flink, Iceberg,
RustFS, Trino, Superset, MLflow, Airflow, Prometheus et Grafana.

---

## 1. Les trois compétences démontrées

| Domaine | Ce qui est réellement implémenté |
|---|---|
| **Data Engineering** | Ingestion CDC, enveloppes Bronze, normalisation Silver, projection Gold, générateur d'événements, templates Flink SQL, connecteur Debezium, Lakehouse Iceberg/RustFS |
| **ML / MLOps** | Dataset synthétique de 5 000 parcours, features sans fuite de données, 3 modèles comparés, tracking MLflow, registry + alias `champion`, validation Pandera, API FastAPI, DAG Airflow |
| **Data Analytics** | Dashboard décisionnel rendu côté serveur, carte ML dédiée, colonne « Risque ML », export CSV/JSON, métriques Prometheus, dashboard Grafana |

---

## 2. Deux mécanismes complémentaires

Le Control Tower ne confond jamais **une anomalie observée** et **un retard prédit**.

```text
Rule-based (Flink SQL / Gold)
  shipment_status = delayed        -> HIGH
  inventory shortage               -> HIGH
  active disruption                -> MEDIUM
  tracking delay                   -> WATCH

ML-based (scikit-learn + MLflow)
  P(delivered after promised date) -> 0.89
  predicted_late                   -> 1
  model version                    -> 2
```

Exemple réel du jeu de démonstration : `SHP-008` est détecté `HIGH` par les règles **et** prédit
en retard avec une probabilité de **0,8936**. À l'inverse, `SHP-002` n'est pas encore déclaré en
retard par les règles, mais le modèle lui attribue **0,5211** : il est classé `À SURVEILLER`.

---

## 3. Démarrage rapide (local, sans Docker)

```powershell
cd C:\Users\chaim\Projects\AtlasFlow-Python

# 1. Dépendances (extras)
python -m pip install -e ".[full]"
python -m pip install xgboost          # 3e modèle de comparaison

# 2. Base, CDC, Bronze/Silver/Gold
python atlasflow.py setup

# 3. Démonstration complète (règles + ML + rapport)
python atlasflow.py demo

# 4. Dashboard : http://127.0.0.1:8000
python atlasflow.py serve

# 5. API de prédiction : http://127.0.0.1:8100/docs
python atlasflow.py api
```

Cycle ML complet :

```powershell
python atlasflow.py ml generate-history   # 5 000 parcours synthétiques
python atlasflow.py validate              # Pandera : dataset + Gold
python atlasflow.py ml train              # LogReg / RandomForest / XGBoost + MLflow
python atlasflow.py ml evaluate           # test temporel + comparaison des runs
python atlasflow.py ml score              # scoring Gold -> ml_delay_predictions
python atlasflow.py ml status             # champion MLflow + résumé des prédictions
```

---

## 4. Architecture

```mermaid
flowchart LR
    subgraph Sources
        PG[("PostgreSQL<br/>source opérationnelle")]
        GEN["Générateur Python"]
    end

    subgraph Ingestion
        DBZ["Debezium<br/>CDC"]
        KAFKA["Kafka<br/>atlasflow.public.*"]
    end

    subgraph Lakehouse
        FLINK["Flink SQL"]
        BRONZE[("Bronze<br/>Iceberg")]
        SILVER[("Silver<br/>Iceberg")]
        GOLD[("Gold<br/>Iceberg")]
        S3[("RustFS<br/>S3")]
        CAT["Iceberg REST<br/>Catalog"]
    end

    subgraph MLOps
        DATA["Delivery history<br/>5 000 lignes"]
        TRAIN["scikit-learn<br/>3 modèles"]
        MLFLOW["MLflow<br/>Tracking + Registry"]
        API["FastAPI<br/>serving"]
        AIRFLOW["Airflow<br/>DAG quotidien"]
    end

    subgraph Analytics
        TRINO["Trino"]
        SUPERSET["Superset"]
        DASH["Dashboard AtlasFlow"]
        PROM["Prometheus"]
        GRAF["Grafana"]
    end

    PG --> DBZ --> KAFKA --> FLINK
    GEN --> PG
    FLINK --> BRONZE --> SILVER --> GOLD
    BRONZE & SILVER & GOLD --> S3
    CAT --- S3
    GOLD --> DATA --> TRAIN --> MLFLOW --> API
    AIRFLOW --> DATA
    API --> GOLD
    GOLD --> TRINO --> SUPERSET
    GOLD --> DASH
    API --> DASH
    API --> PROM --> GRAF
```

### Rôle précis de chaque technologie

| Technologie | Rôle | Où c'est intégré |
|---|---|---|
| **PostgreSQL** | Source opérationnelle + backend MLflow/Airflow | `compose.yaml`, `infrastructure/docker/postgres/` |
| **Debezium** | Capture des changements PostgreSQL vers Kafka | `connectors/debezium/postgres-connector.json` |
| **Kafka** | Bus d'événements CDC | `compose.yaml`, `src/atlasflow/streaming/` |
| **Flink** | Transformations streaming Bronze/Silver/Gold | `sql/bronze`, `sql/silver`, `sql/gold` |
| **Iceberg** | Tables Lakehouse ACID | `sql/**`, REST Catalog |
| **RustFS** | Stockage objet S3-compatible | `compose.yaml`, buckets `warehouse` et `mlflow` |
| **Trino** | Requêtes SQL fédérées sur Iceberg | `infrastructure/trino/` |
| **Superset** | BI et exploration | `infrastructure/superset/` |
| **MLflow** | Tracking, artefacts, registry, alias `champion` | `src/atlasflow/ml/tracking/` |
| **scikit-learn** | Entraînement et pipeline de features | `src/atlasflow/ml/` |
| **FastAPI** | Serving temps réel | `src/atlasflow/serving/api/` |
| **Airflow** | Orchestration batch quotidienne | `orchestration/dags/` |
| **Pandera** | Contrôles de qualité du dataset et de Gold | `src/atlasflow/ml/quality/` |
| **Prometheus / Grafana** | Observabilité API et modèle | `infrastructure/monitoring/` |
| **Typer** | CLI unique | `src/atlasflow/cli.py` |

Pas de Spark, pas de dbt, pas de MinIO, pas de Redis, pas de Kubernetes : chaque outil présent a un
rôle démontrable, et Flink couvre déjà le traitement streaming.

---

## 5. Le problème Machine Learning

**Cible** : `is_late = actual_delivery_at > promised_delivery_at`.

**Règle anti-fuite** : `actual_delivery_at` et `is_late` ne sont **jamais** des features. La liste
des features est centralisée dans `ml/features/engineering.py` et vérifiée par un test.

| Feature | Description |
|---|---|
| `carrier_id`, `service_level` | Transporteur et niveau de service |
| `destination_country` | Pays de destination |
| `order_quantity`, `available_inventory` | Pression sur le stock |
| `current_delay_minutes` | Retard déjà observé |
| `active_disruption`, `disruption_severity` | Perturbation en cours |
| `shipment_status` | Statut courant |
| `inventory_ratio`, `delay_ratio`, `disruption_score`, `lead_time_days`, `quantity_pressure`, `is_weekend` | Features dérivées |

Le dataset est séparé **temporellement** (70 / 15 / 15) sur `promised_delivery_at` : le test est
toujours postérieur à l'entraînement, sans shuffle.

### Résultats mesurés (pas inventés)

| Modèle | Sélection |
|---|---|
| Logistic Regression | **meilleur ROC-AUC validation** |
| Random Forest | comparé |
| XGBoost | comparé |

Champion actuel : `logistic_regression`, version **2**, alias **champion**, seuil **0,6077**.

| Métrique | Validation | Test (période future) |
|---|---|---|
| ROC-AUC | **0,7870** | **0,7296** |
| Accuracy | 0,7760 | 0,7200 |
| Precision | 0,6695 | 0,6000 |
| Recall | 0,6371 | 0,5486 |
| F1 | 0,6529 | 0,5732 |

Les métriques sont recalculées à partir du split de test ; elles ne sont pas codées en dur.
Elles sont disponibles dans `models/model_metadata.json` et dans l'UI MLflow.

---

## 6. CLI unique (Typer)

Toutes les anciennes commandes PowerShell ont été remplacées.

```text
python atlasflow.py setup                  # base + triggers + seed + Gold
python atlasflow.py demo                   # démo complète
python atlasflow.py serve                  # dashboard 8000
python atlasflow.py api                    # FastAPI 8100
python atlasflow.py status                 # état pipeline + ML
python atlasflow.py generate baseline      # événements logistiques
python atlasflow.py generate fault-bundle
python atlasflow.py pipeline start         # Bronze -> Silver -> Gold
python atlasflow.py pipeline start --watch
python atlasflow.py verify                 # contrôles santé/contrat
python atlasflow.py validate               # Pandera dataset + Gold
python atlasflow.py report                 # rapport Markdown
python atlasflow.py export --format csv
python atlasflow.py selftest               # tests unitaires
python atlasflow.py reset --yes
python atlasflow.py ml generate-history
python atlasflow.py ml train
python atlasflow.py ml evaluate
python atlasflow.py ml score
python atlasflow.py ml status
python atlasflow.py docker up --profile core
python atlasflow.py docker down
python atlasflow.py docker config
```

---

## 7. Infrastructure Docker

```powershell
# Valider le fichier
python atlasflow.py docker config

# Cœur Data Engineering : Postgres, Kafka, Debezium, Flink, RustFS,
# Iceberg REST, Trino, Superset
python atlasflow.py docker up --profile core

# MLOps : MLflow, Airflow, API, dashboard (Postgres/RustFS inclus)
python atlasflow.py docker up --profile ml

# Observabilité
python atlasflow.py docker up --profile observability

# Tout
python atlasflow.py docker up --profile full
```

| Service | URL locale |
|---|---|
| Dashboard AtlasFlow | http://127.0.0.1:8000 |
| FastAPI (Swagger) | http://127.0.0.1:8100/docs |
| MLflow | http://127.0.0.1:5000 |
| Kafka UI | http://127.0.0.1:8090 |
| Airflow | http://127.0.0.1:8085 (`admin` / `admin`) |
| Superset | http://127.0.0.1:8088 (`admin` / `admin`) |
| Trino | http://127.0.0.1:8080 |
| Flink UI | http://127.0.0.1:8081 |
| Debezium Connect | http://127.0.0.1:8083 |
| RustFS Console | http://127.0.0.1:9001/rustfs/console/ |
| Prometheus | http://127.0.0.1:9090 |
| Grafana | http://127.0.0.1:3000 (`admin` / `admin`) |

> Les profils sont indépendants. `ml` embarque PostgreSQL et RustFS car MLflow en dépend.
> Le premier démarrage construit les images Flink, MLflow, Airflow et API et peut prendre
> plusieurs minutes.

---

## 8. API de prédiction

```bash
curl -X POST http://127.0.0.1:8100/predict \
  -H "Content-Type: application/json" \
  -d '{
    "shipment_id": "SHP-008",
    "carrier_id": "CARR-002",
    "service_level": "standard",
    "destination_country": "FR",
    "order_quantity": 40,
    "available_inventory": 10,
    "current_delay_minutes": 180,
    "active_disruption": 1,
    "disruption_severity": "critical",
    "shipment_status": "delayed"
  }'
```

Réponse :

```json
{
  "shipment_id": "SHP-008",
  "delay_probability": 0.963603,
  "predicted_late": 1,
  "threshold": 0.6077,
  "risk_level": "HIGH",
  "model_name": "logistic_regression",
  "model_version": "2"
}
```

Endpoints : `/health`, `/model`, `/predict`, `/predict/batch`, `/score/gold`, `/predictions`,
`/metrics`, `/docs`.

---

## 9. Structure du dépôt

```text
AtlasFlow-Python/
├── atlasflow.py                 # lanceur unique
├── compose.yaml                 # infrastructure complète
├── pyproject.toml
├── configs/
├── src/atlasflow/
│   ├── cli.py                   # CLI Typer
│   ├── config.py
│   ├── ingestion/               # seed, CDC, générateur
│   ├── streaming/               # configuration Kafka
│   ├── lakehouse/               # Bronze, Silver, Gold, pipeline, verify
│   ├── ml/
│   │   ├── data/                # génération + split temporel
│   │   ├── features/            # features sans fuite
│   │   ├── models/              # train, evaluate, predict
│   │   ├── quality/             # schémas Pandera
│   │   ├── tracking/            # MLflow tracking + registry
│   │   └── store.py             # prédictions SQLite
│   ├── serving/api/             # FastAPI
│   └── analytics/               # dashboard, templates, métriques
├── sql/                         # templates Flink SQL
├── connectors/debezium/         # connecteur PostgreSQL
├── orchestration/dags/          # DAG Airflow
├── infrastructure/              # Docker, Trino, Superset, monitoring
├── tests/                       # 16 tests
├── docs/                        # architecture, API, runbook
└── data/                        # base et dataset (non versionnés)
```

---

## 10. Qualité et tests

```powershell
python -m unittest discover -s tests -v   # 16/16
python atlasflow.py verify                # contrôles pipeline
python atlasflow.py validate              # Pandera
python -m compileall -q src tests
```

Contrôles Pandera principaux :

- `shipment_id` non nul et unique ;
- `order_quantity > 0`, `available_inventory >= 0`, `current_delay_minutes >= 0` ;
- `promised_delivery_at >= order_created_at` ;
- `is_late == (actual_delivery_at > promised_delivery_at)` ;
- valeurs autorisées pour `service_level`, `disruption_severity`, `shipment_status`, `data_split`.

---

## 11. Limites assumées

- Le chemin **local sans Docker** utilise SQLite et des triggers CDC : il est volontairement
  exécutable partout et sert de démonstration déterministe.
- Le chemin **Docker** matérialise la stack cible (Postgres, Debezium, Kafka, Flink, Iceberg,
  Trino, Superset, MLflow, Airflow). Les templates Flink sont fournis dans `sql/` ; leur
  soumission dépend des images et du temps de démarrage de la stack.
- Les données sont **synthétiques** : les métriques mesurent la capacité du pipeline ML, pas la
  performance d'un modèle de production.
- Evidently est prévu pour le drift (phase 5) mais n'est pas encore branché ; le monitoring actuel
  couvre la disponibilité du modèle et les métriques Prometheus.

---

## 12. Documentation

- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — architecture, flux, décisions
- [`docs/DATA-MODEL.md`](docs/DATA-MODEL.md) — tables, features, dictionnaire de données
- [`docs/API.md`](docs/API.md) — contrats FastAPI et dashboard
- [`docs/RUNBOOK.md`](docs/RUNBOOK.md) — exploitation, commandes, promotion de modèle
- [`docs/TROUBLESHOOTING.md`](docs/TROUBLESHOOTING.md) — diagnostic et résolution des incidents
- [`docs/MIGRATION.md`](docs/MIGRATION.md) — correspondance v1 → v2.0

Projet basé sur le cas métier AtlasFlow de Jaya Chandra Kadiveti. Licence MIT.
