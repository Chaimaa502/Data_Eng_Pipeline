# Runbook AtlasFlow 2.0

## 1. Prérequis

| Outil | Version testée |
|---|---|
| Python | 3.11.5 (3.10+) |
| Docker | 29.8.2 |
| Docker Compose | v5.6.0 |
| RAM Docker recommandée | 12 Go minimum (16 Go recommandé) |

## 2. Installation locale

```powershell
cd C:\Users\chaim\Projects\AtlasFlow-Python
python -m pip install -e ".[full]"
python -m pip install xgboost
```

Vérification :

```powershell
python -m compileall -q src tests
python -m unittest discover -s tests -v
python atlasflow.py verify
```

## 3. Démarrage local

```powershell
python atlasflow.py setup
python atlasflow.py demo
python atlasflow.py serve          # http://127.0.0.1:8000
python atlasflow.py api            # http://127.0.0.1:8100/docs
```

`demo` exécute : initialisation, événements baseline, scénario `SHP-008`, scoring ML si un modèle
existe, rapport Markdown.

## 4. Cycle ML

```powershell
python atlasflow.py ml generate-history
python atlasflow.py validate
python atlasflow.py ml train
python atlasflow.py ml evaluate
python atlasflow.py ml score
python atlasflow.py ml status
```

### Promouvoir un nouveau champion

`ml train` sélectionne le meilleur ROC-AUC de validation, l'enregistre et déplace l'alias
`champion` vers la nouvelle version. Aucune autre action n'est nécessaire.

### Revenir à une version précédente

```powershell
python -c "from mlflow.tracking import MlflowClient; c=MlflowClient(); c.set_registered_model_alias('atlasflow_delay_predictor','champion','1')"
python atlasflow.py ml score
```

### Forcer un réentraînement complet

```powershell
python atlasflow.py ml train --regenerate
```

### Registry MLflow en Docker

Le serveur MLflow de la stack Docker stocke ses métadonnées dans PostgreSQL et ses artefacts
dans RustFS (S3). L'API tente `models:/atlasflow_delay_predictor@champion`, puis retombe sur
`models/delay_model.joblib` si le registry est vide.

Pour peupler le registry Docker avec un champion entraîné dans les versions de l'image :

```powershell
docker compose --profile full exec -T api python -m atlasflow ml train
docker compose --profile full restart api
```

Les artefacts passent par le proxy MLflow (`mlflow-artifacts:/`) vers le bucket S3 `mlflow`
de RustFS ; ils survivent donc aux redémarrages des conteneurs.

## 5. Docker Compose

> **Mémoire Docker Desktop.** Le projet complet (`--profile full`, 38 conteneurs)
> demande ~12 Go. Docker Desktop n'alloue par défaut que ~7,7 Go sur une machine
> Windows de 16 Go, ce qui fige le moteur (`500 Internal Server Error`) et rend
> Airflow / MLflow inaccessibles. Deux règles :
>
> 1. Allouer 11 Go à WSL/Docker dans `%USERPROFILE%\.wslconfig` :
>
>    ```ini
>    [wsl2]
>    memory=11GB
>    swap=2GB
>    ```
>
>    puis `wsl --shutdown` et relancer Docker Desktop.
> 2. Ne jamais lancer `--profile full`. Utiliser les groupes ci-dessous ; la
>    commande arrête automatiquement les groupes incompatibles.

```powershell
python atlasflow.py docker config
python atlasflow.py docker stack core          # PostgreSQL -> Kafka -> Flink -> Iceberg -> Trino
python atlasflow.py docker stack ml            # Airflow + MLflow + API + dashboard (+ Trino)
python atlasflow.py docker stack bi            # Superset (+ Trino)
python atlasflow.py docker stack observability # Grafana + Prometheus
python atlasflow.py docker ps
python atlasflow.py docker logs mlflow --tail 200
python atlasflow.py docker down
python atlasflow.py docker down --volumes
```

`docker stack <groupe>` stoppe d'abord les services des autres groupes, puis
démarre le groupe demandé. Pour empiler volontairement deux groupes (si la
mémoire le permet) : `python atlasflow.py docker stack ml --keep-others`.

### Basculer entre les démos

| Je veux montrer… | Commande | Interfaces |
| --- | --- | --- |
| Le pipeline temps réel | `python atlasflow.py docker stack core` | Flink 8081, Debezium 8083, Kafka UI 8090, Trino 8080, RustFS 9001 |
| Airflow + MLflow + API | `python atlasflow.py docker stack ml` | Airflow 8085, MLflow 5000, API 8100, Dashboard 8000 |
| Superset | `python atlasflow.py docker stack bi` | Superset 8088 |
| Observabilité | `python atlasflow.py docker stack observability` | Grafana 3000, Prometheus 9090 |

### Ordre de démarrage

1. `postgres`, `rustfs`, `storage-init` (buckets `warehouse`, `mlflow`).
2. `kafka` puis `debezium`.
3. `flink-jobmanager` puis `flink-taskmanager`.
4. `iceberg-rest` puis `trino` puis `superset`.
5. `mlflow` puis `airflow`, `api`, `dashboard`.
6. `prometheus` puis `grafana`.

Compose gère les dépendances déclarées, mais le premier build peut prendre plusieurs minutes.

### Pipeline streaming & lakehouse (phase 1)

Le socle temps réel est :

`PostgreSQL (CDC) → Debezium → Kafka → Flink SQL → Iceberg (REST) → RustFS → Trino`

- Le catalogue Iceberg est stocké dans **PostgreSQL** (base `iceberg_catalog`, backend JDBC).
  Ne pas revenir à SQLite : plusieurs jobs Flink committent en parallèle et SQLite renvoie
  `SQLITE_BUSY` (`The database file is locked`).
- Bronze, `shipments` et `tracking` tournent en **streaming** (3 jobs, 1 slot chacun).
- Les 6 dimensions Silver et les 2 tables Gold tournent en **batch borné** (rejeu Kafka
  `earliest-offset` → `latest-offset`) toutes les 5 minutes via `flink-supervisor`.
- Les dimensions dédupliquent le **dernier événement par clé** (`ROW_NUMBER() OVER (... ORDER BY ts_ms DESC)`)
  avant l'upsert : sans cela l'ordre d'arrivée des partitions peut conserver une ancienne valeur.
- Le catalogue survit aux redémarrages : l'état est dans le volume `postgres-data`, les données
  physiques dans `rustfs-data`.

Soumettre / vérifier :

```powershell
# streaming
docker compose --profile full run --rm --no-deps flink-supervisor `
  python -m atlasflow.streaming.flink_submitter --job bronze --job silver-shipments --job silver-tracking

# batch (dimensions + Gold)
docker compose --profile full run --rm --no-deps flink-supervisor `
  python -m atlasflow.streaming.job_manager --batch

# état Flink
Invoke-RestMethod http://127.0.0.1:8081/jobs/overview
```

Contrôle Trino (catalogue `iceberg`) :

```sql
SELECT count(*) FROM iceberg.bronze.cdc_events;
SELECT count(*) FROM iceberg.silver.shipments_current;
SELECT risk_level, count(*) FROM iceberg.gold.shipment_control_tower GROUP BY 1;
SELECT carrier_name, warehouse_region, late_rate
FROM iceberg.gold.delivery_performance ORDER BY late_rate DESC;
```

Réparer des livraisons marquées « delivered » avant leur date promise (PostgreSQL, Silver,
Gold, puis agrégat `delivery_performance`) :

```powershell
Get-Content sql\repair\premature_deliveries.sql -Raw |
  docker compose exec -T postgres psql -U atlasflow -d atlasflow -v ON_ERROR_STOP=1

# Laisser le supervisor Flink rejouer le batch, ou forcer un passage :
docker compose run --rm --no-deps flink-supervisor `
  python -m atlasflow streaming flink batch
```

La réparation est idempotente : elle déplace la date promise à `actual_delivery_at - offset`
(offsets déterministes par `shipment_id`, bornés par `order_created_at`), puis Flink propage
la correction CDC vers Silver et Gold. Trino 452 ne peut pas `UPDATE`/`MERGE` ces tables
Iceberg écrites par Flink (`ICEBERG_BAD_DATA`, equality deletes). La commande
`python atlasflow.py pipeline repair-deliveries` applique la même règle côté Python, mais son
accès PostgreSQL nécessite un client `libpq` capable de décoder les messages localisés (utiliser
`psql` dans le conteneur sur Windows).

### Enregistrer le connecteur Debezium

```powershell
Invoke-RestMethod -Method Post http://127.0.0.1:8083/connectors `
  -ContentType "application/json" `
  -Body (Get-Content connectors/debezium/postgres-connector.json -Raw)
```

Vérification :

```powershell
Invoke-RestMethod http://127.0.0.1:8083/connectors/atlasflow-postgres-connector/status
```

## 6. Orchestration Airflow

Les cinq DAGs vivent dans `orchestration/dags/` et utilisent les modules réutilisables
`src/atlasflow/orchestration/` (client Trino, probes de services, jobs Flink, datasets Gold,
qualité SQL, persistance des prédictions, bootstrap Superset).

Le schéma complet (composants, flux, ports, DAGs, MLOps, commandes) est fourni dans
`docs/AtlasFlow-Architecture.excalidraw` ; l'ouvrir sur <https://excalidraw.com> via
« Open » pour le visualiser ou l'éditer.

| DAG | Rôle | Planification |
|---|---|---|
| `atlasflow_ingestion_pipeline` | PostgreSQL → Debezium → Kafka → jobs Flink streaming → Bronze | toutes les 15 min |
| `atlasflow_lakehouse_pipeline` | batch Flink (dimensions + Gold) → vérification Iceberg/Trino/RustFS | toutes les heures |
| `atlasflow_data_quality` | contrats SQL Bronze/Silver/Gold + cohérence `delivery_performance` | toutes les heures à :30 |
| `atlasflow_ml_pipeline` | dataset **Gold** → Pandera → entraînement → MLflow → scoring → `gold.ml_predictions` | quotidien |
| `atlasflow_monitoring` | santé services, KPI Gold, prédictions, fraîcheur, stockage | toutes les 10 min |

Exécuter un DAG réellement (sans attendre le scheduler) :

```powershell
docker compose exec airflow airflow dags list
docker compose exec airflow airflow dags test atlasflow_data_quality 2026-12-02
docker compose exec airflow airflow dags test atlasflow_ml_pipeline 2026-12-02
docker compose exec airflow airflow tasks test atlasflow_lakehouse_pipeline run_flink_batch 2026-12-02
```

Le DAG ML ne génère plus de dataset synthétique : `build_from_gold()` exécute du SQL sur
`iceberg.gold.shipment_control_tower` via Trino. La cible `is_late` vient de
`actual_delivery_at > promised_delivery_at`; `actual_delivery_at` n'est jamais une feature.
Le statut utilisé à l'entraînement est reconstruit à partir des événements de tracking
antérieurs à la date promise, pour éviter la fuite de la classe « delivered ».

Le dataset Gold utilise un **split stratifié** (`stratified_split`, 70/15/15) et non un split
temporel : après la réparation des livraisons prématurées, la date promise a été recalculée à
partir de la date réelle, donc un découpage chronologique séparait les classes au lieu des
périodes (validation et test sans aucun positif → ROC-AUC indéfini). Le split stratifié conserve
le taux de retard (~60 %) dans les trois partitions. `temporal_split` reste utilisé par le démo
local synthétique, où les dates sont indépendantes du label.

Les prédictions sont écrites dans la table Iceberg `iceberg.gold.ml_predictions`. Dans Docker,
l'API FastAPI lit ce backend (`ATLASFLOW_PREDICTIONS_BACKEND=iceberg`) au lieu de SQLite :

```powershell
Invoke-RestMethod -Method Post "http://127.0.0.1:8100/score/gold?persist=true"
Invoke-RestMethod "http://127.0.0.1:8100/predictions"
```

### Superset

Le service `superset-init` enregistre la connexion Trino (`trino://admin@trino:8080/iceberg`),
crée les datasets `gold.shipment_control_tower`, `gold.delivery_performance`,
`gold.ml_predictions` et le dashboard **AtlasFlow Control Tower** :

```powershell
docker compose --profile full up -d superset superset-init
docker compose logs -f superset-init
```

## 7. URLs et identifiants

| Service | URL | Identifiants |
|---|---|---|
| Dashboard | http://127.0.0.1:8000 | — |
| FastAPI | http://127.0.0.1:8100/docs | — |
| MLflow | http://127.0.0.1:5000 | — |
| Kafka UI | http://127.0.0.1:8090 | — |
| Airflow | http://127.0.0.1:8085 | `admin` / `admin` |
| Superset | http://127.0.0.1:8088 | `admin` / `admin` |
| Trino | http://127.0.0.1:8080 | — |
| Flink | http://127.0.0.1:8081 | — |
| Debezium | http://127.0.0.1:8083 | — |
| RustFS Console | http://127.0.0.1:9001/rustfs/console/ | `atlasflow` / `atlasflow123` |
| Prometheus | http://127.0.0.1:9090 | — |
| Grafana | http://127.0.0.1:3000 | `admin` / `admin` |

## 8. Dépannage

### `python atlasflow.py` affiche l'aide

C'est normal sans commande. Utiliser `python atlasflow.py --help` ou une sous-commande.

### `no registered or local model found`

```powershell
python atlasflow.py ml train
python atlasflow.py ml score
```

### Le dashboard affiche « Aucune prédiction »

Le pipeline Gold fonctionne mais aucune prédiction n'est stockée. Exécuter :

```powershell
python atlasflow.py ml score
```

### MLflow échoue avec `skops`

Le projet force `serialization_format="pickle"` car `skops` refuse certains types scikit-learn.
Les warnings sont attendus.

### `/predict` échoue avec `Can't get attribute '_RemainderColsList'`

Le pickle a été entraîné avec une autre version de scikit-learn que celle de l'image. Les deux
doivent rester dans `scikit-learn>=1.3,<1.6`. Reconstruire l'API :

```powershell
docker compose --profile full build api
docker compose --profile full up -d --no-deps --force-recreate api
```

### MLflow renvoie 403 `Invalid Host header`

Ajouter l'hôte **avec son port** dans `--allowed-hosts` (`compose.yaml`), par exemple
`127.0.0.1:5000`, puis recréer le service :

```powershell
docker compose --profile full up -d --no-deps --force-recreate mlflow
```

### Conflit de port

Modifier `.env` (`ATLASFLOW_PORT`, `API_PORT`, `MLFLOW_PORT`, etc.) ou passer `--port`.

### Airflow ne voit pas le DAG

Vérifier :

- `PYTHONPATH=/opt/atlasflow/src` ;
- le montage `./orchestration/dags:/opt/airflow/dags:ro` ;
- les logs `python atlasflow.py docker logs airflow`.

### Flink reste en `INITIALIZING`

Vérifier que `flink-jobmanager` et `flink-taskmanager` sont démarrés, puis consulter
`http://127.0.0.1:8081`. Le premier build télécharge les jars Iceberg et Hadoop AWS.

### Iceberg REST renvoie `500 Unknown failure` / `SQLITE_BUSY`

Le catalogue tournait sur un fichier SQLite, incapable de gérer les commits concurrents de
plusieurs jobs Flink. Vérifier que `iceberg-rest` pointe bien sur PostgreSQL :

```powershell
docker compose logs iceberg-rest | Select-String "Creating catalog with properties"
# doit contenir uri=jdbc:postgresql://postgres:5432/iceberg_catalog
```

Si la base manque :

```powershell
docker compose exec postgres psql -U atlasflow -d postgres -c "CREATE DATABASE iceberg_catalog;"
docker compose --profile full up -d --force-recreate iceberg-rest
```

### Les dimensions Silver gardent d'anciennes valeurs

Les jobs batch doivent dédupliquer par `ts_ms` avant l'upsert. Vérifier le `ROW_NUMBER()` dans
`sql/silver/transform_dimensions.sql`, puis relancer :

```powershell
docker compose --profile full run --rm --no-deps flink-supervisor `
  python -m atlasflow.streaming.job_manager --batch
```

### Reset local

```powershell
python atlasflow.py reset --yes
python atlasflow.py setup
python atlasflow.py demo
```

## 9. Vérifications de santé

```powershell
python atlasflow.py status
python atlasflow.py verify
python atlasflow.py validate
Invoke-RestMethod http://127.0.0.1:8000/api/health
Invoke-RestMethod http://127.0.0.1:8100/health
Invoke-RestMethod http://127.0.0.1:8100/predictions
```

## 10. Sauvegarde et restauration

| Donnée | Emplacement | Sauvegarde |
|---|---|---|
| Base locale | `data/atlasflow.db` | copie du fichier |
| Tracking MLflow | `data/mlflow.db` + `mlartifacts/` | copie des deux |
| Modèle local | `models/delay_model.joblib` + `models/model_metadata.json` | copie |
| Dataset | `data/processed/delivery_history.csv` | copie |
| Volumes Docker | `postgres-data` (dont la base `iceberg_catalog`), `rustfs-data`, `grafana-data` | `docker run --rm -v ...` |

Restauration : replacer les fichiers, puis `python atlasflow.py ml score`.
