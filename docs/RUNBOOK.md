# Runbook AtlasFlow 2.0

## 1. Prérequis

| Outil | Version testée |
|---|---|
| Python | 3.11.5 (3.10+) |
| Docker | 29.8.2 |
| Docker Compose | v5.6.0 |
| RAM Docker recommandée | 8 Go minimum |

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

```powershell
python atlasflow.py docker config
python atlasflow.py docker up --profile core
python atlasflow.py docker up --profile ml
python atlasflow.py docker up --profile observability
python atlasflow.py docker up --profile full
python atlasflow.py docker ps
python atlasflow.py docker logs mlflow --tail 200
python atlasflow.py docker down
python atlasflow.py docker down --volumes
```

### Ordre de démarrage

1. `postgres`, `rustfs`, `storage-init` (buckets `warehouse`, `mlflow`).
2. `kafka` puis `debezium`.
3. `flink-jobmanager` puis `flink-taskmanager`.
4. `iceberg-rest` puis `trino` puis `superset`.
5. `mlflow` puis `airflow`, `api`, `dashboard`.
6. `prometheus` puis `grafana`.

Compose gère les dépendances déclarées, mais le premier build peut prendre plusieurs minutes.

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

## 6. URLs et identifiants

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

## 7. Dépannage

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

### Reset local

```powershell
python atlasflow.py reset --yes
python atlasflow.py setup
python atlasflow.py demo
```

## 8. Vérifications de santé

```powershell
python atlasflow.py status
python atlasflow.py verify
python atlasflow.py validate
Invoke-RestMethod http://127.0.0.1:8000/api/health
Invoke-RestMethod http://127.0.0.1:8100/health
Invoke-RestMethod http://127.0.0.1:8100/predictions
```

## 9. Sauvegarde et restauration

| Donnée | Emplacement | Sauvegarde |
|---|---|---|
| Base locale | `data/atlasflow.db` | copie du fichier |
| Tracking MLflow | `data/mlflow.db` + `mlartifacts/` | copie des deux |
| Modèle local | `models/delay_model.joblib` + `models/model_metadata.json` | copie |
| Dataset | `data/processed/delivery_history.csv` | copie |
| Volumes Docker | `postgres-data`, `rustfs-data`, `grafana-data` | `docker run --rm -v ...` |

Restauration : replacer les fichiers, puis `python atlasflow.py ml score`.
