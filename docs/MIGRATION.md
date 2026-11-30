# Migration — de la stack Docker vers Python

Ce document explique comment chaque fichier du dépôt d'origine a été converti, ce qui a été
conservé à l'identique, ce qui a été remplacé, et comment vérifier que la migration est
complète.

Dépôt d'origine : **AtlasFlow — Real-Time Logistics Control Tower**
(PostgreSQL + Debezium + Kafka + Flink + Iceberg + Trino + Superset + Prometheus + Grafana).

Dépôt converti : **AtlasFlow Python Edition**.

---

## 1. Principe directeur

La migration ne réécrit pas le cas métier. Elle conserve :

- les **7 tables source** et leurs colonnes ;
- le **snapshot initial de 34 lignes** ;
- les couches **Bronze → Silver → Gold** ;
- un **topic logique unique** `atlasflow.cdc.v1` avec **3 partitions** ;
- l'**upsert keyed par `shipment_id`** ;
- la **priorité exacte des règles de risque** ;
- les scénarios **baseline** et **fault bundle `SHP-008`** ;
- le vocabulaire : connecteur, topic, partition, offset, CDC, upsert.

L'infrastructure est remplacée par la bibliothèque standard Python et SQLite.

---

## 2. Correspondance fichier par fichier

### 2.1 Orchestration et infrastructure

| Fichier d'origine | Remplacement | Commentaire |
|---|---|---|
| `compose.yaml` | `atlasflow/config.py` + `python atlasflow.py serve` | Plus de services Docker ; un seul processus |
| `infra/flink/Dockerfile` | `atlasflow/pipeline.py` | Les jobs Flink deviennent des fonctions Python |
| `infra/superset/Dockerfile` | `atlasflow/web.py` + `atlasflow/templates.py` | Dashboard rendu côté serveur |
| `infra/superset/init_superset_admin.py` | — | Plus de compte administrateur Superset |
| `infra/superset/superset_config.py` | `atlasflow/config.py` | Configuration centralisée |
| `infra/trino/catalog/atlasflow.properties` | `atlasflow/db.py` | SQLite remplace le catalogue Trino |
| `infra/observability/prometheus/prometheus.yml` | `/metrics` | Métriques exposées par le serveur |
| `infra/observability/prometheus/rules/atlasflow_alerts.yml` | `atlasflow/metrics.py` + `/observability` | Seuils visibles, pas de moteur d'alertes |
| `infra/observability/grafana/provisioning/datasources/prometheus.yml` | — | Plus de datasource Grafana |
| `infra/observability/grafana/provisioning/dashboards/dashboards.yml` | — | Plus de provisioning Grafana |
| `infra/observability/grafana/provisioning/dashboards/json/atlasflow-platform-observability.json` | `atlasflow/templates.py` (page `/observability`) | Tableau de bord HTML équivalent |
| `infra/observability/blackbox/blackbox.yml` | `/api/health` | Sonde de santé HTTP |

### 2.2 Base de données et CDC

| Fichier d'origine | Remplacement | Commentaire |
|---|---|---|
| `docker/postgres/init/00-atlasflow-bootstrap.sh` | `atlasflow/db.py` (`init_db`) | Création de la base |
| `docker/postgres/init/10-atlasflow-schema.sql` | `atlasflow/schema.sql` | Schéma SQLite, mêmes entités |
| `connectors/postgres-cdc-connector.json` | `atlasflow/cdc.py` (`connector_config`) | Connecteur décrit en Python |
| Réplication logique PostgreSQL | 21 triggers SQLite + `cdc_outbox` | Capture dans la même transaction |
| Apache Kafka | Topic logique + `bronze_cdc_events` | Partition = CRC32(table) % 3, offset = outbox_id |
| Kafka Connect / Debezium | `cdc.relay()` | Enveloppes JSON au format Debezium |

### 2.3 Couches Bronze / Silver / Gold

| Fichier d'origine | Remplacement | Commentaire |
|---|---|---|
| `sql/bronze/bootstrap_bronze_tables.sql.template` | `atlasflow/schema.sql` | Table `bronze_cdc_events` |
| `sql/bronze/01_cdc_to_bronze.sql.template` | `atlasflow/cdc.py`, `atlasflow/bronze.py` | Relais outbox → Bronze |
| `sql/silver/bootstrap_silver_tables.sql.template` | `atlasflow/schema.sql` | Table `silver_cdc_changes` |
| `sql/silver/01_cdc_to_silver.sql.template` | `atlasflow/silver.py` | Normalisation des 7 formes |
| `sql/gold/bootstrap_gold_tables.sql.template` | `atlasflow/schema.sql` | Table `gold_shipment_control_tower` |
| `sql/gold/stream_shipment_control_tower.sql.template` | `atlasflow/gold.py` | Risque, jointures, upsert |
| Iceberg / Trino | SQLite | Lakehouse local remplacé par un fichier |

### 2.4 Générateur et scripts

| Fichier d'origine | Remplacement | Commande |
|---|---|---|
| `generators/generate_logistics_data.py` | `atlasflow/generator.py` | `generate baseline` / `generate fault-bundle` |
| `scripts/prepare-local-env.ps1` | `atlasflow/cli.py` (`init`) | `python atlasflow.py init` |
| `scripts/create-connect-topics.ps1` | `atlasflow/cdc.py` | `init` / `status` |
| `scripts/setup-cdc-publications.ps1` | `atlasflow/cdc.py` | `init` / `verify` |
| `scripts/register-debezium-connectors.ps1` | `atlasflow/cdc.py` (`register_connector`) | `init` / `verify` |
| `scripts/submit-streaming-stage.ps1` | `atlasflow/pipeline.py` | `run --stage bronze|silver|gold` |
| `scripts/start-gold-stream.ps1` | `atlasflow/pipeline.py` | `run --stage gold --watch` |
| `scripts/wait-for-cdc-snapshot.py` | `atlasflow/pipeline.py` | `wait --table ... --minimum ...` |
| `scripts/wait-for-demo-events.py` | `atlasflow/pipeline.py` | `wait --demo` |
| `scripts/smoke-test-atlasflow.py` | `atlasflow/verify.py` | `verify` |
| `scripts/check-atlasflow-static.py` | `tests/` + `selftest` | `python atlasflow.py selftest` |
| `scripts/verify-atlasflow.ps1` | `atlasflow/verify.py` | `verify` |
| `scripts/run-trino-query-pack.py` | `atlasflow/report.py`, `atlasflow/cli.py` (`export`, `status`) | Requêtes remplacées par l'API et l'export |

### 2.5 Documentation

| Fichier d'origine | Remplacement |
|---|---|
| `README.md` | `README.md` (français), `README.en.md` (anglais) |
| `MANUAL-RUNBOOK.md` | `docs/RUNBOOK.md` |
| `requirements.txt` | `requirements.txt` (aucune dépendance) + `pyproject.toml` |

---

## 3. Ce qui a été conservé à l'identique

| Contrat | Original | Python Edition |
|---|---|---|
| Tables métier | 7 | 7 |
| Lignes du snapshot | 34 | 34 |
| Topic | `atlasflow.cdc.v1` | `atlasflow.cdc.v1` |
| Partitions | 3 | 3 |
| Enveloppe CDC | Debezium (`before`, `after`, `source`, `op`, `ts_ms`) | Identique |
| Couches | Bronze, Silver, Gold | Bronze, Silver, Gold |
| Grain Gold | 1 ligne / `shipment_id` | 1 ligne / `shipment_id` |
| Upsert | Sink keyed Flink | `ON CONFLICT(shipment_id) DO UPDATE` |
| Risque priorité 1 | `delayed` / `exception` → HIGH | Identique |
| Risque priorité 2 | tracking exception → HIGH | Identique |
| Risque priorité 3 | disruption active → HIGH | Identique |
| Risque priorité 4 | stock insuffisant → HIGH | Identique |
| Risque priorité 5 | `delivered` → LOW | Identique |
| Risque priorité 6 | tracking delay → MEDIUM | Identique |
| Risque priorité 7 | aucun signal → WATCH | Identique |
| Scénario incident | `SHP-008` | `SHP-008` |
| Idempotence | Kafka/offset | `UNIQUE(outbox_id)`, `UNIQUE(bronze_id)`, `refresh_id` |

---

## 4. Ce qui a été remplacé

| Original | Remplacé par | Conséquence |
|---|---|---|
| PostgreSQL | SQLite | Pas de serveur à installer ; SQL proche |
| Réplication logique | Triggers SQLite | Capture applicative, transactionnelle |
| Debezium | `cdc.py` | Format d'enveloppe compatible |
| Kafka | Tables Bronze + partition logique | Pas de broker, pas de rétention distribuée |
| Flink SQL | Python | Traitement synchrone par lots |
| Iceberg | SQLite | Pas de fichiers Parquet ni d'historique de snapshots |
| Trino | SQLite + API | Pas de requêtes fédérées |
| Superset | Dashboard HTML | Pas de builder de graphiques |
| Prometheus | `/metrics` | Pas de scrape ni de rétention |
| Grafana | `/observability` | Pas d'alerting |
| Blackbox exporter | `/api/health` | Sonde HTTP simple |

---

## 5. Ce qui n'a pas été migré

Ces éléments n'ont pas d'équivalent direct, car ils dépendent de l'infrastructure :

- la haute disponibilité Kafka / PostgreSQL ;
- les connecteurs Kafka Connect et la gestion des offsets distribués ;
- les snapshots Iceberg et le time travel ;
- les requêtes fédérées Trino ;
- les tableaux de bord Grafana éditables ;
- les alertes Prometheus (les seuils restent visibles, mais aucun moteur ne les évalue) ;
- l'authentification Superset.

Ils ne sont pas nécessaires au cas métier local ni aux contrôles `verify`.

---

## 6. Procédure de migration d'une installation existante

1. **Sauvegarder** l'ancienne base PostgreSQL si elle contient des données à conserver.
2. **Exporter** les 7 tables au format CSV ou JSON.
3. **Initialiser** la nouvelle base :

   ```powershell
   python atlasflow.py init
   ```

4. **Importer** les données dans les tables SQLite correspondantes, en respectant les clés
   primaires et les contraintes de `schema.sql`.
5. **Laisser les triggers faire leur travail** : chaque insertion produit un événement CDC.
6. **Exécuter le pipeline** :

   ```powershell
   python atlasflow.py run --stage all
   ```

7. **Valider** :

   ```powershell
   python atlasflow.py verify
   python atlasflow.py selftest
   ```

8. **Comparer** les KPI Gold avec l'ancien dashboard Superset.

Pour une démonstration, il est plus simple de repartir du seed fourni :

```powershell
python atlasflow.py demo --reset --yes
```

---

## 7. Validation de la migration

La migration est considérée comme complète lorsque :

- `python atlasflow.py selftest` passe les 8 tests ;
- `python atlasflow.py verify` affiche `19 checks, 0 failure(s)` ;
- le dashboard répond sur `/` sans page blanche ;
- `/api/health` renvoie `"ok": true` ;
- `/metrics` expose les 13 métriques ;
- le fault bundle rend `SHP-008` HIGH de façon idempotente.

Commandes :

```powershell
python atlasflow.py selftest
python atlasflow.py verify
python atlasflow.py demo --reset --yes
python atlasflow.py status
```

---

## 8. Retour arrière

La version Python n'écrit jamais dans l'installation d'origine. Pour revenir en arrière :

1. arrêter le serveur Python ;
2. relancer la stack Docker d'origine avec `docker compose up -d` ;
3. utiliser la base PostgreSQL sauvegardée.

Aucun fichier du dépôt d'origine n'est modifié par la version Python.

---

## 9. Résumé

| Aspect | Avant | Après |
|---|---|---|
| Services | ~18 conteneurs | 1 processus Python |
| Installation | Docker Desktop + images | Python 3.10+ |
| Base | PostgreSQL | SQLite |
| CDC | Debezium + Kafka | Triggers + outbox |
| Traitement | Flink SQL | Python |
| Dashboard | Superset | HTML serveur |
| Métriques | Prometheus + Grafana | `/metrics` + `/observability` |
| Démarrage | minutes | secondes |
| Page blanche | possible | état vide explicite garanti |
