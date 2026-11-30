# 🚚 AtlasFlow — Python Edition

**Tour de contrôle logistique temps réel, réécrite intégralement en Python.**

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![SQLite](https://img.shields.io/badge/SQLite-003B57?logo=sqlite&logoColor=white)
![No dependencies](https://img.shields.io/badge/d%C3%A9pendances-0-22c55e)
![Tests](https://img.shields.io/badge/tests-8%2F8-22c55e)
![License](https://img.shields.io/badge/license-MIT-blue)

> Ce projet est la conversion Python du dépôt **AtlasFlow — Real-Time Logistics Control Tower**
> (PostgreSQL + Debezium + Kafka + Flink + Iceberg + Trino + Superset + Prometheus + Grafana).
> Le comportement métier est conservé, mais toute l'infrastructure est remplacée par du code
> Python et SQLite. **Aucun Docker, aucun conteneur, aucune page blanche.**

---

## 1. Pourquoi cette version ?

Le projet d'origine démarrait une quinzaine de conteneurs. Selon la machine, Superset pouvait
afficher une page blanche, les jobs Flink restaient en `INITIALIZING`, et le pipeline était
difficile à démontrer sans Docker Desktop.

Cette édition reprend **le même cas métier et les mêmes couches Bronze → Silver → Gold**, mais :

- tout s'exécute avec **Python 3.10+ et la bibliothèque standard** ;
- la base opérationnelle est **SQLite** ;
- la capture CDC est faite par **21 triggers SQLite** qui écrivent dans une outbox ;
- le flux est **synchrone et déterministe** (facile à tester) ;
- le dashboard est **rendu côté serveur** : il y a toujours du HTML, même sans données ;
- un seul processus sert l'application : `python atlasflow.py serve`.

---

## 2. Ce qui a été converti

| Fichier / technologie d'origine | Remplacement Python |
|---|---|
| `compose.yaml` (18 services Docker) | `atlasflow/config.py` + `python atlasflow.py serve` |
| PostgreSQL `atlasflow_ops` + `10-atlasflow-schema.sql` | `atlasflow/schema.sql` + SQLite |
| `connectors/postgres-cdc-connector.json` | `atlasflow/cdc.py` (`connector_config()`) |
| Debezium / réplication logique | Triggers SQLite + table `cdc_outbox` |
| Apache Kafka / topic `atlasflow.cdc.v1` | Sujet logique + partitions calculées dans `cdc.py` |
| `sql/bronze/01_cdc_to_bronze.sql.template` | `atlasflow/bronze.py` + `cdc.relay()` |
| `sql/silver/01_cdc_to_silver.sql.template` | `atlasflow/silver.py` |
| `sql/gold/stream_shipment_control_tower.sql.template` | `atlasflow/gold.py` |
| Flink SQL / Iceberg / Trino | SQLite + Python (Bronze/Silver/Gold) |
| Apache Superset | `atlasflow/templates.py` + `atlasflow/web.py` |
| Prometheus / Grafana / Kafka UI | `/metrics` + page `/observability` |
| `generators/generate_logistics_data.py` | `atlasflow/generator.py` |
| `scripts/*.ps1` | `atlasflow/cli.py` (commandes `init`, `run`, `wait`, `verify`…) |
| `scripts/*.py` | `atlasflow/verify.py`, `atlasflow/report.py`, CLI |
| `.env.example` | `.env.example` (facultatif) + `config.py` |
| GitHub Actions de validation statique | `tests/` + `python atlasflow.py selftest` |

Le tableau complet, fichier par fichier, se trouve dans [`docs/MIGRATION.md`](docs/MIGRATION.md).

---

## 3. Architecture

```mermaid
flowchart LR
    G["Générateur Python"] --> O[("SQLite<br/>7 tables métier")]
    O -->|"21 triggers"| X[("cdc_outbox")]
    X -->|"cdc.relay()"| B[("Bronze<br/>enveloppes Debezium")]
    B -->|"silver.normalize()"| S[("Silver<br/>historique normalisé")]
    S -->|"gold.project()"| D[("Gold<br/>1 ligne / expédition")]
    D --> W["Dashboard Python<br/>http.server"]
    D --> M["/metrics<br/>Prometheus"]
    D --> A["/api/*<br/>JSON"]
```

### Les trois couches

| Couche | Table SQLite | Rôle |
|---|---|---|
| **Bronze** | `bronze_cdc_events` | Enveloppes CDC brutes, métadonnées type Kafka |
| **Silver** | `silver_cdc_changes` | Historique append-only normalisé, 7 tables source |
| **Gold** | `gold_shipment_control_tower` | État courant, une ligne par expédition, risque calculé |

Comme dans le projet d'origine, il n'y a **pas** huit tables Silver intermédiaires :
Gold reconstruit l'état courant à partir de l'historique Silver, puis fait un **upsert par
`shipment_id`**.

---

## 4. Démarrage rapide

### Prérequis

- Python 3.10 ou plus récent (testé avec Python 3.11.5)
- Aucun package à installer
- Windows, macOS ou Linux

### Démo complète

```powershell
cd C:\Users\chaim\Projects\AtlasFlow-Python
python atlasflow.py demo
python atlasflow.py serve
```

Puis ouvrir **http://127.0.0.1:8000**.

La commande `demo` :

1. crée la base SQLite et les triggers CDC ;
2. charge les 34 lignes du snapshot initial (6 clients, 8 commandes, 8 stocks, 4 transporteurs, 8 expéditions) ;
3. exécute Bronze → Silver → Gold ;
4. génère 12 événements de tracking baseline ;
5. rejoue le scénario incident `SHP-008` (retard + exception + disruption portuaire) ;
6. écrit `reports/control_tower_report.md`.

### Tout en une commande

```powershell
python atlasflow.py demo --reset --yes --serve
```

`--reset` supprime la base locale, `--serve` ouvre le dashboard à la fin.

### Sans naviguer dans le terminal

Le dashboard contient trois boutons qui exécutent les scénarios directement :

- **Actualiser le pipeline** : rejoue Bronze → Silver → Gold ;
- **Baseline +4** : génère 4 événements de tracking ;
- **Scénario incident** : rejoue le retard `SHP-008` et la disruption.

---

## 5. Commandes

| Commande | Équivalent d'origine | Description |
|---|---|---|
| `python atlasflow.py init` | `prepare-local-env.ps1` | Crée la base, les triggers, le seed et le Gold |
| `python atlasflow.py demo` | runbook complet | Démo de bout en bout + rapport |
| `python atlasflow.py serve` | Superset / Trino | Dashboard + API sur `127.0.0.1:8000` |
| `python atlasflow.py generate baseline --count 12 --seed 7` | générateur | Événements de tracking normaux |
| `python atlasflow.py generate fault-bundle` | générateur | Incident `SHP-008` rejouable |
| `python atlasflow.py generate baseline --continuous --count 4 --interval-seconds 30` | mode continu | Génération périodique |
| `python atlasflow.py run --stage all` | Flink Bronze/Silver/Gold | Exécute les trois couches |
| `python atlasflow.py run --stage gold --watch` | `start-gold-stream.ps1` | Rafraîchit Gold en boucle |
| `python atlasflow.py status` | smoke test | Compteurs, risque, derniers runs |
| `python atlasflow.py wait --table atlasflow.bronze.cdc_events --minimum 34` | `wait-for-cdc-snapshot.py` | Attend un seuil de lignes |
| `python atlasflow.py wait --demo` | `wait-for-demo-events.py` | Attend les événements `SHP-008` |
| `python atlasflow.py verify` | `smoke-test-atlasflow.py` | 19 contrôles de santé |
| `python atlasflow.py report` | — | Rapport Markdown |
| `python atlasflow.py export --format csv` | — | Export Gold CSV/JSON |
| `python atlasflow.py selftest` | `check-atlasflow-static.py` | Lance les tests unitaires |
| `python atlasflow.py reset --yes` | `docker compose down -v` | Supprime la base locale |

---

## 6. Scénarios de données

### Baseline

Génère des événements de tracking cohérents avec l'état de l'expédition :

- une expédition livrée reste livrée ;
- une expédition en retard continue à signaler un retard ;
- une expédition avec rupture de stock ne reçoit pas d'événement `delivered` ;
- `SHP-008` reste non terminale pour que le scénario incident soit rejouable.

```powershell
python atlasflow.py generate baseline --count 12 --seed 7
```

### Fault bundle

```powershell
python atlasflow.py generate fault-bundle
```

Effets :

- `SHP-008` passe à `delayed` ;
- un événement `exception` est ajouté à Port of Rotterdam avec 180 minutes de retard ;
- une disruption `port_congestion` active est créée avec un identifiant stable ;
- les doublons éventuels sont désactivés, donc le scénario est **idempotent**.

---

## 7. Règles de risque Gold

La priorité est exactement celle du SQL Flink d'origine :

| Priorité | Condition | Risque |
|---:|---|---|
| 1 | Statut expédition `delayed` ou `exception` | **HIGH** |
| 2 | Dernier tracking `exception`, `customs_hold` ou `delivery_attempt_failed` | **HIGH** |
| 3 | Au moins une disruption active liée | **HIGH** |
| 4 | Stock disponible < quantité commandée | **HIGH** |
| 5 | Statut `delivered` | **LOW** |
| 6 | Dernier tracking `delay` / `delayed` | **MEDIUM** |
| 7 | Aucun signal | **WATCH** |

`primary_risk_reason` explique la **première** condition qui s'applique.

---

## 8. Dashboard

Ouvrir `http://127.0.0.1:8000`.

Le dashboard affiche :

- 4 indicateurs : expéditions, risque élevé, ruptures, liens disruptions ;
- un donut de répartition du risque ;
- la santé du pipeline (outbox, Bronze, Silver, Gold, triggers) ;
- une file d'attention filtrable par risque, transporteur et région ;
- le risque élevé par transporteur ;
- les ruptures par région d'entrepôt ;
- les derniers événements CDC ;
- des boutons pour générer des données et actualiser le pipeline.

Il se rafraîchit automatiquement toutes les 15 secondes. **S'il n'y a pas de données, il affiche
un état vide explicite avec les commandes à lancer — jamais une page blanche.**

### Pages

| URL | Contenu |
|---|---|
| `/` | Dashboard |
| `/observability` | Connecteur, partitions, journal des runs, configuration |
| `/docs` | Endpoints API + commandes |
| `/metrics` | Métriques Prometheus |
| `/api/summary` | KPI JSON |
| `/api/shipments?risk=HIGH` | Expéditions filtrées |
| `/api/events?limit=20` | Derniers événements CDC |
| `/export/shipments.csv` | Export CSV |

---

## 9. Structure du projet

```text
AtlasFlow-Python/
├── atlasflow.py                  # lanceur : python atlasflow.py ...
├── pyproject.toml
├── requirements.txt             # aucune dépendance
├── README.md
├── README.en.md
├── .env.example
├── data/                        # base SQLite générée
├── reports/                     # rapports Markdown générés
├── atlasflow/
│   ├── config.py                # configuration (remplace compose/.env)
│   ├── schema.sql               # 7 tables + Bronze + Silver + Gold
│   ├── seed.py                  # snapshot initial
│   ├── cdc.py                   # triggers + outbox + enveloppes Debezium
│   ├── bronze.py                # couche Bronze
│   ├── silver.py                # normalisation
│   ├── gold.py                  # risque + upsert
│   ├── pipeline.py              # orchestration + journal
│   ├── generator.py             # baseline + fault bundle
│   ├── metrics.py               # Prometheus
│   ├── templates.py             # HTML/CSS du dashboard
│   ├── web.py                   # serveur HTTP + API
│   ├── verify.py                # contrôles de santé
│   ├── report.py                # rapport Markdown
│   └── cli.py                   # interface en ligne de commande
├── docs/
│   ├── README.md
│   ├── ARCHITECTURE.md
│   ├── RUNBOOK.md
│   ├── DATA-MODEL.md
│   ├── API.md
│   ├── MIGRATION.md
│   └── TROUBLESHOOTING.md
├── .github/
│   └── workflows/
│       └── python-ci.yml
└── tests/
    └── test_pipeline.py
```

---

## 10. Tests et validation

```powershell
python atlasflow.py selftest
python atlasflow.py verify
```

La suite couvre :

- le snapshot initial de 34 événements ;
- la création des 21 triggers ;
- la normalisation Silver ;
- la projection Gold et l'unicité par expédition ;
- les 7 niveaux de priorité du risque ;
- l'idempotence du pipeline ;
- l'idempotence du fault bundle ;
- le rendu du dashboard et le rapport ;
- les contrats de `verify`.

Résultat attendu :

```text
Ran 8 tests in 0.4s
OK
Summary: 19 checks, 0 failure(s)
```

---

## 11. Dépannage rapide

| Symptôme | Solution |
|---|---|
| Le port 8000 est occupé | `python atlasflow.py serve --port 8001` |
| Base incohérente après une modification | `python atlasflow.py reset --yes` puis `python atlasflow.py demo` |
| Dashboard vide | `python atlasflow.py demo` puis actualiser |
| Le risque n'évolue pas | `python atlasflow.py run --stage all` |
| `database is locked` | Fermer les autres processus qui utilisent `data/atlasflow.db` |
| Accents mal affichés dans le terminal Windows | Utiliser Windows Terminal ou `chcp 65001` |

Plus de détails : [`docs/TROUBLESHOOTING.md`](docs/TROUBLESHOOTING.md).

---

## 12. Différences assumées avec l'original

- **Pas de vrai cluster Kafka/Flink** : le comportement est simulé de façon déterministe.
- **Pas de Parquet/Iceberg** : SQLite remplace le lakehouse pour rester local et instantané.
- **Pas de Superset** : le dashboard Python est autonome et ne dépend d'aucun serveur externe.
- **CDC applicatif** : les triggers SQLite capturent les écritures dans la même transaction.
- **Le vocabulaire est conservé** : Bronze, Silver, Gold, CDC, topic, partition, offset, connecteur.

---

## 13. Crédits

Projet original : **AtlasFlow — Real-Time Logistics Control Tower** par
[Jaya Chandra Kadiveti](https://github.com/Jay61616).

Réimplémentation Python : édition AtlasFlow Python, 2026.

Licence : [MIT](LICENSE).
