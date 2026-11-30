# Architecture AtlasFlow 2.0

## 1. Objectif

AtlasFlow 2.0 est une plateforme logistique qui combine :

1. **Data Engineering** : ingestion CDC, streaming, Lakehouse Bronze/Silver/Gold.
2. **MLOps** : génération d'historique, entraînement, évaluation, registry, serving.
3. **Analytics** : dashboard décisionnel, BI, métriques d'observabilité.

Le projet possède **deux chemins d'exécution** qui partagent le même code métier et le même CLI.

| Chemin | Usage | Technologies |
|---|---|---|
| **Local déterministe** | démonstration, tests, développement rapide | Python, SQLite, triggers CDC, dashboard `http.server` |
| **Docker Compose** | stack cible complète | PostgreSQL, Debezium, Kafka, Flink, Iceberg, RustFS, Trino, Superset, MLflow, Airflow, FastAPI, Prometheus, Grafana |

Le chemin local n'est pas une maquette : il exécute réellement Bronze → Silver → Gold, le scoring ML,
l'API et les tests. Le chemin Docker matérialise l'infrastructure de production.

## 2. Vue d'ensemble

```mermaid
flowchart TB
    subgraph Source
        PG[(PostgreSQL)]
        GEN[Générateur Python]
    end

    subgraph CDC
        DBZ[Debezium]
        KAFKA[(Kafka)]
    end

    subgraph Lakehouse
        FLINK[Flink SQL]
        B[(Bronze)]
        S[(Silver)]
        G[(Gold)]
        S3[(RustFS S3)]
        REST[Iceberg REST Catalog]
    end

    subgraph ML
        HIST[Delivery history]
        FEAT[Feature engineering]
        TRAIN[scikit-learn]
        MLF[MLflow]
        REG[Registry champion]
        API[FastAPI]
        AF[Airflow]
    end

    subgraph Analytics
        TRINO[Trino]
        SUP[Superset]
        DASH[Dashboard]
        PROM[Prometheus]
        GRAF[Grafana]
    end

    GEN --> PG
    PG --> DBZ --> KAFKA --> FLINK
    FLINK --> B --> S --> G
    B & S & G --> S3
    REST --- S3
    G --> HIST --> FEAT --> TRAIN --> MLF --> REG --> API
    AF --> HIST
    AF --> TRAIN
    API --> G
    G --> TRINO --> SUP
    G --> DASH
    API --> DASH
    API --> PROM --> GRAF
```

## 3. Flux de données

### 3.1 Ingestion

- Le générateur écrit dans les tables opérationnelles.
- En Docker, PostgreSQL est la source et Debezium publie les changements dans Kafka
  (`atlasflow.public.<table>`).
- En local, 21 triggers SQLite écrivent dans `cdc_outbox`, puis `cdc.relay()` produit les mêmes
  enveloppes Debezium dans `bronze_cdc_events`.

### 3.2 Lakehouse

| Couche | Contenu | Transformation |
|---|---|---|
| **Bronze** | Enveloppes CDC brutes, métadonnées Kafka | aucune interprétation métier |
| **Silver** | État courant normalisé par entité | déduplication, typage, dernier événement |
| **Gold** | Une ligne par expédition | jointures, règles de risque, raison principale |

Les templates SQL sont dans `sql/bronze`, `sql/silver`, `sql/gold`, `sql/ml`. Ils ne sont pas cachés
dans du Python : `src/atlasflow/streaming/flink_sql.py` les charge et remplace uniquement les
variables de déploiement (`${KAFKA_BOOTSTRAP}`, `${WAREHOUSE}`).

### 3.3 ML

```text
Gold + historique synthétique
  -> dataset 5 000 lignes (70 / 15 / 15 temporel)
  -> validation Pandera
  -> features sans actual_delivery_at
  -> LogisticRegression / RandomForest / XGBoost
  -> MLflow Tracking (params, metrics, artefacts)
  -> sélection sur ROC-AUC validation
  -> évaluation sur test futur
  -> MLflow Registry + alias champion
  -> FastAPI /predict et scoring Gold
  -> ml_delay_predictions
  -> dashboard + API + Prometheus
```

### 3.4 Analytics

- Le dashboard local lit Gold et `ml_delay_predictions` sans importer scikit-learn.
- En Docker, Trino interroge Iceberg et Superset consomme Trino.
- Prometheus scrape `/metrics` de l'API et du dashboard ; Grafana affiche l'état du modèle.

## 4. Séparation des responsabilités

| Composant | Responsabilité | Ne fait pas |
|---|---|---|
| Kafka | transport d'événements | aucune transformation métier |
| Flink | transformations continues Bronze/Silver/Gold | pas d'ordonnancement batch |
| Airflow | workflow batch planifié | pas de streaming |
| MLflow | expériences, artefacts, versions | pas de calcul de features |
| FastAPI | serving et validation du contrat | pas d'entraînement |
| SQLite local | démonstration exécutable | pas de haute disponibilité |
| Dashboard | lecture et restitution | pas d'écriture métier |

## 5. Décisions d'architecture

### 5.1 Pourquoi SQLite en local ?

SQLite permet d'exécuter la démonstration, les 16 tests et le pipeline ML **sans Docker**. Le
comportement métier (CDC, Bronze/Silver/Gold, règles, ML) reste identique. Cela évite les pages
blanches et les jobs Flink bloqués en démonstration locale.

### 5.2 Pourquoi un générateur synthétique ?

Le jeu opérationnel contient 8 expéditions, insuffisant pour entraîner un modèle. Le générateur
produit 5 000 parcours cohérents (dates, transporteurs, stock, perturbations) et un taux de retard
d'environ 34 %. Les labels sont dérivés des dates, jamais l'inverse.

### 5.3 Pourquoi un split temporel ?

Un split aléatoire mélangerait passé et futur. Le split est effectué sur `promised_delivery_at` :
train = 3 500, validation = 750, test = 750. Le test représente une période future.

### 5.4 Pourquoi Logistic Regression gagne ?

Sur ces données tabulaires synthétiques, la relation est majoritairement logistique et
interprétable. Random Forest et XGBoost sont comparés à chaque entraînement ; le meilleur ROC-AUC
de validation est promu. Le choix n'est pas codé en dur.

### 5.5 Pourquoi l'alias `champion` ?

Le registry MLflow versionne chaque modèle. L'alias `champion` permet au serving de charger
`models:/atlasflow_delay_predictor@champion` sans connaître le numéro de version. Une promotion ou
un rollback ne change qu'un alias.

## 6. Modes de défaillance et réponses

| Panne | Détection | Réponse |
|---|---|---|
| Modèle absent | `/health` renvoie `model_loaded=false`, dashboard « Aucune prédiction » | `ml train` puis `ml score` |
| Dataset invalide | Pandera échoue | bloquer l'entraînement, corriger le générateur |
| API indisponible | healthcheck Docker / Prometheus | redémarrer le service, vérifier MLflow |
| Kafka indisponible | healthcheck Kafka | redémarrer, vérifier les listeners |
| Dépendance cyclique Airflow | UI Airflow | vérifier le DAG, les imports |
| Base locale corrompue | erreurs SQLite | `python atlasflow.py reset --yes` |

## 7. Extensions prévues

- **Evidently** : drift des features et des prédictions.
- **Great Expectations** : contrôles SQL sur les tables Gold.
- **GitHub Actions** : lint, tests, build des images.
- **Kubernetes** : hors périmètre tant que Docker Compose suffit.
