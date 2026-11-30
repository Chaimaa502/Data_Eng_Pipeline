# Architecture

## Objectif

Conserver le contrat métier et le vocabulaire du projet AtlasFlow d'origine — CDC, Bronze,
Silver, Gold, topic, partition, offset, upsert par `shipment_id` — tout en supprimant les
services d'infrastructure.

## Vue d'ensemble

```text
┌─────────────────────┐
│ Générateur Python   │
│ baseline / incident │
└──────────┬──────────┘
           │ INSERT / UPDATE
           ▼
┌─────────────────────┐     21 triggers      ┌─────────────────────┐
│ SQLite              │ ───────────────────► │ cdc_outbox          │
│ 7 tables métier     │  même transaction    │ before/after JSON   │
└─────────────────────┘                      └──────────┬──────────┘
                                                      │ cdc.relay()
                                                      ▼
                                           ┌─────────────────────┐
                                           │ Bronze              │
                                           │ bronze_cdc_events   │
                                           └──────────┬──────────┘
                                                      │ silver.normalize()
                                                      ▼
                                           ┌─────────────────────┐
                                           │ Silver              │
                                           │ silver_cdc_changes  │
                                           └──────────┬──────────┘
                                                      │ gold.project()
                                                      ▼
                                           ┌─────────────────────┐
                                           │ Gold                │
                                           │ shipment_control_   │
                                           │ tower               │
                                           └──────────┬──────────┘
                                                      │
                          ┌───────────────────────────┼───────────────────────────┐
                          ▼                           ▼                           ▼
                    Dashboard HTML              API JSON                    /metrics
```

## Composants

| Module | Responsabilité |
|---|---|
| `config.py` | Chemins, host/port, topic, partitions, variables d'environnement |
| `schema.sql` | Tables source, outbox, Bronze, Silver, Gold, journal |
| `seed.py` | Snapshot initial de 34 lignes |
| `cdc.py` | Triggers, outbox, enveloppes Debezium, partitions |
| `bronze.py` | Lecture/comptage des enveloppes brutes |
| `silver.py` | Normalisation des 7 formes de lignes |
| `gold.py` | Reconstruction de l'état courant + risque + upsert |
| `pipeline.py` | Orchestration, journal, attentes, statut |
| `generator.py` | Événements baseline et fault bundle |
| `web.py` | Serveur HTTP, routes, actions |
| `templates.py` | HTML/CSS, dashboard, observabilité, docs |
| `metrics.py` | Format texte Prometheus |
| `verify.py` | 19 contrôles de contrat |
| `report.py` | Rapport Markdown |
| `cli.py` | Interface terminal |

## Capture CDC

Chaque table opérationnelle possède trois triggers :

- `AFTER INSERT` → opération `c`, `before = NULL`, `after = NEW` ;
- `AFTER UPDATE` → opération `u`, `before = OLD`, `after = NEW` ;
- `AFTER DELETE` → opération `d`, `before = OLD`, `after = NULL`.

Les triggers utilisent `json_object()` pour construire les lignes. L'écriture métier et
l'événement CDC sont dans **la même transaction SQLite**, ce qui garantit qu'aucun changement
n'est perdu et qu'aucun événement n'existe sans changement.

`cdc.relay()` transforme chaque ligne de l'outbox en enveloppe :

```json
{
  "schema": {"type": "struct", "name": "atlasflow.public.shipments.Envelope"},
  "payload": {
    "before": {"shipment_id": "SHP-008", "status": "in_transit", "...": "..."},
    "after":  {"shipment_id": "SHP-008", "status": "delayed", "...": "..."},
    "source": {"db": "atlasflow_ops", "table": "shipments", "ts_ms": 1764...},
    "op": "u",
    "ts_ms": 1764...
  }
}
```

La partition est un CRC32 du nom de table modulo 3. L'offset est l'`outbox_id`. Le relay est
idempotent grâce à la contrainte `UNIQUE(outbox_id)` sur Bronze.

## Silver

`silver.normalize()` traite toutes les lignes Bronze qui n'ont pas encore de contrepartie
Silver. La validation reprend celle du SQL d'origine :

- l'enveloppe doit être un objet JSON ;
- `source.table` doit être l'une des 7 tables ;
- `op` doit être `c`, `r`, `u` ou `d` ;
- l'`entity_id` est dérivé de `after` puis `before` ;
- pour `inventory_balances`, la clé est `warehouse_id|product_sku`.

Les lignes invalides sont conservées avec `quality_status = 'INVALID'` et ignorées par Gold.

## Gold

Gold applique la fenêtre suivante :

```sql
ROW_NUMBER() OVER (
  PARTITION BY source_table, entity_id
  ORDER BY event_time DESC, silver_id DESC
)
```

puis conserve `row_rank = 1 AND operation <> 'd'`. C'est l'équivalent des vues temporaires
`latest_versions` et `current_rows` du projet Flink.

Les jointures sont faites en Python :

- `shipments` → `orders` (INNER JOIN, comme l'original) ;
- `orders` → `customers` (LEFT JOIN) ;
- `shipments` → `carriers` (LEFT JOIN) ;
- `shipments.origin_warehouse_id + orders.product_sku` → stock (LEFT JOIN) ;
- dernier tracking par `shipment_id` ;
- disruptions actives agrégées par `shipment_id`.

Le résultat est écrit avec `INSERT ... ON CONFLICT(shipment_id) DO UPDATE`, puis les lignes
dont le `refresh_id` n'est pas celui du run courant sont supprimées. Cela reproduit un sink
keyed avec upsert et propage les suppressions d'expéditions.

## Risque

La fonction `gold.classify()` est pure et testable. Elle applique exactement la priorité du
SQL d'origine. Voir le tableau du [README](../README.md#7-règles-de-risque-gold).

## Idempotence

| Opération | Mécanisme |
|---|---|
| Relay Bronze | `UNIQUE(outbox_id)` + mise à jour de `published_at` |
| Normalisation Silver | `UNIQUE(bronze_id)` + `INSERT OR IGNORE` |
| Projection Gold | Upsert par `shipment_id` + `refresh_id` |
| Fault bundle | Identifiant de disruption stable + désactivation des doublons |
| Pipeline complet | Relancer ne crée pas de doublons |

## Choix de conception

### Pourquoi SQLite ?

- zéro installation ;
- transactions ACID ;
- fonctions JSON et fenêtres SQL disponibles dans Python 3.10+ ;
- un fichier facile à sauvegarder ou supprimer.

### Pourquoi des triggers plutôt qu'un appel direct ?

Le générateur ne connaît pas la couche CDC. Il écrit dans les tables métier, comme le faisait
le générateur d'origine avec PostgreSQL. Les triggers capturent **toutes** les écritures,
y compris celles faites manuellement avec `sqlite3`, ce qui est plus proche de Debezium.

### Pourquoi un dashboard serveur ?

Le rendu HTML côté serveur supprime toute dépendance à un frontend, à un cache Superset ou à
un conteneur supplémentaire. Si la base est vide, la page affiche un état vide et les commandes
à lancer.

## Limites

- Ce n'est pas un cluster distribué : un seul processus, une seule base.
- Les partitions sont logiques, pas physiques.
- La latence est celle du cycle `run` (instantané en mode démo, toutes les 5 s en `--watch`).
- Le projet est pédagogique et local ; il n'est pas durci pour une exposition publique.

## Évolutions possibles

- Remplacer SQLite par DuckDB/PostgreSQL sans changer les contrats.
- Ajouter un vrai bus (Redis Streams, NATS) derrière `cdc.relay()`.
- Ajouter des tests de charge avec 100 000 événements.
- Exposer le dashboard derrière un reverse proxy authentifié.
