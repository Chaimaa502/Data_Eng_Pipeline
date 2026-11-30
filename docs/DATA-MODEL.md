# Modèle de données

La base SQLite `data/atlasflow.db` contient trois familles de tables :

1. **les tables métier** (7 tables, équivalent de `atlasflow_ops` sous PostgreSQL) ;
2. **les tables de pipeline** (outbox, Bronze, Silver, Gold) ;
3. **les tables de supervision** (`pipeline_state`, `pipeline_runs`).

Toutes les dates sont stockées en texte ISO 8601 UTC, par exemple
`2026-11-30T09:42:11.123Z`. Les booléens sont des entiers `0` / `1`.

---

## 1. Tables métier

### `customers` — 6 lignes au chargement

| Colonne | Type | Contraintes |
|---|---|---|
| `customer_id` | TEXT | clé primaire |
| `customer_name` | TEXT | NOT NULL |
| `customer_segment` | TEXT | NOT NULL (`enterprise`, `mid_market`, `small_business`) |
| `country_code` | TEXT | NOT NULL |
| `created_at` | TEXT | défaut horodatage UTC |
| `updated_at` | TEXT | défaut horodatage UTC |

### `orders` — 8 lignes au chargement

| Colonne | Type | Contraintes |
|---|---|---|
| `order_id` | TEXT | clé primaire |
| `external_order_ref` | TEXT | NOT NULL, UNIQUE |
| `customer_id` | TEXT | NOT NULL, FK → `customers` |
| `status` | TEXT | NOT NULL |
| `product_sku` | TEXT | NOT NULL |
| `quantity` | INTEGER | NOT NULL, `> 0` |
| `order_value` | REAL | NOT NULL, `>= 0` |
| `currency` | TEXT | NOT NULL |
| `order_created_at` | TEXT | NOT NULL |
| `promised_delivery_at` | TEXT | NOT NULL |
| `destination_country` | TEXT | NOT NULL |
| `updated_at` | TEXT | défaut horodatage UTC |

Index : `idx_orders_customer(customer_id)`.

### `inventory_balances` — 8 lignes au chargement

| Colonne | Type | Contraintes |
|---|---|---|
| `warehouse_id` | TEXT | clé primaire composite |
| `warehouse_name` | TEXT | NOT NULL |
| `region` | TEXT | NOT NULL |
| `product_sku` | TEXT | clé primaire composite |
| `on_hand_quantity` | INTEGER | NOT NULL, `>= 0` |
| `reserved_quantity` | INTEGER | NOT NULL, `>= 0` |
| `damaged_quantity` | INTEGER | NOT NULL, `>= 0` |
| `updated_at` | TEXT | défaut horodatage UTC |

Contrainte de table : `reserved_quantity + damaged_quantity <= on_hand_quantity`.

La clé logique utilisée par le CDC et Gold est `warehouse_id|product_sku`.

### `carriers` — 4 lignes au chargement

| Colonne | Type | Contraintes |
|---|---|---|
| `carrier_id` | TEXT | clé primaire |
| `carrier_name` | TEXT | NOT NULL |
| `service_level` | TEXT | NOT NULL |
| `home_region` | TEXT | NOT NULL |
| `active` | INTEGER | `0` / `1`, défaut `1` |
| `updated_at` | TEXT | défaut horodatage UTC |

### `shipments` — 8 lignes au chargement

| Colonne | Type | Contraintes |
|---|---|---|
| `shipment_id` | TEXT | clé primaire |
| `order_id` | TEXT | NOT NULL, FK → `orders` |
| `carrier_id` | TEXT | NOT NULL, FK → `carriers` |
| `origin_warehouse_id` | TEXT | NOT NULL |
| `status` | TEXT | NOT NULL |
| `planned_arrival_at` | TEXT | nullable |
| `actual_delivery_at` | TEXT | nullable |
| `source_version` | INTEGER | NOT NULL, `> 0`, défaut `1` |
| `updated_at` | TEXT | défaut horodatage UTC |

Index : `idx_shipments_order(order_id)`.

Statuts utilisés par le seed : `booked`, `planned`, `in_transit`, `delayed`, `delivered`.
Le risque reconnaît aussi `exception`.

### `tracking_events`

| Colonne | Type | Contraintes |
|---|---|---|
| `event_id` | TEXT | clé primaire |
| `shipment_id` | TEXT | NOT NULL, FK → `shipments` |
| `event_type` | TEXT | NOT NULL |
| `event_time` | TEXT | NOT NULL |
| `location` | TEXT | NOT NULL |
| `delay_minutes` | INTEGER | NOT NULL, défaut `0` |
| `source` | TEXT | NOT NULL, défaut `synthetic-generator` |

Index : `idx_tracking_shipment_time(shipment_id, event_time)`.

Types générés : `picked_up`, `in_transit`, `arrived_at_hub`, `out_for_delivery`, `delay`,
`exception`, `delivered`.

### `disruptions`

| Colonne | Type | Contraintes |
|---|---|---|
| `disruption_id` | TEXT | clé primaire |
| `shipment_id` | TEXT | FK → `shipments`, nullable |
| `disruption_type` | TEXT | NOT NULL |
| `severity` | TEXT | NOT NULL |
| `location` | TEXT | NOT NULL |
| `started_at` | TEXT | NOT NULL |
| `expected_delay_minutes` | INTEGER | NOT NULL, défaut `0` |
| `active` | INTEGER | `0` / `1`, défaut `1` |
| `description` | TEXT | NOT NULL |

Index : `idx_disruptions_shipment_active(shipment_id, active)`.

---

## 2. Capture CDC

### `cdc_outbox`

Écrite par les 21 triggers, dans la même transaction que la modification métier.

| Colonne | Type | Rôle |
|---|---|---|
| `outbox_id` | INTEGER | clé primaire auto-incrémentée, sert d'offset |
| `table_name` | TEXT | table source |
| `operation` | TEXT | `c`, `u` ou `d` |
| `row_key` | TEXT | clé logique de la ligne |
| `before_json` | TEXT | image avant (NULL pour `c`) |
| `after_json` | TEXT | image après (NULL pour `d`) |
| `captured_at` | TEXT | horodatage de capture |
| `topic` | TEXT | `atlasflow.cdc.v1` |
| `published_at` | TEXT | NULL tant que non relayé vers Bronze |

Index : `idx_cdc_outbox_pending(published_at, outbox_id)`.

Contrat : chaque modification d'une table métier produit exactement une ligne d'outbox.
L'écriture est atomique avec la modification métier.

---

## 3. Bronze

### `bronze_cdc_events`

Enveloppes brutes au format Debezium.

| Colonne | Type | Rôle |
|---|---|---|
| `bronze_id` | INTEGER | clé primaire |
| `outbox_id` | INTEGER | UNIQUE, garantit l'idempotence du relais |
| `kafka_key` | TEXT | clé de message (clé logique de la ligne) |
| `raw_payload` | TEXT | enveloppe JSON complète |
| `topic_name` | TEXT | topic logique |
| `partition_id` | INTEGER | `CRC32(table_name) % 3` |
| `offset_value` | INTEGER | égal à `outbox_id` |
| `kafka_timestamp` | TEXT | horodatage de capture |
| `ingested_at` | TEXT | horodatage d'ingestion |

Index : `idx_bronze_topic_offset(topic_name, partition_id, offset_value)`.

Forme de `raw_payload` :

```json
{
  "schema": {
    "type": "struct",
    "name": "atlasflow.public.shipments.Envelope",
    "optional": false
  },
  "payload": {
    "before": { "shipment_id": "SHP-008", "status": "in_transit" },
    "after":  { "shipment_id": "SHP-008", "status": "delayed" },
    "source": {
      "version": "2.7.0.Final",
      "connector": "sqlite",
      "name": "atlasflow",
      "db": "atlasflow_ops",
      "schema": "public",
      "table": "shipments",
      "ts_ms": 1764487331123
    },
    "op": "u",
    "ts_ms": 1764487331123
  }
}
```

Codes d'opération : `c` (create), `u` (update), `d` (delete). Silver accepte aussi `r`
(read/snapshot) par compatibilité Debezium, même si les triggers n'émettent que `c/u/d`.

---

## 4. Silver

### `silver_cdc_changes`

Historique append-only normalisé. Une ligne par événement Bronze.

| Groupe | Colonnes |
|---|---|
| Identité | `silver_id`, `bronze_id` (UNIQUE), `source_table`, `operation`, `entity_id`, `event_time` |
| Client | `customer_id`, `customer_name`, `customer_segment`, `customer_country` |
| Commande | `order_id`, `external_order_ref`, `order_customer_id`, `order_status`, `product_sku`, `order_quantity`, `order_value`, `currency`, `order_created_at`, `promised_delivery_at`, `destination_country` |
| Stock | `warehouse_id`, `warehouse_name`, `region`, `on_hand_quantity`, `reserved_quantity`, `damaged_quantity` |
| Transporteur | `carrier_id`, `carrier_name`, `service_level`, `home_region` |
| Expédition | `shipment_id`, `shipment_order_id`, `shipment_carrier_id`, `origin_warehouse_id`, `shipment_status`, `planned_arrival_at`, `actual_delivery_at` |
| Tracking | `tracking_event_id`, `tracking_shipment_id`, `tracking_event_type`, `tracking_event_time`, `tracking_location`, `tracking_delay_minutes` |
| Disruption | `disruption_id`, `disruption_shipment_id`, `disruption_type`, `disruption_severity`, `disruption_location`, `disruption_started_at`, `disruption_expected_delay_minutes`, `disruption_active` |
| Traçabilité | `quality_status`, `kafka_topic`, `kafka_partition`, `kafka_offset`, `raw_payload`, `ingested_at` |

Index :

- `idx_silver_entity(source_table, entity_id, event_time)` ;
- `idx_silver_tracking(tracking_shipment_id, event_time)`.

`quality_status` vaut `VALID` ou `INVALID`. Une ligne invalide est conservée pour audit mais
ignorée par Gold.

Règle de sélection de l'état courant :

```sql
ROW_NUMBER() OVER (
  PARTITION BY source_table, entity_id
  ORDER BY event_time DESC, silver_id DESC
) = 1
AND operation <> 'd'
```

La clé `entity_id` :

| Table | Clé |
|---|---|
| `customers` | `customer_id` |
| `orders` | `order_id` |
| `inventory_balances` | `warehouse_id|product_sku` |
| `carriers` | `carrier_id` |
| `shipments` | `shipment_id` |
| `tracking_events` | `event_id` |
| `disruptions` | `disruption_id` |

---

## 5. Gold

### `gold_shipment_control_tower`

Une ligne par expédition, upsert par `shipment_id`.

| Colonne | Origine |
|---|---|
| `shipment_id` | clé primaire |
| `order_id`, `external_order_ref` | commande liée |
| `customer_id`, `customer_name`, `customer_segment` | client de la commande |
| `shipment_status` | dernière version de l'expédition |
| `carrier_id`, `carrier_name` | transporteur |
| `origin_warehouse_id` | expédition |
| `warehouse_region` | stock correspondant |
| `destination_country` | commande |
| `product_sku`, `order_quantity` | commande |
| `available_to_promise` | `on_hand - reserved - damaged` |
| `latest_tracking_event_type/time/location` | dernier tracking courant |
| `tracking_delay_minutes` | dernier tracking courant |
| `active_disruption_count` | nombre de disruptions actives liées |
| `expected_disruption_delay_minutes` | retard maximal attendu |
| `inventory_shortage_flag` | `1` si stock < quantité commandée |
| `risk_level` | `HIGH`, `MEDIUM`, `WATCH`, `LOW` |
| `primary_risk_reason` | première règle de risque appliquée |
| `refreshed_at` | horodatage du run Gold |
| `refresh_id` | identifiant du run (nettoyage des lignes disparues) |

Index : `idx_gold_risk(risk_level)`, `idx_gold_carrier(carrier_name)`,
`idx_gold_region(warehouse_region)`.

### Règles de risque (priorité stricte)

| Ordre | Condition | Niveau |
|---:|---|---|
| 1 | `shipment_status` ∈ {`delayed`, `exception`} | HIGH |
| 2 | dernier tracking ∈ {`exception`, `customs_hold`, `delivery_attempt_failed`} | HIGH |
| 3 | au moins une disruption active | HIGH |
| 4 | disponible < quantité commandée | HIGH |
| 5 | `shipment_status = delivered` | LOW |
| 6 | dernier tracking ∈ {`delay`, `delayed`} | MEDIUM |
| 7 | aucun signal | WATCH |

`primary_risk_reason` contient le libellé de la première règle satisfaite.

### Jointures

- `shipments` → `orders` : **INNER JOIN** (une expédition sans commande n'apparaît pas) ;
- `orders` → `customers` : LEFT JOIN ;
- `shipments` → `carriers` : LEFT JOIN ;
- `(origin_warehouse_id, product_sku)` → stock : LEFT JOIN ;
- dernier tracking par `shipment_id` ;
- disruptions actives agrégées par `shipment_id`.

L'upsert utilise `INSERT ... ON CONFLICT(shipment_id) DO UPDATE`, puis supprime les lignes
dont `refresh_id` diffère du run courant. Cela reproduit un sink keyed avec propagation des
suppressions.

---

## 6. Supervision

### `pipeline_state`

| Colonne | Rôle |
|---|---|
| `key` | clé de configuration |
| `value` | valeur texte / JSON |
| `updated_at` | horodatage |

Clés utilisées : `connector_config`, `connector_status`, `topic`, `topic_partitions`.

### `pipeline_runs`

| Colonne | Rôle |
|---|---|
| `run_id` | clé primaire |
| `stage` | `bronze`, `silver`, `gold`, `full` |
| `started_at` | début |
| `finished_at` | fin |
| `rows_in` | lignes lues |
| `rows_out` | lignes écrites |
| `status` | `SUCCESS` ou `FAILED` |
| `message` | détail d'erreur éventuel |

Index : `idx_pipeline_runs_started(started_at DESC)`.

---

## 7. Snapshot initial

| Table | Lignes |
|---|---:|
| `customers` | 6 |
| `orders` | 8 |
| `inventory_balances` | 8 |
| `carriers` | 4 |
| `shipments` | 8 |
| **Total métier** | **34** |
| `tracking_events` | 0 |
| `disruptions` | 0 |

Les 34 insertions produisent 34 événements CDC, donc 34 lignes Bronze et 34 lignes Silver
après le premier passage du pipeline.

Après le seed, Gold contient 8 expéditions. Le scenario incident ajoute un tracking, une mise
à jour d'expédition et une disruption, sans créer de nouvelle expédition.

Après `python atlasflow.py demo` sur une base neuve, l'état Gold attendu est :

| Indicateur | Valeur |
|---|---:|
| Expéditions | 8 |
| HIGH | 6 |
| MEDIUM | 0 |
| WATCH | 1 |
| LOW | 1 |
| Ruptures de stock | 5 |
| Liens de disruption actifs | 1 |

---

## 8. Invariants vérifiés

- 7 tables métier présentes ;
- 21 triggers (`3 × 7`) ;
- un seul topic logique, 3 partitions ;
- `bronze_cdc_events.outbox_id` unique ;
- `silver_cdc_changes.bronze_id` unique ;
- `gold_shipment_control_tower.shipment_id` unique ;
- toute ligne Gold référence une expédition existante ;
- aucun événement CDC sans modification métier, et inversement.
