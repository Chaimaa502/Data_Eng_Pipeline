# Modèle de données AtlasFlow 2.0

## 1. Tables opérationnelles (source)

| Table | Clé | Rôle |
|---|---|---|
| `customers` | `customer_id` | Clients et pays de destination |
| `carriers` | `carrier_id` | Transporteurs et niveau de service |
| `warehouses` | `warehouse_id` | Entrepôts et régions |
| `orders` | `order_id` | Commandes, SKU, quantité, dates |
| `shipments` | `shipment_id` | Expéditions, statut, dates promises/réelles |
| `inventory` | `sku` | Stock disponible à la promesse |
| `tracking_events` | `event_id` | Événements de suivi et retards |
| `disruptions` | `disruption_id` | Perturbations actives et gravité |

En local, ces tables sont créées par `src/atlasflow/schema.sql`. En Docker, elles sont créées par
`infrastructure/docker/postgres/init.sql`.

## 2. Couche Bronze

### `bronze_cdc_events`

| Colonne | Type | Description |
|---|---|---|
| `event_id` | TEXT | Identifiant de l'événement |
| `source_table` | TEXT | Table d'origine |
| `operation` | TEXT | `c`, `u`, `d`, `r` |
| `entity_id` | TEXT | Clé de l'entité |
| `event_time` | TEXT | Horodatage de capture |
| `payload` | TEXT | Enveloppe Debezium JSON |
| `topic` | TEXT | Sujet logique |
| `partition_id` | INTEGER | Partition calculée |

Aucune règle métier n'est appliquée : la couche est rejouable.

## 3. Couche Silver

### `silver_cdc_changes`

Historique append-only normalisé : `change_id`, `source_table`, `operation`, `entity_id`,
`before_json`, `after_json`, `event_time`, `quality_status`, `topic`, `partition_id`.

Cette table alimente les reconstructions d'état et l'audit.

## 4. Couche Gold

### `gold_shipment_control_tower`

| Colonne | Rôle |
|---|---|
| `shipment_id` | Clé |
| `order_id`, `customer_name`, `carrier_name` | Contexte |
| `warehouse_region`, `destination_country` | Géographie |
| `shipment_status` | Statut courant |
| `tracking_delay_minutes` | Retard observé |
| `order_quantity`, `available_to_promise` | Pression stock |
| `inventory_shortage_flag` | `ATP < quantité` |
| `active_disruption_count` | Perturbations actives |
| `risk_level` | `HIGH`, `MEDIUM`, `WATCH`, `LOW` |
| `primary_risk_reason` | Explication de la règle |
| `refreshed_at` | Dernier calcul |

Règles appliquées :

```text
shipment_status = delayed          -> HIGH
inventory_shortage_flag = 1        -> HIGH
active_disruption_count > 0        -> MEDIUM
tracking_delay_minutes > 0         -> WATCH
sinon                              -> LOW
```

## 5. Tables ML

### `ml_delivery_history`

| Colonne | Type | Description |
|---|---|---|
| `shipment_id` | TEXT | `HIST-000001` |
| `order_id` | TEXT | Commande historique |
| `carrier_id`, `carrier_name` | TEXT | Transporteur |
| `service_level` | TEXT | express / premium / standard / economy |
| `destination_country` | TEXT | Code pays sur 2 lettres |
| `order_quantity` | INTEGER | Quantité commandée > 0 |
| `available_inventory` | INTEGER | Stock disponible >= 0 |
| `current_delay_minutes` | INTEGER | Retard déjà observé >= 0 |
| `active_disruption` | INTEGER | 0 / 1 |
| `disruption_severity` | TEXT | none / low / medium / high / critical |
| `shipment_status` | TEXT | booked / planned / in_transit / delayed / exception |
| `order_created_at` | TIMESTAMP | Création |
| `promised_delivery_at` | TIMESTAMP | Date promise |
| `actual_delivery_at` | TIMESTAMP | Date réelle (label uniquement) |
| `is_late` | INTEGER | `actual > promised` |
| `data_split` | TEXT | train / validation / test |
| `generated_at` | TEXT | Génération |

### `ml_delay_predictions`

| Colonne | Type | Description |
|---|---|---|
| `prediction_id` | INTEGER | Auto-increment |
| `shipment_id` | TEXT | Expédition scorée |
| `delay_probability` | REAL | Probabilité [0, 1] |
| `predicted_late` | INTEGER | 0 / 1 selon le seuil |
| `threshold` | REAL | Seuil du champion |
| `model_name` | TEXT | Algorithme |
| `model_version` | TEXT | Version MLflow |
| `run_id` | TEXT | Run MLflow |
| `features_json` | TEXT | Snapshot des features |
| `predicted_at` | TEXT | Horodatage |

## 6. Dictionnaire des features

| Feature | Type | Source | Justification |
|---|---|---|---|
| `carrier_id` | catégorielle | transporteur | qualité de service |
| `service_level` | catégorielle | transporteur | express vs economy |
| `destination_country` | catégorielle | commande | risque géographique |
| `shipment_status` | catégorielle | expédition | étape du parcours |
| `disruption_severity` | catégorielle | perturbation | gravité |
| `order_quantity` | numérique | commande | volume |
| `available_inventory` | numérique | stock | disponibilité |
| `current_delay_minutes` | numérique | suivi | retard déjà observé |
| `active_disruption` | binaire | perturbation | incident en cours |
| `inventory_ratio` | dérivée | stock / quantité | tension |
| `delay_ratio` | dérivée | retard / 60 | normalisation |
| `disruption_score` | dérivée | actif × gravité | intensité |
| `lead_time_days` | dérivée | promised - created | délai promis |
| `quantity_pressure` | dérivée | quantité / stock | pression |
| `is_weekend` | dérivée | date de création | effet calendaire |

### Interdictions explicites

- `actual_delivery_at` : **jamais** une feature (fuite du futur).
- `is_late` : **jamais** une feature (cible).
- `promised_delivery_at` : utilisée uniquement pour dériver `lead_time_days`, jamais comme date brute
  dans le modèle.

## 7. Split temporel

| Split | Lignes | Période |
|---|---|---|
| train | 3 500 (70 %) | passée |
| validation | 750 (15 %) | intermédiaire |
| test | 750 (15 %) | future |

Le tri est effectué sur `promised_delivery_at`, sans shuffle. Le test sert à l'évaluation finale et
au rapport, jamais à la sélection du modèle.

## 8. Contrôles Pandera

- unicité et non-nullité de `shipment_id` ;
- `order_quantity > 0`, `available_inventory >= 0`, `current_delay_minutes >= 0` ;
- `promised_delivery_at >= order_created_at` ;
- `actual_delivery_at >= order_created_at` ;
- `is_late == (actual_delivery_at > promised_delivery_at)` ;
- domaines fermés pour les variables catégorielles ;
- `data_split ∈ {train, validation, test}`.

La validation Gold vérifie les types, les valeurs de `risk_level` et la cohérence des compteurs.
