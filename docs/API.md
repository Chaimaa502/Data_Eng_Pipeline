# API HTTP

Le serveur `python atlasflow.py serve` expose à la fois le dashboard HTML, une API JSON, un
export CSV et des métriques Prometheus. Tout est servi par un unique processus
`http.server` sur `http://127.0.0.1:8000` par défaut.

- Encodage : UTF-8.
- Réponses JSON : `application/json; charset=utf-8`, indentées.
- En-tête `Cache-Control: no-store` sur toutes les réponses.
- Aucune authentification : l'application est prévue pour un usage local.

---

## 1. Résumé des routes

| Méthode | Chemin | Type | Description |
|---|---|---|---|
| GET | `/` | HTML | Dashboard principal |
| GET | `/observability` | HTML | Connecteur, partitions, journal, métriques |
| GET | `/docs` | HTML | Aide intégrée |
| GET | `/api/health` | JSON | Santé complète |
| GET | `/api/summary` | JSON | KPI et compteurs |
| GET | `/api/shipments` | JSON | Expéditions Gold filtrables |
| GET | `/api/events` | JSON | Derniers événements Silver |
| GET | `/api/pipeline` | JSON | Statut du pipeline + topic |
| GET | `/metrics` | Texte | Métriques Prometheus |
| GET | `/export/shipments.csv` | CSV | Export Gold |
| POST | `/actions/refresh` | 303 | Rejoue Bronze → Silver → Gold |
| POST | `/actions/baseline` | 303 | Génère 4 événements baseline |
| POST | `/actions/fault` | 303 | Rejoue l'incident `SHP-008` |
| GET | `/favicon.ico` | 204 | Icône vide |

Les routes inconnues renvoient une page HTML 404. Une erreur interne renvoie une page HTML
500 détaillée, jamais une page blanche.

---

## 2. `GET /api/health`

Vérification rapide de l'application et de la base.

```bash
curl http://127.0.0.1:8000/api/health
```

```json
{
  "ok": true,
  "app": "AtlasFlow",
  "edition": "Python Edition",
  "version": "2.0.0",
  "database": "C:\\Users\\chaim\\Projects\\AtlasFlow-Python\\data\\atlasflow.db",
  "gold": {
    "total_shipments": 8,
    "by_risk": { "HIGH": 6, "MEDIUM": 0, "WATCH": 1, "LOW": 1 },
    "high_risk": 6,
    "inventory_shortages": 5,
    "active_disruption_links": 1,
    "attention": 6
  },
  "pipeline": {
    "connector_status": "RUNNING",
    "pending_outbox": 0,
    "bronze_rows": 51,
    "silver_rows": 51,
    "gold_rows": 8,
    "trigger_count": 21,
    "last_gold_refresh": "2026-11-30T09:42:11.123Z"
  }
}
```

Les compteurs exacts varient selon les scénarios exécutés.

---

## 3. `GET /api/summary`

KPI Gold, répartition des risques et compteurs de couches.

```bash
curl http://127.0.0.1:8000/api/summary
```

```json
{
  "summary": {
    "total_shipments": 8,
    "by_risk": { "HIGH": 6, "MEDIUM": 0, "WATCH": 1, "LOW": 1 },
    "high_risk": 6,
    "inventory_shortages": 5,
    "active_disruption_links": 1,
    "attention": 6
  },
  "risk_levels": [
    { "level": "HIGH", "count": 6, "color": "#ef4444" },
    { "level": "MEDIUM", "count": 0, "color": "#f59e0b" },
    { "level": "WATCH", "count": 1, "color": "#38bdf8" },
    { "level": "LOW", "count": 1, "color": "#22c55e" }
  ],
  "counts": { "outbox_pending": 0, "bronze": 51, "silver": 51, "gold": 8 },
  "refreshed_at": "2026-11-30T09:42:11.123Z"
}
```

---

## 4. `GET /api/shipments`

Renvoie les lignes Gold, triées par risque puis par retard décroissant.

### Filtres

| Paramètre | Valeurs | Effet |
|---|---|---|
| `risk` | `HIGH`, `MEDIUM`, `WATCH`, `LOW` | Filtre sur `risk_level` |
| `carrier` | nom exact du transporteur | Filtre sur `carrier_name` |
| `region` | région d'entrepôt | Filtre sur `warehouse_region` |

Les filtres sont combinables et insensibles à la casse pour `risk`.

### Exemples

```bash
curl "http://127.0.0.1:8000/api/shipments?risk=HIGH"
curl "http://127.0.0.1:8000/api/shipments?carrier=Carrier%20Beta"
curl "http://127.0.0.1:8000/api/shipments?risk=HIGH&region=EU-WEST"
```

PowerShell :

```powershell
Invoke-RestMethod "http://127.0.0.1:8000/api/shipments?risk=HIGH" |
  Select-Object -ExpandProperty shipments |
  Format-Table shipment_id, carrier_name, risk_level, primary_risk_reason
```

### Réponse

```json
{
  "count": 1,
  "filters": { "risk": "HIGH", "carrier": "", "region": "" },
  "shipments": [
    {
      "shipment_id": "SHP-001",
      "order_id": "ORD-001",
      "external_order_ref": "EXT-10001",
      "customer_id": "CUST-001",
      "customer_name": "Northstar Retail Group",
      "customer_segment": "enterprise",
      "shipment_status": "in_transit",
      "carrier_id": "CARR-003",
      "carrier_name": "Carrier Gamma",
      "origin_warehouse_id": "WH-US-EAST",
      "warehouse_region": "NA-EAST",
      "destination_country": "US",
      "product_sku": "SKU-LAPTOP-A",
      "order_quantity": 40,
      "available_to_promise": 33,
      "latest_tracking_event_type": null,
      "latest_tracking_event_time": null,
      "latest_tracking_location": null,
      "tracking_delay_minutes": null,
      "active_disruption_count": 0,
      "expected_disruption_delay_minutes": 0,
      "inventory_shortage_flag": 1,
      "risk_level": "HIGH",
      "primary_risk_reason": "Available inventory is below the order quantity",
      "refreshed_at": "2026-11-30T09:42:11.123Z",
      "refresh_id": "9f2c..."
    }
  ]
}
```

---

## 5. `GET /api/events`

Derniers événements normalisés de Silver (append-only), du plus récent au plus ancien.

| Paramètre | Défaut | Plage |
|---|---|---|
| `limit` | `20` | 1 à 200 |

```bash
curl "http://127.0.0.1:8000/api/events?limit=3"
```

```json
{
  "count": 3,
  "events": [
    {
      "silver_id": 38,
      "source_table": "disruptions",
      "operation": "c",
      "entity_id": "DIS-SHP-008-ROTTERDAM",
      "event_time": "2026-11-30T09:42:11.120Z",
      "quality_status": "VALID",
      "kafka_partition": 1,
      "kafka_offset": 38
    },
    {
      "silver_id": 37,
      "source_table": "tracking_events",
      "operation": "c",
      "entity_id": "TRK-...",
      "event_time": "2026-11-30T09:42:11.118Z",
      "quality_status": "VALID",
      "kafka_partition": 1,
      "kafka_offset": 37
    }
  ]
}
```

---

## 6. `GET /api/pipeline`

Statut complet du pipeline, identique à `atlasflow.py status`, plus le résumé des partitions.

```bash
curl http://127.0.0.1:8000/api/pipeline
```

```json
{
  "connector_status": "RUNNING",
  "topic": "atlasflow.cdc.v1",
  "partitions": 3,
  "pending_outbox": 0,
  "bronze_rows": 51,
  "silver_rows": 51,
  "gold_rows": 8,
  "trigger_count": 21,
  "last_gold_refresh": "2026-11-30T09:42:11.123Z",
  "last_runs": [
    {
      "run_id": 9,
      "stage": "gold",
      "started_at": "2026-11-30T09:42:11.100Z",
      "finished_at": "2026-11-30T09:42:11.130Z",
      "rows_in": 38,
      "rows_out": 8,
      "status": "SUCCESS",
      "message": null
    }
  ],
  "topics": [
    {
      "topic_name": "atlasflow.cdc.v1",
      "partition_id": 0,
      "events": 4,
      "first_offset": 1,
      "last_offset": 34
    }
  ]
}
```

`last_runs` contient au plus 12 entrées.

---

## 7. `GET /metrics`

Format texte Prometheus 0.0.4.

```bash
curl http://127.0.0.1:8000/metrics
```

Métriques exposées :

| Métrique | Type | Description |
|---|---|---|
| `atlasflow_shipments_total` | gauge | Expéditions dans Gold |
| `atlasflow_shipments_by_risk{risk_level}` | gauge | Répartition HIGH/MEDIUM/WATCH/LOW |
| `atlasflow_inventory_shortage_shipments` | gauge | Expéditions en rupture |
| `atlasflow_active_disruption_links` | gauge | Somme des disruptions actives |
| `atlasflow_cdc_pending_events` | gauge | Lignes d'outbox non publiées |
| `atlasflow_bronze_events_total` | gauge | Enveloppes Bronze |
| `atlasflow_silver_changes_total` | gauge | Lignes Silver |
| `atlasflow_gold_rows_total` | gauge | Lignes Gold |
| `atlasflow_cdc_triggers` | gauge | Triggers CDC |
| `atlasflow_pipeline_runs_total` | counter | Runs enregistrés |
| `atlasflow_pipeline_failures_total` | counter | Runs en échec |
| `atlasflow_last_gold_refresh_timestamp_seconds` | gauge | Dernier rafraîchissement Gold |
| `atlasflow_up` | gauge | `1` si le serveur répond |

Exemple d'extrait :

```text
# HELP atlasflow_shipments_total Current shipments in Gold.
# TYPE atlasflow_shipments_total gauge
atlasflow_shipments_total 8
atlasflow_shipments_by_risk{risk_level="HIGH"} 6
atlasflow_cdc_pending_events 0
```

---

## 8. `GET /export/shipments.csv`

Exporte toutes les lignes Gold en CSV UTF-8 avec BOM (compatible Excel).

```bash
curl -o shipments.csv http://127.0.0.1:8000/export/shipments.csv
```

En-têtes :

```text
Content-Type: text/csv; charset=utf-8
Content-Disposition: attachment; filename="atlasflow_shipments.csv"
```

Les colonnes sont celles de `gold.GOLD_COLUMNS`, dans l'ordre.

---

## 9. Actions POST

Les actions sont déclenchées par les boutons du dashboard. Elles n'acceptent pas de corps
obligatoire et répondent par une redirection `303` vers `/?msg=...`.

| Chemin | Effet | Message de retour |
|---|---|---|
| `/actions/refresh` | `pipeline.run_all()` | « Pipeline exécuté : … » |
| `/actions/baseline` | 4 événements baseline, seed 7 | « 4 événements baseline générés… » |
| `/actions/fault` | fault bundle `SHP-008` | « Scénario incident SHP-008 rejoué… » |

Exemple :

```bash
curl -i -X POST http://127.0.0.1:8000/actions/fault
```

```text
HTTP/1.1 303 See Other
Location: /?msg=Sc%C3%A9nario+incident+SHP-008+rejou%C3%A9...
```

Une action inconnue redirige aussi vers `/?msg=Erreur : Action inconnue : ...`.

---

## 10. Pages HTML

| Page | Contenu |
|---|---|
| `/` | KPI, donut de risque, santé du pipeline, file d'attention filtrable, risque par transporteur, ruptures par région, événements récents, boutons d'action |
| `/observability` | Connecteur JSON, topic et partitions, métriques, journal des runs, échecs |
| `/docs` | Liste des endpoints et commandes |

Le dashboard se rafraîchit automatiquement toutes les 15 secondes via une balise meta. Les
filtres sont passés dans l'URL et conservés dans le formulaire.

---

## 11. Codes de statut

| Code | Cas |
|---|---|
| 200 | Succès |
| 204 | `/favicon.ico` |
| 303 | Action POST terminée |
| 404 | Route inconnue (page HTML) |
| 500 | Exception interne (page HTML avec traceback tronqué) |

---

## 12. Sécurité et limites

- Pas d'authentification, pas de TLS : usage local uniquement.
- Le serveur lit et écrit la base SQLite sans contrôle d'accès supplémentaire.
- `--host 0.0.0.0` expose l'application au réseau local ; à éviter sur un réseau non fiable.
- Les actions POST ne sont pas protégées contre les requêtes intersites ; ne pas exposer
  l'application publiquement.
- Le serveur est mono-processus avec threads ; il n'est pas conçu pour une charge élevée.
