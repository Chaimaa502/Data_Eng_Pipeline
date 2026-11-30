# API AtlasFlow 2.0

## 1. FastAPI — serving du modèle

Base locale : `http://127.0.0.1:8100`  
Swagger : `http://127.0.0.1:8100/docs`

Le modèle est chargé depuis MLflow :

```text
models:/atlasflow_delay_predictor@champion
```

En cas d'échec du registry, l'API bascule sur `models/delay_model.joblib`.

### `GET /health`

```json
{
  "status": "ok",
  "app": "AtlasFlow",
  "version": "2.0.0",
  "model_loaded": true,
  "model_version": "2"
}
```

`model_loaded` peut être `false` au démarrage si MLflow n'est pas encore prêt ; l'API reste
disponible et charge le modèle à la première prédiction.

### `GET /model`

```json
{
  "model_name": "logistic_regression",
  "model_version": "2",
  "threshold": 0.6077,
  "tracking_uri": "sqlite:///data/mlflow.db",
  "registered_model": "atlasflow_delay_predictor",
  "alias": "champion",
  "test_metrics": {
    "roc_auc": 0.7296,
    "f1": 0.5732
  }
}
```

### `POST /predict`

Requête :

```json
{
  "shipment_id": "SHP-008",
  "carrier_id": "CARR-002",
  "service_level": "standard",
  "destination_country": "FR",
  "order_quantity": 40,
  "available_inventory": 10,
  "current_delay_minutes": 180,
  "active_disruption": 1,
  "disruption_severity": "critical",
  "shipment_status": "delayed",
  "order_created_at": "2026-11-20T08:00:00Z",
  "promised_delivery_at": "2026-11-28T18:00:00Z"
}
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
  "model_version": "2",
  "run_id": "ce876e7229c447e09b7dce833bbbc6a6"
}
```

`risk_level` est une lecture du résultat :

| Condition | Niveau |
|---|---|
| `predicted_late = 1` | `HIGH` |
| `probability >= 0.40` | `MEDIUM` |
| sinon | `LOW` |

Le champ `actual_delivery_at` est **interdit** par le schéma Pydantic (`extra="forbid"`).

### `POST /predict/batch`

```json
{
  "shipments": [ { "...": "..." } ],
  "persist": true
}
```

Jusqu'à 500 expéditions. `persist=true` écrit dans `ml_delay_predictions`.

### `POST /score/gold?persist=true`

Score toutes les expéditions Gold non livrées/annulées. Utilisé par Airflow et par le CLI
`ml score`.

### `GET /predictions`

```json
{
  "summary": {
    "ml_available": true,
    "predicted_shipments": 7,
    "predicted_late": 1,
    "average_delay_probability": 0.4302,
    "max_delay_probability": 0.8936,
    "model_version": "2"
  },
  "predictions": []
}
```

### `GET /metrics`

Exposition Prometheus minimale :

```text
atlasflow_model_loaded 1
atlasflow_model_threshold 0.6077
```

## 2. Dashboard — API JSON

Base : `http://127.0.0.1:8000`

| Endpoint | Description |
|---|---|
| `GET /api/health` | santé pipeline + Gold + ML |
| `GET /api/summary` | KPI et répartition des risques |
| `GET /api/shipments` | expéditions Gold filtrables (`risk`, `carrier`, `region`) |
| `GET /api/events` | derniers événements CDC (`limit`) |
| `GET /api/pipeline` | état outbox/Bronze/Silver/Gold |
| `GET /api/predictions` | dernières prédictions ML |
| `GET /metrics` | métriques Prometheus |
| `GET /export/shipments.csv` | export CSV |

Actions du dashboard :

| Route POST | Effet |
|---|---|
| `/actions/refresh` | rejoue Bronze → Silver → Gold |
| `/actions/baseline` | génère 4 événements baseline |
| `/actions/fault` | rejoue le scénario incident `SHP-008` |

## 3. Codes d'erreur

| Code | Cas |
|---|---|
| `422` | payload invalide (champ interdit, probabilité hors bornes) |
| `503` | aucun modèle disponible (registry et joblib absents) |
| `500` | erreur de prédiction inattendue |

## 4. Exemples PowerShell

```powershell
Invoke-RestMethod -Method Get http://127.0.0.1:8100/health
Invoke-RestMethod -Method Get http://127.0.0.1:8100/model

$body = @{
  shipment_id = "SHP-008"
  carrier_id = "CARR-002"
  service_level = "standard"
  destination_country = "FR"
  order_quantity = 40
  available_inventory = 10
  current_delay_minutes = 180
  active_disruption = 1
  disruption_severity = "critical"
  shipment_status = "delayed"
} | ConvertTo-Json

Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8100/predict `
  -ContentType "application/json" -Body $body
```
