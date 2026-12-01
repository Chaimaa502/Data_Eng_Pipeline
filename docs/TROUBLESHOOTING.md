# Dépannage AtlasFlow 2.0

## 0. Diagnostics rapides

```powershell
python --version
python atlasflow.py status
python atlasflow.py verify
python atlasflow.py validate
python atlasflow.py ml status
```

Résultats attendus :

- `status` : `Connector: RUNNING`, `triggers: 21`, compteurs Bronze/Silver/Gold cohérents.
- `verify` : aucun échec (code de sortie 0).
- `validate` : `Dataset: PASS` et `Gold: PASS`.
- `ml status` : champion MLflow et résumé des prédictions.

Repartir d'un état connu :

```powershell
python atlasflow.py reset --yes
python atlasflow.py setup
python atlasflow.py demo
```

---

## 1. `python` n'est pas reconnu

**Symptôme** : `'python' is not recognized...`

**Cause** : Python absent du `PATH`, ou seul le lanceur `py` est installé.

```powershell
py -3 --version
py -3 atlasflow.py demo
```

Réinstaller Python en cochant **Add Python to PATH**. Sur macOS/Linux, utiliser `python3`.

---

## 2. Version de Python trop ancienne

**Symptôme** : erreur de syntaxe sur `list[str]`, `X | None` ou `from __future__`.

**Cause** : Python < 3.10. Le projet cible 3.10+ (testé en 3.11.5).

```powershell
python -c "import sys; print(sys.version)"
```

---

## 3. `python -m atlasflow` échoue

**Symptôme** : `'atlasflow' is not a package` ou `No module named atlasflow.cli`.

**Cause** : le lanceur racine `atlasflow.py` masque le package `src/atlasflow` selon le
répertoire courant.

**Solution** : utiliser `python atlasflow.py ...` (point d'entrée officiel). Le shim
`atlasflow/__init__.py` couvre `python -m atlasflow` et `python -m atlasflow.cli`, mais le
lanceur reste la référence.

```powershell
python atlasflow.py --help
python atlasflow.py status
```

---

## 4. Port déjà utilisé

**Symptôme** : `ERROR: cannot start the server on 127.0.0.1:8000: [WinError 10048]`.

```powershell
Get-NetTCPConnection -LocalPort 8000 -State Listen | Select-Object OwningProcess
python atlasflow.py serve --port 8010
```

Ne pas tuer un processus qui appartient à un autre projet. Modifier plutôt le port, ou
`ATLASFLOW_PORT` / `API_PORT` dans `.env`.

| Service | Port par défaut |
|---|---|
| Dashboard | 8000 |
| FastAPI | 8100 |
| MLflow | 5000 |
| Kafka UI | 8090 |
| Airflow | 8085 |
| Superset | 8088 |
| Trino | 8080 |
| Flink UI | 8081 |

---

## 5. `no registered or local model found`

**Symptôme** : le scoring ML ou `/predict` renvoie une erreur 503.

**Cause** : aucun champion MLflow et aucun `models/delay_model.joblib`.

```powershell
python atlasflow.py ml generate-history
python atlasflow.py ml train
python atlasflow.py ml score
```

Vérifier ensuite `python atlasflow.py ml status`.

---

## 6. Le dashboard affiche « Aucune prédiction »

**Cause** : Gold fonctionne mais `ml_delay_predictions` est vide, ou le modèle n'a jamais
scoré.

```powershell
python atlasflow.py ml score
```

Puis recharger `http://127.0.0.1:8000` ou consulter
`http://127.0.0.1:8000/api/predictions`.

Le scoring est un **snapshot** : les expéditions `delivered` et `cancelled` sont exclues, et
les prédictions précédentes sont remplacées.

---

## 7. MLflow : warnings `skops`

**Symptôme** : avertissements lors de l'enregistrement du modèle.

**Cause** : `skops` refuse certains estimateurs scikit-learn.

**Solution** : le projet force `serialization_format="pickle"`. Les warnings sont attendus et
n'empêchent pas le registry ni l'alias `champion`.

---

## 8. Pandera échoue

**Symptôme** : `Dataset: FAIL` ou `Gold: FAIL` avec une liste d'erreurs.

**Causes fréquentes** :

- dataset absent ou tronqué (`ml generate-history`) ;
- label incohérent : `is_late` doit valoir `actual_delivery_at > promised_delivery_at` ;
- valeur hors domaine (`service_level`, `disruption_severity`, `shipment_status`,
  `data_split`) ;
- Gold vide : lancer `python atlasflow.py demo`.

---

## 9. Base SQLite verrouillée

**Symptôme** : `database is locked`.

**Cause** : un serveur (`serve` / `api`) tourne pendant un `reset` ou une écriture lourde.

**Solution** : arrêter le serveur, puis relancer. En dernier recours :

```powershell
python atlasflow.py reset --yes
python atlasflow.py setup
python atlasflow.py demo
```

---

## 10. Docker Compose

### Le build est très long

Le premier build construit les images Flink, MLflow, Airflow et API. Flink télécharge les jars
Iceberg/Hadoop AWS. C'est attendu.

```powershell
python atlasflow.py docker config
python atlasflow.py docker up --profile core
python atlasflow.py docker ps
```

### Flink reste en `INITIALIZING`

Vérifier que `flink-jobmanager` **et** `flink-taskmanager` tournent, puis ouvrir
`http://127.0.0.1:8081`. Les templates SQL sont dans `sql/` et ne sont pas soumis
automatiquement.

### Airflow ne voit pas le DAG

- `PYTHONPATH=/opt/atlasflow/src` doit être défini ;
- `./orchestration/dags` doit être monté dans `/opt/airflow/dags` ;
- consulter `python atlasflow.py docker logs airflow --tail 200`.

### Le connecteur Debezium ne démarre pas

```powershell
Invoke-RestMethod http://127.0.0.1:8083/connectors/atlasflow-postgres-connector/status
```

Vérifier que PostgreSQL est sain, que la publication `atlasflow_publication` existe et que
Kafka est joignable.

---

## 11. Où chercher ensuite

- [`RUNBOOK.md`](RUNBOOK.md) — exploitation complète ;
- [`ARCHITECTURE.md`](ARCHITECTURE.md) — flux et modes de défaillance ;
- [`API.md`](API.md) — contrats et codes d'erreur.
