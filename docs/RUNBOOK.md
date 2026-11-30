# Runbook — procédures AtlasFlow Python Edition

Ce document décrit les opérations courantes : installation, démonstration, démarrage du
dashboard, génération de données, validation, sauvegarde et remise à zéro.

Toutes les commandes se lancent depuis la racine du projet :

```powershell
cd C:\Users\chaim\Projects\AtlasFlow-Python
```

---

## 1. Prérequis

| Élément | Valeur |
|---|---|
| Python | 3.10 ou plus récent (testé avec 3.11.5) |
| Dépendances | aucune (bibliothèque standard uniquement) |
| Base | SQLite, fichier `data/atlasflow.db` |
| Système | Windows, macOS ou Linux |
| Port par défaut | `8000` |

Vérifier la version :

```powershell
python --version
```

Si `python` n'est pas reconnu sous Windows, utiliser `py -3` à la place.

---

## 2. Installation

Aucun `pip install` n'est nécessaire.

```powershell
git clone <url-du-depot> AtlasFlow-Python
cd AtlasFlow-Python
python atlasflow.py init
```

`init` crée :

- `data/atlasflow.db` ;
- les 7 tables métier ;
- les 21 triggers CDC ;
- le snapshot initial de 34 lignes ;
- les couches Bronze, Silver et Gold ;
- `reports/` si le dossier n'existe pas.

Sortie attendue :

```text
Pipeline counts
---------------
  outbox             34
  pending_outbox     0
  bronze             34
  silver             34
  gold               8
  tracking_events    0
  disruptions        0

Database ready: ...\data\atlasflow.db
Next: python atlasflow.py serve
```

---

## 3. Démonstration complète

```powershell
python atlasflow.py demo
```

La commande exécute quatre étapes :

1. initialisation de SQLite et capture du snapshot de 34 lignes ;
2. génération de 12 événements de tracking baseline ;
3. rejeu du scénario incident `SHP-008` ;
4. écriture de `reports/control_tower_report.md`.

À la fin :

```text
Gold: 8 shipment(s), 6 HIGH, 5 stock shortage(s), 1 disruption link(s).
Demo complete.
Start the dashboard: python atlasflow.py serve
Then open: http://127.0.0.1:8000
```

> Les compteurs exacts dépendent des données déjà présentes. Sur une base neuve, le
> fault bundle porte le nombre de risques HIGH à 6 et les ruptures de stock à 5.

### Démo en une seule commande

```powershell
python atlasflow.py demo --reset --yes --serve
```

- `--reset` supprime la base avant de commencer ;
- `--yes` évite la question de confirmation ;
- `--serve` démarre le dashboard et ouvre le navigateur.

### Options utiles

```powershell
python atlasflow.py demo --count 24 --seed 42
python atlasflow.py demo --port 8001
```

`--count` règle le nombre d'événements baseline (12 par défaut). `--seed` garantit un
résultat reproductible.

---

## 4. Démarrer le dashboard

```powershell
python atlasflow.py serve
```

Puis ouvrir **http://127.0.0.1:8000**.

| Option | Effet |
|---|---|
| `--host 0.0.0.0` | Écoute sur toutes les interfaces (réseau local) |
| `--port 8001` | Change le port |
| `--open` | Ouvre le navigateur automatiquement |

Le serveur initialise la base s'il elle n'existe pas, puis rattrape tous les événements CDC
en attente avant d'afficher la première page. Il n'y a donc jamais de page blanche : une base
vide produit un état vide explicite avec les commandes à lancer.

Arrêt : `Ctrl+C`.

### Vérifier que le serveur répond

```powershell
Invoke-WebRequest http://127.0.0.1:8000/api/health | Select-Object -ExpandProperty Content
```

Ou avec `curl` :

```bash
curl http://127.0.0.1:8000/api/health
```

---

## 5. Générer des données

### Baseline

```powershell
python atlasflow.py generate baseline --count 12 --seed 7
```

Les événements respectent l'état de l'expédition :

- une expédition livrée reste livrée ;
- une expédition en retard continue à signaler un retard ;
- une rupture de stock empêche un événement `delivered` ;
- `SHP-008` reste non terminale pour que l'incident soit rejouable.

### Incident `SHP-008`

```powershell
python atlasflow.py generate fault-bundle
```

Effets :

- `SHP-008` passe à `delayed` ;
- événement `exception` à Port of Rotterdam avec 180 minutes de retard ;
- disruption `port_congestion` active avec un identifiant stable.

Le scénario est idempotent : le rejouer ne crée pas de doublons.

### Génération continue

```powershell
python atlasflow.py generate baseline --continuous --count 4 --interval-seconds 30
```

Arrêt propre avec `Ctrl+C`.

### Écrire sans exécuter le pipeline

```powershell
python atlasflow.py generate baseline --count 4 --no-pipeline
python atlasflow.py run --stage all
```

Utile pour observer la accumulation dans `cdc_outbox` avant le relais.

---

## 6. Exécuter ou rattraper le pipeline

```powershell
python atlasflow.py run --stage all
python atlasflow.py run --stage bronze
python atlasflow.py run --stage silver
python atlasflow.py run --stage gold
```

Mode boucle (toutes les 5 secondes) :

```powershell
python atlasflow.py run --stage gold --watch
python atlasflow.py run --stage all --watch --interval 2
```

Chaque exécution est journalisée dans `pipeline_runs` et visible sur `/observability`.

---

## 7. Contrôler l'état

```powershell
python atlasflow.py status
```

Affiche :

- le statut du connecteur, le topic et le nombre de partitions ;
- le nombre de triggers ;
- les compteurs outbox / Bronze / Silver / Gold ;
- la répartition des risques ;
- la date du dernier rafraîchissement Gold ;
- les huit derniers runs.

Attendre un seuil :

```powershell
python atlasflow.py wait --table atlasflow.bronze.cdc_events --minimum 34
python atlasflow.py wait --demo --timeout 30
```

---

## 8. Valider

```powershell
python atlasflow.py selftest
python atlasflow.py verify
```

`selftest` lance les tests unitaires (8 tests). `verify` exécute 19 contrôles de contrat :

- présence des 7 tables ;
- 21 triggers ;
- connecteur couvrant les 7 tables et le topic unique ;
- comptes du seed ;
- snapshot ≥ 34 dans Bronze et Silver ;
- Gold à 8 lignes ;
- risques attendus `SHP-001`, `SHP-002`, `SHP-004`, `SHP-007` ;
- absence de doublons et d'orphelins ;
- dashboard non blanc ;
- aucune dépendance externe.

Résultat attendu :

```text
Summary: 19 checks, 0 failure(s)
```

Code de sortie : `0` si tout passe, `1` sinon.

---

## 9. Rapport et export

```powershell
python atlasflow.py report
python atlasflow.py report --out reports/mon-rapport.md
```

Export Gold :

```powershell
python atlasflow.py export --format csv --out exports/shipments.csv
python atlasflow.py export --format json --out exports/shipments.json
python atlasflow.py export --format csv
```

Le CSV est encodé en UTF-8 avec BOM pour Excel. Sans `--out`, le contenu est écrit sur la
sortie standard.

---

## 10. Sauvegarde et restauration

La base est un simple fichier.

```powershell
# Sauvegarde
Copy-Item data\atlasflow.db data\atlasflow.backup.db

# Restauration
Copy-Item data\atlasflow.backup.db data\atlasflow.db -Force
```

Pour une sauvegarde cohérente alors que le serveur tourne, préférer l'API SQLite :

```powershell
python -c "import sqlite3; src=sqlite3.connect('data/atlasflow.db'); dst=sqlite3.connect('data/atlasflow.backup.db'); src.backup(dst); dst.close(); src.close()"
```

Ne pas copier uniquement `atlasflow.db` si des fichiers `-wal` / `-shm` existent et que le
serveur est actif.

---

## 11. Remise à zéro

```powershell
python atlasflow.py reset --yes
python atlasflow.py demo
```

`reset` supprime `data/atlasflow.db`, `data/atlasflow.db-wal` et `data/atlasflow.db-shm`.
Sans `--yes`, une confirmation est demandée.

Le dashboard et le rapport sont régénérés par `demo` ou `init`.

---

## 12. Configuration

La configuration se fait par variables d'environnement ou par un fichier `.env` à la racine.

| Variable | Défaut | Rôle |
|---|---|---|
| `ATLASFLOW_DB` | `data/atlasflow.db` | Chemin de la base |
| `ATLASFLOW_DATA_DIR` | `data` | Dossier des données |
| `ATLASFLOW_REPORT_DIR` | `reports` | Dossier des rapports |
| `ATLASFLOW_HOST` | `127.0.0.1` | Hôte d'écoute |
| `ATLASFLOW_PORT` | `8000` | Port |
| `ATLASFLOW_TOPIC` | `atlasflow.cdc.v1` | Nom du topic logique |
| `ATLASFLOW_PARTITIONS` | `3` | Nombre de partitions |
| `ATLASFLOW_CONNECTOR_NAME` | `atlasflow-sqlite-cdc` | Nom du connecteur |

Exemple `.env` :

```ini
ATLASFLOW_PORT=8100
ATLASFLOW_DB=data/demo.db
```

Les variables déjà définies dans l'environnement ont priorité sur `.env`.

---

## 13. Procédure de démonstration devant un public

1. `python atlasflow.py demo --reset --yes --serve`
2. Ouvrir `http://127.0.0.1:8000`.
3. Montrer les 4 KPI et le donut de risque.
4. Cliquer sur **Scénario incident** : `SHP-008` passe en HIGH.
5. Cliquer sur **Baseline +4** : nouveaux événements CDC.
6. Ouvrir `/observability` : connecteur, partitions, journal des runs.
7. Ouvrir `/metrics` : métriques Prometheus.
8. Terminer par `python atlasflow.py verify` dans un second terminal.

---

## 14. Intégration continue

Le workflow `.github/workflows/python-ci.yml` exécute sur chaque push :

```bash
python -m compileall -q atlasflow tests
python -m unittest discover -s tests -v
python atlasflow.py verify
```

Aucune installation de dépendance n'est requise.

---

## 15. Arrêt et nettoyage

- Dashboard : `Ctrl+C`.
- Génération continue : `Ctrl+C`.
- Aucun conteneur, volume Docker ou service système n'est créé.
- Pour tout supprimer : `python atlasflow.py reset --yes`, puis supprimer `reports/` et
  `data/` si nécessaire.
