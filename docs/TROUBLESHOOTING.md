# Dépannage

Ce guide couvre les problèmes les plus fréquents. Commencer par les trois diagnostics de
base, puis consulter la section correspondant au symptôme.

---

## 0. Diagnostics rapides

```powershell
python --version
python atlasflow.py status
python atlasflow.py verify
```

- `status` doit afficher `Connector: RUNNING`, `trigger_count 21`, et des compteurs
  croissants.
- `verify` doit afficher `Summary: 19 checks, 0 failure(s)`.
- Si `status` échoue, la base est probablement absente ou verrouillée.

Pour repartir d'un état connu :

```powershell
python atlasflow.py demo --reset --yes
```

---

## 1. `python` n'est pas reconnu

**Symptôme**

```text
'python' is not recognized as an internal or external command
```

**Cause** : Python n'est pas dans le `PATH`, ou seul le lanceur `py` est installé.

**Solution**

```powershell
py -3 --version
py -3 atlasflow.py demo
```

Ou réinstaller Python en cochant **Add Python to PATH**. Sur macOS/Linux, utiliser
`python3`.

---

## 2. Version de Python trop ancienne

**Symptôme** : erreur de syntaxe sur `list[str]`, `X | None`, ou `from __future__`.

**Cause** : Python < 3.10.

**Solution** : installer Python 3.10 ou plus récent. Vérifier :

```powershell
python -c "import sys; print(sys.version)"
```

---

## 3. Le port 8000 est déjà utilisé

**Symptôme**

```text
ERROR: cannot start the server on 127.0.0.1:8000: [WinError 10048]
```

**Solution**

```powershell
python atlasflow.py serve --port 8001
```

Puis ouvrir `http://127.0.0.1:8001`.

Pour identifier le processus qui occupe le port sous Windows :

```powershell
Get-NetTCPConnection -LocalPort 8000 | Select-Object OwningProcess
Get-Process -Id <PID>
```

Sous macOS/Linux :

```bash
lsof -i :8000
```

---

## 4. Le dashboard est vide ou blanc

**Symptôme** : la page s'ouvre mais aucun indicateur n'apparaît, ou une page blanche.

**Cause probable** : base absente, Gold vide, ou ancienne version mise en cache.

**Solutions**

1. Vérifier que le serveur tourne et que l'URL est correcte :
   `http://127.0.0.1:8000`.
2. Vérifier l'API :

   ```powershell
   Invoke-RestMethod http://127.0.0.1:8000/api/health
   ```

3. Si `gold.total_shipments` vaut `0` :

   ```powershell
   python atlasflow.py demo
   ```

4. Forcer le pipeline :

   ```powershell
   python atlasflow.py run --stage all
   ```

5. Recharger sans cache : `Ctrl+F5` ou navigation privée.

6. Si la page affiche une erreur 500, elle contient le message et une trace tronquée.
   Copier ce message et consulter les sections suivantes.

> Le dashboard est rendu côté serveur. Même sans données, il affiche un état vide explicite
> avec les commandes à lancer. Une page réellement blanche indique un problème réseau ou un
> serveur arrêté, pas un manque de données.

---

## 5. `Gold is empty`

**Symptôme** : `status` affiche `Gold: 0` et le message `Gold is empty`.

**Cause** : la base existe mais le pipeline n'a jamais tourné, ou le seed est absent.

**Solution**

```powershell
python atlasflow.py run --stage all
python atlasflow.py status
```

Si le problème persiste :

```powershell
python atlasflow.py demo --reset --yes
```

---

## 6. Les risques n'évoluent pas

**Symptôme** : après une génération, `SHP-008` reste `in_transit` ou le nombre de HIGH ne
change pas.

**Cause** : les données ont été écrites avec `--no-pipeline`, ou le pipeline n'a pas été
relancé.

**Solution**

```powershell
python atlasflow.py run --stage all
python atlasflow.py status
```

Vérifier que l'outbox est vide :

```powershell
python atlasflow.py status
```

`pending_outbox` doit revenir à `0` après le run.

---

## 7. `database is locked`

**Symptôme**

```text
sqlite3.OperationalError: database is locked
```

**Causes**

- deux processus écrivent en même temps ;
- un serveur précédent n'a pas été arrêté ;
- un antivirus ou un outil de synchronisation verrouille le fichier ;
- un fichier `-wal` orphelin.

**Solutions**

1. Arrêter tous les `python atlasflow.py serve`, `generate --continuous` et `run --watch`.
2. Fermer les navigateurs ouverts sur le dashboard.
3. Vérifier les processus Python :

   ```powershell
   Get-Process python
   ```

4. Relancer une commande unique :

   ```powershell
   python atlasflow.py status
   ```

5. En dernier recours, sauvegarder puis recréer la base :

   ```powershell
   Copy-Item data\atlasflow.db data\atlasflow.backup.db
   python atlasflow.py reset --yes
   python atlasflow.py demo
   ```

La version Python ouvre des connexions courtes et les referme ; ce problème survient
surtout quand plusieurs commandes sont lancées simultanément.

---

## 8. `verify` échoue

**Symptôme** : une ou plusieurs lignes `FAIL`.

**Interprétation**

| Contrôle en échec | Cause probable | Solution |
|---|---|---|
| 7 tables | base incomplète | `python atlasflow.py init` |
| 21 triggers | triggers supprimés | `python atlasflow.py init` |
| Connecteur | métadonnées absentes | `python atlasflow.py init` |
| Comptes du seed | données modifiées | `python atlasflow.py demo --reset --yes` |
| Bronze ≥ 34 | pipeline non exécuté | `python atlasflow.py run --stage all` |
| Silver ≥ 34 | pipeline non exécuté | `python atlasflow.py run --stage all` |
| Gold = 8 | expédition supprimée ou run incomplet | `python atlasflow.py demo --reset --yes` |
| Risques SHP-001/002/004/007 | données modifiées | `demo --reset` |
| Doublons / orphelins | base corrompue | `demo --reset` |
| Dashboard | erreur de rendu | consulter la trace 500 |

Après un `demo --reset --yes`, `verify` doit repasser à 19/19.

---

## 9. `selftest` échoue

**Symptôme** : `FAILED (failures=…)` ou `ERROR`.

**Causes**

- tests lancés depuis un mauvais dossier ;
- base de test polluée ;
- version de Python incorrecte.

**Solution**

Toujours lancer depuis la racine du projet :

```powershell
cd C:\Users\chaim\Projects\AtlasFlow-Python
python atlasflow.py selftest
```

Les tests utilisent une base temporaire et ne dépendent pas de `data/atlasflow.db`. Si un
test échoue, lire la trace : elle indique le module et la ligne concernés.

---

## 10. `ModuleNotFoundError: No module named 'atlasflow'`

**Symptôme** : import impossible.

**Cause** : la commande est lancée depuis un autre dossier, ou le package a été déplacé.

**Solution**

```powershell
cd C:\Users\chaim\Projects\AtlasFlow-Python
python atlasflow.py status
```

Le lanceur `atlasflow.py` ajoute automatiquement la racine au chemin d'import. Ne pas
déplacer ce fichier hors du projet.

---

## 11. Accents mal affichés dans le terminal Windows

**Symptôme** : `Ã©` au lieu de `é`, ou des points d'interrogation.

**Cause** : page de code console non UTF-8.

**Solutions**

- Utiliser **Windows Terminal**.
- Ou passer la console en UTF-8 :

  ```powershell
  chcp 65001
  ```

- Ou définir la variable :

  ```powershell
  $env:PYTHONUTF8 = "1"
  ```

Le CLI reconfigure déjà `stdout` et `stderr` en UTF-8 avec `errors="replace"`, mais la
police et la page de code de la console peuvent encore altérer l'affichage.

---

## 12. Erreurs JSON SQLite

**Symptôme** : `no such function: json_object` ou `malformed JSON`.

**Cause** : build Python compilé sans l'extension JSON1 (rare sur les versions récentes).

**Vérification**

```powershell
python -c "import sqlite3; c=sqlite3.connect(':memory:'); print(c.execute(\"select json_object('a',1)\").fetchone())"
```

**Solution** : utiliser un Python officiel récent (python.org, Microsoft Store, pyenv). Les
binaires Python 3.10+ incluent JSON1.

---

## 13. Erreur de rendu 500 sur une page

**Symptôme** : page « Le dashboard a rencontré une erreur » avec une trace.

**Causes possibles** : base partiellement migrée, colonne manquante, données invalides.

**Solutions**

1. Lire la première ligne de la trace affichée.
2. Vérifier la base :

   ```powershell
   python atlasflow.py status
   ```

3. Reconstruire :

   ```powershell
   python atlasflow.py reset --yes
   python atlasflow.py demo
   ```

4. Relancer le serveur et recharger.

La page d'erreur est volontaire : elle évite la page blanche et pointe vers la cause.

---

## 14. Le CSV s'ouvre mal dans Excel

**Symptôme** : colonnes fusionnées ou accents incorrects.

**Cause** : séparateur ou encodage.

**Solution** : l'export serveur et `export --format csv` utilisent l'UTF-8 avec BOM et la
virgule. Dans Excel :

1. **Données → À partir d'un fichier texte/CSV** ;
2. choisir l'encodage **UTF-8** ;
3. séparateur **virgule**.

Pour un Excel configuré en français (séparateur point-virgule), ouvrir via l'assistant
d'import plutôt que par double-clic.

---

## 15. `reset` ne supprime rien

**Symptôme** : `Nothing to reset`.

**Cause** : la base n'existe pas à l'emplacement configuré.

**Vérification**

```powershell
python atlasflow.py status
Get-ChildItem data
```

Si `ATLASFLOW_DB` ou `ATLASFLOW_DATA_DIR` est défini, la base n'est pas dans `data/`.
Utiliser le même environnement pour `reset` et pour le reste des commandes.

---

## 16. Le fault bundle crée des doublons

**Symptôme** : plusieurs disruptions pour `SHP-008`, ou plusieurs lignes HIGH.

**Cause** : ancienne version ou données modifiées manuellement.

**Solution**

```powershell
python atlasflow.py demo --reset --yes
python atlasflow.py generate fault-bundle
python atlasflow.py status
```

Le scénario utilise un identifiant de disruption stable et désactive les doublons. Le
rejouer ne doit pas augmenter le nombre de disruptions actives.

---

## 17. Le serveur ne s'arrête pas

**Symptôme** : `Ctrl+C` ne rend pas la main.

**Cause** : requête HTTP en cours ou terminal qui capture mal le signal.

**Solutions**

1. Attendre la fin de la requête (les requêtes sont courtes).
2. Fermer la fenêtre du terminal.
3. Sous Windows, identifier et arrêter le processus :

   ```powershell
   Get-Process python | Stop-Process
   ```

   Attention : cela arrête tous les scripts Python de l'utilisateur.

---

## 18. Le navigateur ne s'ouvre pas avec `--open`

**Cause** : environnement sans navigateur par défaut, ou restriction.

**Solution** : ouvrir manuellement l'URL affichée :

```text
AtlasFlow Python Edition is running at http://127.0.0.1:8000
```

---

## 19. Les données semblent figées

**Symptôme** : le dashboard ne change pas après une action.

**Solutions**

- Le rafraîchissement automatique est de 15 secondes ; attendre ou recharger.
- Vérifier que l'action a bien réussi : le message flash apparaît en haut de la page.
- Vérifier `pending_outbox` : s'il est > 0, lancer `run --stage all`.
- Vérifier que le serveur pointe vers la même base que le CLI (`ATLASFLOW_DB`).

---

## 20. Repartir de zéro proprement

```powershell
# 1. Arrêter serveur et générations
#    Ctrl+C dans chaque terminal

# 2. Supprimer la base
python atlasflow.py reset --yes

# 3. Recréer et valider
python atlasflow.py demo
python atlasflow.py verify
python atlasflow.py selftest

# 4. Démarrer
python atlasflow.py serve
```

Si nécessaire, supprimer aussi les artefacts générés :

```powershell
Remove-Item -Recurse -Force reports, exports -ErrorAction SilentlyContinue
```

---

## 21. Obtenir de l'aide

Joindre à toute demande :

- la sortie de `python --version` ;
- la sortie de `python atlasflow.py status` ;
- la sortie complète de `python atlasflow.py verify` ;
- le message d'erreur et la trace affichée par la page 500 ;
- le système d'exploitation.

Ces éléments suffisent à reproduire la majorité des problèmes.
