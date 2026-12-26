# CloudPredict AI — Fiabilité des disques

Ce tableau de bord présente huit indicateurs globaux, les trois journées du 1er octobre, du 1er novembre et du 1er décembre 2025, ainsi que les 13 modèles ayant enregistré une panne.

## Lancement sous Windows

Depuis la racine du dépôt, sur la branche feature/kpi-visualization, avec Python 3.10 et PowerShell, exécuter les commandes suivantes.

```powershell
py -3.10 -m venv "$HOME/cloudpredict-kpi-env"
& "$HOME/cloudpredict-kpi-env/Scripts/python.exe" -m pip install -r dashboard/kpi_global/requirements.txt
& "$HOME/cloudpredict-kpi-env/Scripts/python.exe" -m streamlit run dashboard/kpi_global/app.py --server.address 127.0.0.1 --server.port 8513
```

Ouvrir http://127.0.0.1:8513 sur le même ordinateur.

## Données

Le dossier data contient les trois agrégats Parquet du livrable 2 calculés avec Spark SQL et exportés depuis HDFS. La lecture locale fonctionne sans Docker. La campagne principale regroupe 1 004 671 observations, 338 907 disques distincts et 26 pannes. Le taux est calculé par observation. Le test indépendant de 1 110 observations et 1 000 disques sans panne provient de la capture d'intégration et reste exclu des totaux.
