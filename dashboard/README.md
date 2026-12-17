# Dashboard CloudPredict AI

Application Streamlit locale qui consulte la table PostgreSQL `predictions`.
L’interface comporte trois espaces : Prédictions, KPI historiques et lecture
du modèle. Elle affiche les observations, disques distincts, alertes et
entrées invalides, avec des filtres par version, topic, période et numéro
de série exact. Les filtres peuvent être réinitialisés en une action.

La vue d’ensemble affiche l’activité par date et la distribution des scores.
Ces graphiques et les compteurs portent sur toute la sélection SQL, pas
seulement sur les dernières lignes affichées.

L’espace d’alertes présente les 200 observations signalées aux scores les
plus élevés et distingue le nombre de disques concernés. Le détail d’un
disque montre le score maximal par date et version, le seuil enregistré et
le nombre de relevés. Les 100 disques proposés sont classés par nombre
d’alertes puis score maximal ; la recherche exacte permet d’examiner un
autre disque. L’historique du disque conserve toutes ses décisions dans
la période et les campagnes choisies.

```powershell
docker compose build dashboard
docker compose up -d --wait dashboard
```

Ouvrir <http://localhost:8501>. Le port n’est publié que sur l’interface
locale Windows. PostgreSQL reste accessible uniquement sur le réseau Docker.
Les identifiants sont transmis côté serveur depuis `.env`, exclu de Git.

Le dashboard utilise des sessions SQL en lecture seule. Les requêtes avec
filtres sont paramétrées. Les compteurs concernent toute la sélection, le
tableau et l’export CSV sont limités aux 500 dernières lignes.

L’affichage se réactualise toutes les dix secondes tant que la page est
ouverte ; ce comportement peut être suspendu depuis la barre latérale.
Les deux jobs Spark ne sont pas nécessaires pour consulter les
données déjà stockées ; ils doivent tourner pour alimenter de nouvelles
prédictions. Une même observation rejouée avec un nouvel offset reste une
nouvelle ligne, mais peut correspondre à un disque déjà compté.

Pour le topic initial de démonstration, le total attendu est dix observations
sur cinq disques et zéro alerte. Le topic multi-jours contient 10 307
observations et 84 observations en alerte. Sans filtre de topic, les
campagnes sont cumulées. Les scores ne sont pas des probabilités
calibrées, et zéro alerte ne signifie pas absence de panne. Le modèle utilisé
est `v1_reconstructed` ; les métriques Test du modèle original de Zohra ne
sont pas automatiquement celles de cet artefact.

En cas de problème :

```powershell
docker compose ps dashboard postgres
docker compose logs --tail 60 dashboard
```

Pour arrêter uniquement l’interface :

```powershell
docker compose stop dashboard
```

Capture à conserver : `docs/preuves/livrable3/aya/dashboard_predictions_10.png`.
L’onglet « Historique · KPI Spark SQL » affiche les instantanés du programme
de Hind exportés par `batch/export_kpi_postgres.py`. Le jeu historique
`livrable2_run01` a été exporté : 516 851 observations, 92 dates et 77 modèles.
Les pannes constatées de ces KPI sont distinctes des alertes prédites.
Aucun envoi Kafka ni entraînement n’est déclenché par l’interface.

Les tests Streamlit AppTest ont réussi sur la base locale : concordance des
compteurs SQL, filtre sans résultat, traitement d’une base vide ou indisponible
et refus d’une écriture dans une session du dashboard. Les nouveaux tests
contrôlent aussi l’histogramme complet, le filtre des alertes, l’historique
d’un disque et la réinitialisation des filtres. L’apparence dans un
navigateur reste à vérifier. Pour relancer ces contrôles :

```powershell
docker compose run --rm -T --no-deps -v ./dashboard:/app:ro dashboard python test_dashboard.py
```
