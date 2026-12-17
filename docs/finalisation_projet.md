# Dernières validations et préparation de la démonstration

## Finalisation retenue après les tests

Le test multi-jours est terminé : 10 307 prédictions sont dans PostgreSQL,
avec 84 observations en alerte, zéro entrée invalide et trois dates.
Les KPI de ce jeu et ceux du livrable 2 sont disponibles dans le dashboard.
L’inférence complémentaire sur 516 851 relevés et son transfert SQL sont
validés : 2 236 observations en alerte, zéro entrée invalide. Le transfert
utilise désormais huit partitions et des groupes SQL de 100 lignes depuis
les workers, sans rapatrier les partitions sur le driver.

Pour terminer maintenant : conserver les captures, relire
`docs/integration_livrable3.md`, publier les modifications sur
`integration/livrable3` et faire valider l’ensemble par l’équipe. Les
procédures ci-dessous restent disponibles pour reproduire les essais ou
effectuer des validations complémentaires ; ne pas répéter les envois
Producer simplement pour consulter les résultats.

## État actuel

La chaîne d’inférence a été testée sur dix événements, puis le transfert
PostgreSQL a été vérifié contre les rejeux. Le dashboard lit la base locale.
Les KPI historiques de `livrable2_run01` ont été exportés dans PostgreSQL :
516 851 observations, 92 dates et 77 modèles. Ces données incluent
potentiellement les anciens essais, comme indiqué dans le rapport du livrable 2.

Les étapes suivantes ne servent pas à réentraîner le modèle ni à modifier
son seuil. L’artefact `v1_reconstructed` reste distinct du modèle original
évalué par Zohra. Aucun nouveau résultat de performance Test n’est annoncé.

## 1. Vérifier le dashboard et les KPI déjà disponibles

```powershell
docker compose up -d --wait dashboard
```

Ouvrir <http://localhost:8501>. L’onglet « Historique · KPI Spark SQL »
propose le jeu `livrable2_run01`. Les KPI sont des pannes constatées dans les
données et non les alertes produites par le modèle. Les deux vues sont
donc séparées. Les filtres de la vue Prédictions ne filtrent pas les KPI.

## 2. Exécuter un test multi-jours isolé

Arrêter les deux jobs continus avec Ctrl+C et vérifier qu’aucune application
n’occupe les cœurs sur <http://localhost:8080>. Les conteneurs restent actifs.

Le script `scripts/test_multiday.ps1` utilise 1 % des disques avec le même
hachage que la préparation de Hind. Il conserve les relevés disponibles sur
trois jours consécutifs, du 8 au 10 novembre 2025. Cela ne rejoue pas tout Q4.

```powershell
docker compose up -d
docker compose build producer
.\scripts\test_multiday.ps1 -RunId multiday-v1
```

Le script effectue, séquentiellement :

1. Création d’un topic dédié `cloudpredict.metrics.multiday-v1` et contrôle
   qu’il n’a jamais reçu de message.
2. Un seul envoi Producer et sauvegarde de son bilan dans
   `docs/preuves/livrable3/aya/multiday-v1/producer.log`.
3. Inférence dans `/cloudpredict/predictions/multiday-v1`, avec un checkpoint dédié.
4. Contrôle du nombre de sorties et transfert PostgreSQL.
5. Comparaison du compte SQL filtré sur ce topic avec le bilan Producer.
6. Archivage du même flux dans `/cloudpredict/bronze/multiday-v1`.
7. Calcul des KPI de Hind dans `/cloudpredict/results/multiday-v1`.
8. Export de ces KPI vers PostgreSQL sous l’identifiant `multiday-v1`.

Le nombre attendu est celui réellement annoncé par le Producer ; il n’est
pas fixé à l’avance. Examiner aussi le nombre d’entrées invalides affiché.
L’absence d’alerte sur cet échantillon reste possible et ne justifie pas
un changement du seuil.

Si le script s’arrête après un envoi réussi, conserver son journal et les
checkpoints. Pour reprendre sans renvoyer les CSV :

```powershell
.\scripts\test_multiday.ps1 -RunId multiday-v1 -Resume
```

Si l’envoi lui-même a échoué, ne pas le répéter : examiner d’abord les erreurs
et le bilan. `-Resume` refuse de continuer sans un bilan non ambigu et sans erreur.

Le script refuse un nouvel envoi dans un topic non vide. Pour une campagne
volontairement indépendante, choisir un nouvel identifiant, par exemple
`-RunId multiday-v2`, et documenter le nouvel envoi.

## 3. Vérifier le résultat multi-jours

Dans le dashboard, filtrer les prédictions sur le topic
`cloudpredict.metrics.multiday-v1`. La période devrait couvrir les trois
dates sélectionnées si les fichiers sont présents et les données valides.
Les anciennes dix observations appartiennent à l’autre topic et restent
conservées. Dans l’onglet KPI, sélectionner `multiday-v1`.

```powershell
docker compose exec postgres psql -U cloudpredict -d cloudpredict -c "SELECT event_date, count(*) AS observations, count(*) FILTER (WHERE alert) AS alertes, count(*) FILTER (WHERE is_invalid) AS invalides FROM predictions WHERE kafka_topic = 'cloudpredict.metrics.multiday-v1' GROUP BY event_date ORDER BY event_date;"
docker compose exec postgres psql -U cloudpredict -d cloudpredict -c "SELECT dataset_id, metrics FROM kpi_snapshots WHERE scope = 'global';"
```

Conserver les captures Producer, contrôle des prédictions, total SQL, KPI et
dashboard. Vérifier HDFS sur les nouveaux répertoires :

```powershell
docker compose exec namenode hdfs fsck /cloudpredict/predictions/multiday-v1 -files -blocks -locations
docker compose exec namenode hdfs fsck /cloudpredict/bronze/multiday-v1 -files -blocks -locations
```

Sans nouvel envoi, `-Resume` relance aussi le contrôle et réexporte le même
instantané KPI. Les totaux de prédictions doivent rester inchangés.

## 4. Tester une indisponibilité de PostgreSQL

Faire ce test séparément, après la fin du script multi-jours. Il démontre
la reprise après indisponibilité, pas une coupure exactement au milieu
d’un commit SQL.

1. Sur le topic initial `cloudpredict.metrics.inference-demo`, relever le
   compte de départ, normalement dix après le test continu déjà effectué.
2. Démarrer le job d’inférence continu avec un cœur, comme dans
   `streaming/INFERENCE.md` (sans `--available-now`, et avec
   `--total-executor-cores 1`).
3. Arrêter PostgreSQL :

```powershell
docker compose stop postgres
```

4. Envoyer une seule fois cinq événements supplémentaires au topic initial :

```powershell
docker compose run --rm producer --bootstrap kafka:29092 --topic cloudpredict.metrics.inference-demo --file /data/data_Q4_2025/2025-12-01.csv --every 1 --limit 5
```

5. Attendre leur archivage par le job d’inférence. Un transfert SQL qui tente
   de se connecter pendant l’arrêt doit signaler une erreur, sans annoncer
   de transaction validée. Conserver ce journal et ne pas renvoyer les CSV.
6. Redémarrer la base :

```powershell
docker compose up -d --wait postgres
```

7. Arrêter l’inférence et attendre la libération des ressources. Relancer le
   transfert avec son checkpoint initial :

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.cores=1 --executor-memory 512m --total-executor-cores 2 /opt/project/streaming/predictions_to_postgres.py --available-now
```

8. Vérifier une augmentation de cinq, sans compter les autres topics :

```powershell
docker compose exec postgres psql -U cloudpredict -d cloudpredict -c "SELECT count(*) FROM predictions WHERE kafka_topic = 'cloudpredict.metrics.inference-demo';"
```

Si le point de départ était dix, le résultat attendu est quinze. Une nouvelle
relance du transfert sans nouvel envoi doit conserver ce total. Le dashboard
doit retrouver sa connexion lorsque PostgreSQL est disponible.

## 5. Documenter, publier et préparer la soutenance

- Ajouter les résultats réellement obtenus à `docs/integration_livrable3.md`.
- Conserver les limites du modèle et sa provenance reconstruite.
- Vérifier que l’architecture utilise `cloudpredict.metrics.raw` pour le
  topic historique, LR/Random Forest/GBT et le tuning LR. Identifier les
  topics dédiés à la démonstration.
- Préparer une démonstration courte : services actifs, cinq nouveaux événements,
  apparition dans PostgreSQL, dashboard et preuve de reprise.
- Faire relire les résultats par Hind et Zohra avant fusion.

```powershell
git branch --show-current
git status
git diff --stat
```

Sur `integration/livrable3`, ajouter explicitement les nouveaux fichiers de
code, README et preuves, vérifier `git diff --cached --stat`, puis commit/push.
Ne pas ajouter `.env`, les CSV, ZIP, Parquet ou exports de modèles. Git ne
transfère pas les données présentes dans les volumes Docker.
