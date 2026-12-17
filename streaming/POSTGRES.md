# Stockage des prédictions dans PostgreSQL

Ce premier raccordement utilise les Parquet déjà produits par l’inférence :

```text
Kafka → Spark ML → prédictions HDFS → Spark Streaming → PostgreSQL
```

`predictions_to_postgres.py` suit les nouveaux fichiers Parquet, puis écrit
chaque micro-lot depuis les workers vers PostgreSQL. Le micro-lot est
réparti en huit partitions ; chaque partition utilise une connexion et
une transaction, avec des groupes de 100 lignes. Ces paramètres se règlent
avec `--partitions` et `--batch-size`. Avec les deux workers à un cœur,
deux partitions au maximum écrivent simultanément. Seuls les compteurs
de lignes remontent au driver, jamais les partitions ni les JSON bruts.

La table `predictions` conserve les scores, décisions, identifiants,
métadonnées Kafka, messages bruts et version du modèle. Les événements
invalides sont également conservés avec des décisions nulles.

## Préparation locale

Le fichier `.env` contient les identifiants PostgreSQL du PC. Il est exclu
de Git. Un fichier avec un mot de passe aléatoire a été créé pendant la
préparation locale. Sur un autre PC, partir de `.env.example` et définir
un mot de passe avant de lancer Compose. Conserver ce fichier : modifier
le mot de passe dans `.env` ne modifie pas automatiquement un utilisateur
déjà créé dans un volume PostgreSQL existant.

Le service utilise PostgreSQL 16, un volume persistant `postgres_data`
et le réseau commun. Aucun port PostgreSQL n’est publié sur Windows :
Spark utilise `postgres:5432` et les contrôles passent par `docker compose exec`.
Le fichier `infra/postgres/init.sql` initialise la table au premier
démarrage d’un volume vide.

```powershell
docker compose build spark-master
docker compose up -d --force-recreate spark-master spark-worker-1 spark-worker-2
docker compose up -d --wait postgres
docker compose exec spark-master python3 -c "import psycopg2; print('Connecteur PostgreSQL OK')"
docker compose exec postgres psql -U cloudpredict -d cloudpredict -c "SELECT count(*) FROM predictions;"
```

Le compte initial attendu est zéro pour une nouvelle base. Les commandes
`psql` supposent les noms `cloudpredict` définis dans la configuration locale.
La reconstruction de l’image Spark ajoute `psycopg2-binary` et la recréation
du Master lui transmet les variables de connexion.

## Transférer les cinq prédictions existantes

Avec les deux Workers actifs et aucune autre application Spark :

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.cores=1 --executor-memory 512m --total-executor-cores 2 /opt/project/streaming/predictions_to_postgres.py --available-now
```

La source est `/cloudpredict/predictions/inference_demo_v1` et le checkpoint
dédié `/cloudpredict/checkpoints/predictions_postgres_demo_v1`. Les premières
prédictions doivent exister pour que le programme puisse lire leur schéma.

```powershell
docker compose exec postgres psql -U cloudpredict -d cloudpredict -c "SELECT count(*) AS total, count(*) FILTER (WHERE alert) AS alertes, count(*) FILTER (WHERE is_invalid) AS invalides FROM predictions;"
docker compose exec postgres psql -U cloudpredict -d cloudpredict -c "SELECT serial_number, event_date, risk_score, prediction, alert, model_version FROM predictions ORDER BY kafka_topic, kafka_partition, kafka_offset;"
```

Pour la campagne actuelle, attendre cinq lignes, zéro alerte et zéro entrée
invalide. Cela valide le transfert, pas la performance prédictive du modèle.

## Reprise et protection contre les doublons

La clé primaire est `(kafka_topic, kafka_partition, kafka_offset, model_version)`.
L’instruction `ON CONFLICT DO NOTHING` empêche d’ajouter deux fois une même
prédiction après un rejeu. Un échec avant le commit annule la transaction
de la partition concernée. D'autres partitions peuvent déjà avoir validé
leur transaction : le micro-lot n'est donc pas une transaction SQL unique.
Un échec après un commit mais avant la validation du checkpoint peut provoquer
un rejeu ; la clé primaire évite alors les insertions répétées. Le checkpoint
avance seulement quand toutes les partitions du micro-lot ont réussi.
En cas de réessai Spark, vérifier le total SQL : les compteurs des seules
tentatives finales peuvent omettre des insertions déjà validées.

1. Relancer exactement le transfert avec le même checkpoint : le compte SQL
   doit rester cinq.
2. Pour tester aussi le rejeu effectif des fichiers sans supprimer l’ancien
   checkpoint, relancer avec un checkpoint neuf, par exemple :

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.cores=1 --executor-memory 512m --total-executor-cores 2 /opt/project/streaming/predictions_to_postgres.py --available-now --checkpoint hdfs://namenode:9000/cloudpredict/checkpoints/predictions_postgres_replay_check_v1
```

Le transfert doit lire cinq lignes mais insérer zéro nouvelle ligne si elles
sont déjà présentes. Le total SQL doit encore rester cinq.

Ne pas recréer un topic sous le même nom avec des offsets remis à zéro en
réutilisant cette identité de campagne : utiliser un nouveau topic/version
de campagne. Le modèle est immuable pour une même `model_version`.

## Mode actif et suite

Sans `--available-now`, le transfert attend les nouveaux Parquet. Le job
d’inférence et le transfert sont deux applications distinctes : avec deux
cœurs au total, prévoir un cœur pour chacune si elles tournent ensemble.
Les premiers essais sont exécutés séquentiellement.

Le test du 17 décembre 2026 a confirmé l’écriture des cinq prédictions
dans PostgreSQL, avec les mêmes scores que dans HDFS. Un rejeu avec un
checkpoint neuf a lu cinq lignes et effectué zéro nouvelle insertion ;
le compte SQL est resté à cinq. L’anti-doublonnage par clé primaire et
`ON CONFLICT` est ainsi vérifié sur ce rejeu.

Les KPI batch, le dashboard et la campagne multi-jours ont ensuite été
intégrés (voir `docs/integration_livrable3.md`). Une indisponibilité avant
connexion a ensuite été testée avec reprise automatique : voir
`docs/tests_resilience.md`. Les coupures pendant un commit et les crashs
du driver restent à tester. Les reprises des erreurs de connexion se
règlent avec `--db-retries` et `--retry-delay` ; elles sont bornées.

Le transfert historique du 17 décembre 2026 a validé 516 851 prédictions,
2 236 observations en alerte, zéro entrée invalide et aucun JSON brut
absent, avec deux exécutants de 512 Mo. Le précédent `toLocalIterator`
matérialisait une partition entière avant le découpage SQL et provoquait
un manque de mémoire ; les écritures ont été déplacées sur les workers.
Le test utilise les valeurs `--batch-size 100 --partitions 8` et conserve
le checkpoint de la tentative initiale. Les commandes détaillées figurent
dans `streaming/HISTORICAL_INFERENCE.md`.

Captures : `postgres_predictions_5.png` et `postgres_replay_5.png`, dans
`docs/preuves/livrable3/aya/` pour cette démonstration.

Références : [PostgreSQL INSERT / ON CONFLICT](https://www.postgresql.org/docs/16/sql-insert.html),
[Spark Structured Streaming / foreachBatch](https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html).
