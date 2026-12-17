# Stockage des prédictions dans PostgreSQL

Ce premier raccordement utilise les Parquet déjà produits par l’inférence :

```text
Kafka → Spark ML → prédictions HDFS → Spark Streaming → PostgreSQL
```

`predictions_to_postgres.py` suit les nouveaux fichiers Parquet, puis écrit
chaque micro-lot dans une transaction PostgreSQL. Les insertions sont
effectuées sur le driver, par groupes de 500 lignes, sans collecter tout
le dataset en mémoire. Cette version vise la démonstration et des volumes
modérés ; l’écriture PostgreSQL est séquentielle sur le driver.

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
prédiction après un rejeu. Un échec avant le commit annule la transaction.
Un échec après le commit mais avant la validation du checkpoint peut provoquer
un rejeu ; la clé primaire évite alors les insertions répétées.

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

Les KPI batch vers PostgreSQL, le dashboard, l’exécution simultanée des
deux jobs et les essais de panne pendant une transaction restent à réaliser.

Captures : `postgres_predictions_5.png` et `postgres_replay_5.png`, dans
`docs/preuves/livrable3/aya/` pour cette démonstration.

Références : [PostgreSQL INSERT / ON CONFLICT](https://www.postgresql.org/docs/16/sql-insert.html),
[Spark Structured Streaming / foreachBatch](https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html).
