# Démonstration d’inférence Kafka → Spark → HDFS

Le pipeline reconstruit est chargé une seule fois depuis
`/cloudpredict/models/failure_prediction/v1_reconstructed/pipeline`.
Aucun entraînement, tuning ou accès au dataset Test n’est effectué.
Les métriques Test du modèle original de Zohra ne sont pas attribuées
automatiquement à cet artefact reconstruit.

`predict_to_hdfs.py` lit Kafka, applique le nettoyage des entrées et le
PipelineModel complet, puis écrit des prédictions Parquet. Il conserve la
date, le disque, le JSON original et les offsets Kafka pour la traçabilité.
La sortie contient le score de classe positive, la prédiction, l’alerte,
le seuil 0,99 et la version `v1_reconstructed`. Le score n’est pas présenté
comme une probabilité calibrée. L’alerte utilise la comparaison stricte
`score > 0.99`, cohérente avec la décision binaire du classificateur Spark.

Les messages invalides sont conservés avec `status=invalid_input` et des
scores/décisions nuls. `failure` et le label futur ne sont pas nécessaires
pour prédire. Les valeurs SMART absentes sont imputées par le pipeline
appris ; les valeurs non finies sont d’abord converties en valeurs nulles.

## Premier test : cinq événements isolés

Depuis PowerShell à la racine, avec les services Docker démarrés :

```powershell
docker compose build producer
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic cloudpredict.metrics.inference-demo --partitions 3 --replication-factor 1
docker compose run --rm producer --bootstrap kafka:29092 --topic cloudpredict.metrics.inference-demo --file /data/data_Q4_2025/2025-12-01.csv --every 1 --limit 5
```

La reconstruction de l’image Producer est nécessaire pour inclure la
nouvelle option `--topic`. Le topic historique reste inchangé. Répéter la
commande Producer ajoute cinq événements supplémentaires ; ne pas répéter
l’envoi pour consulter les résultats.

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.cores=1 --conf spark.jars.ivy=/tmp/ivy --executor-memory 512m --total-executor-cores 2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 /opt/project/streaming/predict_to_hdfs.py --available-now
```

La requête termine après traitement du stock disponible. Les chemins sont :

- Prédictions : `/cloudpredict/predictions/inference_demo_v1`.
- Checkpoint dédié : `/cloudpredict/checkpoints/inference_demo_v1`.

Après la fin de l’application :

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.cores=1 --executor-memory 512m --total-executor-cores 2 /opt/project/streaming/verify_predictions.py --expected 5
```

Pour ce premier envoi, vérifier cinq sorties, zéro entrée invalide et zéro
doublon d’offset. Zéro alerte peut être normal : il ne faut pas changer le
seuil pour obtenir artificiellement une alerte dans la démonstration.

## Reprise et mode actif

Sans nouvel envoi, relancer le job borné puis le contrôle : le total doit
rester cinq. Conserver les Parquet et le checkpoint. Ne pas changer de
modèle, de topic ou de destination en réutilisant ce même checkpoint.

Sans `--available-now`, le job attend les nouveaux événements avec un
micro-lot toutes les dix secondes. Le Producer s’exécute alors dans un
second terminal. Arrêter le Streaming et attendre sa fin avant de lancer
le contrôle batch, pour libérer les deux cœurs du cluster.

## Contrôle des entrées

`test_prediction_inputs.py` teste en lecture seule le modèle sauvegardé
avec cinq événements synthétiques : deux entrées valides (dont un modèle
inconnu) et trois entrées invalides. Les deux entrées valides ne possèdent
ni `failure` ni cible future. Ce test ne mesure pas la qualité prédictive
et ne remplace pas le test distribué Kafka → HDFS.

## Suite

L’écriture PostgreSQL, son mécanisme anti-doublons et le dashboard ne font
pas partie de ce premier test. Les prédictions HDFS servent d’abord à
valider les champs, le rechargement du modèle et la reprise du job.
