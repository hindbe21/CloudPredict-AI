# Prédictions sur les Parquet du livrable 2

`predict_history.py` applique le pipeline reconstruit aux relevés déjà
archivés, sans republier les CSV dans Kafka et sans réentraîner de modèle.
Le nettoyage et la décision sont partagés avec `predict_to_hdfs.py`.
Le label et `failure` ne sont pas utilisés pour prédire.

Les 516 851 observations viennent de l’échantillonnage du livrable 2 et
peuvent inclure les anciens essais. Leur historique par disque est fragmenté.
Ce traitement vérifie l’inférence à plus grand volume ; il ne mesure pas
la précision ni le rappel à sept jours. Les hyperparamètres et le seuil
restent figés.

Avec les deux Workers actifs et les autres applications Spark arrêtées :

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.cores=1 --executor-memory 512m --total-executor-cores 2 /opt/project/streaming/predict_history.py --expected 516851
```

Source : `/cloudpredict/bronze/livrable2_run01`.
Sortie distincte : `/cloudpredict/predictions/livrable2_run01_v1_reconstructed`.
Le programme refuse d’écraser un dossier de sortie existant. Le traitement
batch ne nécessite pas de checkpoint d’inférence.

Après la fin du calcul :

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.cores=1 --executor-memory 512m --total-executor-cores 2 /opt/project/streaming/verify_predictions.py --path hdfs://namenode:9000/cloudpredict/predictions/livrable2_run01_v1_reconstructed --expected 516851
```

Examiner les entrées invalides, le nombre d’alertes et les doublons d’offsets.
Une entrée rejetée reste dans les sorties avec une décision nulle.

Pour transférer les résultats dans PostgreSQL :

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.cores=1 --executor-memory 512m --total-executor-cores 2 /opt/project/streaming/predictions_to_postgres.py --input hdfs://namenode:9000/cloudpredict/predictions/livrable2_run01_v1_reconstructed --checkpoint hdfs://namenode:9000/cloudpredict/checkpoints/postgres_livrable2_run01_v1_reconstructed --available-now
```

La version et les identités Kafka originales sont conservées. Le transfert
est donc idempotent par événement/version, et ne mélange pas les topics
de démonstration avec le topic historique.

```powershell
docker compose exec postgres psql -U cloudpredict -d cloudpredict -c "SELECT count(*) AS observations, count(*) FILTER (WHERE alert) AS alertes, count(*) FILTER (WHERE is_invalid) AS invalides FROM predictions WHERE kafka_topic = 'cloudpredict.metrics.raw' AND model_version = 'v1_reconstructed';"
```

Dans le dashboard, choisir le topic `cloudpredict.metrics.raw`, la version
`v1_reconstructed` et toute la période Q4. Les KPI historiques de
`livrable2_run01` sont déjà disponibles dans l’autre onglet ; ils ne sont
pas recalculés par ce programme de prédiction.

L’inférence complète du 17 décembre 2026 a terminé avec 516 851 sorties,
zéro entrée invalide et 2 236 observations en alerte. Le contrôle suivant
a initialement échoué par manque de mémoire : il mettait en cache toutes
les colonnes, notamment les JSON bruts. Le contrôle a été corrigé pour
projeter uniquement les colonnes utiles, supprimer ce cache et réduire
la taille des lots de lecture Parquet. La relance sur les sorties existantes
a réussi : 516 851 sorties, zéro entrée invalide, 2 236 alertes,
zéro doublon d’offset et zéro décision incohérente.

Le premier transfert PostgreSQL échouait pendant la sérialisation d’une
partition entière vers le driver dans `toLocalIterator`. Le correctif écrit
directement depuis les workers : huit partitions, groupes SQL de 100 lignes,
une transaction par partition et seuls les compteurs remontent au driver.
La lecture Parquet reste non vectorisée, avec un fichier par micro-lot.
Le transfert complet du 17 décembre 2026 a réussi avec deux exécutants de
512 Mo : 516 851 prédictions, 2 236 alertes, zéro entrée invalide et aucun
JSON brut absent dans PostgreSQL. Les identités Kafka et la version sont
conservées. Les options `--batch-size 100 --partitions 8` rendent explicites
les valeurs par défaut utilisées pour ce test.
Les commandes doivent être lancées une par une, en attendant la fin de
chaque application.
