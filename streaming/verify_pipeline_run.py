"""Rapproche les identites Kafka entre Bronze, predictions HDFS et PostgreSQL."""
import argparse
import json

import psycopg2
from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", required=True)
    parser.add_argument("--bronze", required=True)
    parser.add_argument("--predictions", required=True)
    parser.add_argument("--expected", required=True, type=int)
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("CloudPredict-Verify-Pipeline-Run")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        keys = ["kafka_topic", "kafka_partition", "kafka_offset"]
        bronze = spark.read.parquet(args.bronze).select(*keys)
        predictions = (spark.read.parquet(args.predictions)
                       .filter((F.col("kafka_topic") == args.topic)
                               & (F.col("model_version") == "v1_reconstructed")))
        ids = predictions.select(*keys)
        bronze_n, predicted_n = bronze.count(), ids.count()
        if bronze.filter(F.col("kafka_topic") != args.topic).count():
            raise ValueError("Le repertoire Bronze contient un autre topic.")
        if bronze_n != args.expected or predicted_n != args.expected:
            raise ValueError(f"Comptes inattendus : Bronze={bronze_n}, predictions={predicted_n}")
        if bronze.distinct().count() != bronze_n or ids.distinct().count() != predicted_n:
            raise ValueError("Doublons d'identites Kafka dans HDFS.")
        if bronze.exceptAll(ids).count() or ids.exceptAll(bronze).count():
            raise ValueError("Identites Kafka differentes entre Bronze et predictions.")
        expected_offsets = sorted((int(r.kafka_partition), int(r["count"]), int(r["min"]), int(r["max"]))
                                  for r in ids.groupBy("kafka_partition").agg(
                                      F.count("*").alias("count"),
                                      F.min("kafka_offset").alias("min"), F.max("kafka_offset").alias("max")).collect())
        connection = psycopg2.connect(connect_timeout=10)
        try:
            connection.set_session(readonly=True)
            with connection.cursor() as cursor:
                cursor.execute("SELECT kafka_partition, count(*), min(kafka_offset), max(kafka_offset) FROM predictions WHERE kafka_topic=%s AND model_version=%s GROUP BY kafka_partition ORDER BY kafka_partition", (args.topic, "v1_reconstructed"))
                actual_offsets = cursor.fetchall()
                cursor.execute("SELECT count(*) FILTER (WHERE is_invalid), count(*) FILTER (WHERE alert) FROM predictions WHERE kafka_topic=%s AND model_version=%s", (args.topic, "v1_reconstructed"))
                invalid, alerts = cursor.fetchone()
        finally:
            connection.close()
        if expected_offsets != actual_offsets:
            raise ValueError(f"Distribution SQL differente : {actual_offsets} != {expected_offsets}")
        print(json.dumps({"topic": args.topic, "bronze": bronze_n, "predictions_hdfs": predicted_n,
                          "predictions_postgres": sum(r[1] for r in actual_offsets),
                          "invalides_postgres": invalid, "alertes_postgres": alerts,
                          "identites_bronze_predictions_identiques": True,
                          "partitions_count_min_max": actual_offsets}, indent=2), flush=True)
        print("RAPPROCHEMENT PIPELINE REUSSI", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
