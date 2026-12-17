"""Relit les predictions ; aucune evaluation ML ni lecture de Test."""
import argparse
from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--path", default="hdfs://namenode:9000/cloudpredict/predictions/inference_demo_v1")
    parser.add_argument("--expected", type=int)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("CloudPredict-Verify-Predictions").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        df = spark.read.parquet(args.path).cache()
        total = df.count()
        invalid = df.filter("is_invalid").count()
        duplicates = total - df.select("kafka_topic", "kafka_partition", "kafka_offset").distinct().count()
        alerts = df.filter("alert = true").count()
        inconsistent = df.filter((~F.col("is_invalid")) & (
            F.col("risk_score").isNull() | F.col("prediction").isNull()
            | F.col("alert").isNull() | (F.col("prediction") != F.col("alert").cast("int"))
        )).count()
        print("Predictions et rejets :", total)
        print("Entrees invalides :", invalid)
        print("Alertes :", alerts)
        print("Doublons offsets :", duplicates)
        print("Decisions incoherentes :", inconsistent)
        df.select("date", "serial_number", "risk_score", "prediction", "alert", "status", "model_version").show(20, truncate=False)
        if not total or duplicates or inconsistent or (args.expected is not None and total != args.expected):
            raise RuntimeError("Controle des predictions non conforme.")
        print("CONTROLE PREDICTIONS REUSSI")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
