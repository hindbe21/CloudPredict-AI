"""Relit les predictions ; aucune evaluation ML ni lecture de Test."""
import argparse
from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--path", default="hdfs://namenode:9000/cloudpredict/predictions/inference_demo_v1")
    parser.add_argument("--expected", type=int)
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("CloudPredict-Verify-Predictions")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.parquet.columnarReaderBatchSize", "256")
             .getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        # Ne pas materialiser raw_json : il est volumineux et inutile ici.
        df = spark.read.parquet(args.path).select(
            "date", "serial_number", "risk_score", "prediction", "alert", "status",
            "model_version", "is_invalid", "kafka_topic", "kafka_partition", "kafka_offset",
        )
        bad_decision = ((~F.col("is_invalid")) & (
            F.col("risk_score").isNull() | F.col("prediction").isNull()
            | F.col("alert").isNull() | (F.col("prediction") != F.col("alert").cast("int"))
        ))
        stats = df.agg(
            F.count("*").alias("total"),
            F.sum(F.when(F.col("is_invalid"), 1).otherwise(0)).alias("invalid"),
            F.sum(F.when(F.col("alert"), 1).otherwise(0)).alias("alerts"),
            F.sum(F.when(bad_decision, 1).otherwise(0)).alias("inconsistent"),
        ).first()
        total = stats["total"]
        invalid, alerts, inconsistent = (stats[name] or 0 for name in ("invalid", "alerts", "inconsistent"))
        duplicates = total - df.select("kafka_topic", "kafka_partition", "kafka_offset").distinct().count()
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
