"""Inference Kafka avec un pipeline sauvegarde ; aucun fit ni lecture de Test."""
import argparse
import json
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType


MODEL_PATH = "hdfs://namenode:9000/cloudpredict/models/failure_prediction/v1_reconstructed/pipeline"
MODEL_VERSION = "v1_reconstructed"
THRESHOLD = 0.99
SMART = [f"smart_{i}_{kind}" for i in (5, 9, 194, 197, 198)
         for kind in ("raw", "normalized")]
METADATA = ["date", "serial_number", "model", "raw_json", "kafka_key",
            "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp",
            "processed_at", "model_version", "model_path", "threshold", "is_invalid"]


def parse_events(source, schema):
    df = source.select(
        F.col("value").cast("string").alias("raw_json"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    ).withColumn("payload", F.from_json("raw_json", schema, {
        "mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"
    })).select("*", "payload.*").drop("payload")
    return prepare_events(df)


def prepare_events(df):
    """Nettoyage commun aux entrees Kafka et aux Parquet Bronze existants."""
    df = (df.withColumn("date", F.to_date("date", "yyyy-MM-dd"))
          .withColumn("serial_number", F.trim("serial_number"))
          .withColumn("model", F.trim("model")))
    for name in SMART:
        df = df.withColumn(name, F.when(
            F.isnan(name) | (F.abs(F.col(name)) == float("inf")),
            F.lit(None).cast("double")
        ).otherwise(F.col(name)))
    invalid = (F.col("raw_json").isNull() | F.col("_corrupt_record").isNotNull()
               | F.col("date").isNull() | F.col("serial_number").isNull()
               | (F.length("serial_number") == 0) | F.col("model").isNull()
               | (F.length("model") == 0) | F.col("capacity_bytes").isNull()
               | (F.col("capacity_bytes") <= 0))
    return (df.withColumn("is_invalid", F.coalesce(invalid, F.lit(True)))
            .withColumn("processed_at", F.current_timestamp()))


def predict_events(events, pipeline):
    events = (events.withColumn("model_version", F.lit(MODEL_VERSION))
              .withColumn("model_path", F.lit(MODEL_PATH))
              .withColumn("threshold", F.lit(THRESHOLD)))
    valid = events.filter(~F.col("is_invalid")).drop("failure", "failure_next_7_days", "label")
    positive_score = F.udf(lambda vector: float(vector[1]) if vector is not None else None, "double")
    scored = pipeline.transform(valid).withColumn("risk_score", positive_score("probability"))
    scored = scored.select(
        *METADATA, "risk_score", F.col("prediction").cast("int").alias("prediction"),
        (F.col("risk_score") > THRESHOLD).alias("alert"),
        F.lit("scored").alias("status"),
    )
    rejected = events.filter("is_invalid").select(
        *METADATA, F.lit(None).cast("double").alias("risk_score"),
        F.lit(None).cast("int").alias("prediction"),
        F.lit(None).cast("boolean").alias("alert"), F.lit("invalid_input").alias("status"),
    )
    return scored.unionByName(rejected)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="kafka:29092")
    parser.add_argument("--topic", default="cloudpredict.metrics.inference-demo")
    parser.add_argument("--output", default="hdfs://namenode:9000/cloudpredict/predictions/inference_demo_v1")
    parser.add_argument("--checkpoint", default="hdfs://namenode:9000/cloudpredict/checkpoints/inference_demo_v1")
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--run-seconds", type=int, help="Arret propre apres une duree de validation")
    args = parser.parse_args()
    if args.run_seconds is not None and args.run_seconds < 1:
        parser.error("--run-seconds doit etre strictement positif.")
    if args.output.rstrip("/") == args.checkpoint.rstrip("/"):
        parser.error("Les chemins des predictions et du checkpoint doivent differer.")
    spark = (SparkSession.builder.appName("CloudPredict-Inference-Kafka-HDFS")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.hadoop.dfs.replication", "2").getOrCreate())
    query = None
    try:
        spark.sparkContext.setLogLevel("WARN")
        pipeline = PipelineModel.load(MODEL_PATH)
        if pipeline.stages[-1].getThreshold() != THRESHOLD:
            raise ValueError("Le pipeline recharge ne porte pas le seuil fige 0.99.")
        schema = StructType.fromJson(json.loads(
            Path(__file__).with_name("backblaze_schema.json").read_text(encoding="utf-8")
        ))
        source = (spark.readStream.format("kafka")
                  .option("kafka.bootstrap.servers", args.bootstrap).option("subscribe", args.topic)
                  .option("startingOffsets", "earliest").option("failOnDataLoss", "true")
                  .option("maxOffsetsPerTrigger", 1000).load())
        output = predict_events(parse_events(source, schema), pipeline)
        writer = (output.writeStream.format("parquet").outputMode("append")
                  .option("path", args.output).option("checkpointLocation", args.checkpoint)
                  .queryName("cloudpredict_inference"))
        writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime="10 seconds")
        query = writer.start()
        print("Modele charge :", MODEL_PATH, flush=True)
        print("Predictions :", args.output, flush=True)
        if args.run_seconds is None:
            query.awaitTermination()
        elif not query.awaitTermination(args.run_seconds):
            query.stop()
        print("INFERENCE TERMINEE SANS ERREUR", flush=True)
        if query.lastProgress:
            print(json.dumps(query.lastProgress, indent=2), flush=True)
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
