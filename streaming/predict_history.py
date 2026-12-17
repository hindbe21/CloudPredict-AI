"""Inference batch sur Bronze existant, sans rejeu Kafka ni nouvel apprentissage."""
import argparse
from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F
from predict_to_hdfs import MODEL_PATH, THRESHOLD, SMART, prepare_events, predict_events


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="hdfs://namenode:9000/cloudpredict/bronze/livrable2_run01")
    parser.add_argument("--output", default="hdfs://namenode:9000/cloudpredict/predictions/livrable2_run01_v1_reconstructed")
    parser.add_argument("--expected", type=int)
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("CloudPredict-Inference-Historical-Bronze")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.hadoop.dfs.replication", "2").getOrCreate())
    result = None
    try:
        spark.sparkContext.setLogLevel("WARN")
        destination = spark._jvm.org.apache.hadoop.fs.Path(args.output)
        if destination.getFileSystem(spark._jsc.hadoopConfiguration()).exists(destination):
            raise ValueError("Destination existante : ne pas ecraser ni recalculer sans examiner les sorties.")
        source = spark.read.parquet(args.input)
        required = ["date", "serial_number", "model", "capacity_bytes", *SMART,
                    "raw_json", "kafka_key", "kafka_topic", "kafka_partition",
                    "kafka_offset", "kafka_timestamp", "_corrupt_record"]
        missing = set(required) - set(source.columns)
        if missing:
            raise ValueError(f"Colonnes Bronze absentes : {sorted(missing)}")
        source = source.select(*required)
        count = source.count()
        print("Observations Bronze :", count, flush=True)
        if not count or (args.expected is not None and count != args.expected):
            raise ValueError("Nombre de lignes inattendu dans la source.")
        pipeline = PipelineModel.load(MODEL_PATH)
        if pipeline.stages[-1].getThreshold() != THRESHOLD:
            raise ValueError("Le seuil du modele ne correspond pas au seuil fige.")
        result = (predict_events(prepare_events(source), pipeline)
                  .repartition(8).persist(StorageLevel.DISK_ONLY))
        stats = result.agg(
            F.count("*").alias("outputs"),
            F.sum(F.when(F.col("is_invalid"), 1).otherwise(0)).alias("invalids"),
            F.sum(F.when(F.col("alert"), 1).otherwise(0)).alias("alerts"),
        ).first()
        if stats["outputs"] != count:
            raise RuntimeError("Le nombre de sorties differe du nombre d'entrees.")
        result.write.mode("errorifexists").parquet(args.output)
        print("Sorties :", stats["outputs"])
        print("Entrees invalides :", stats["invalids"])
        print("Observations en alerte :", stats["alerts"])
        print("Destination :", args.output)
        print("INFERENCE HISTORIQUE TERMINEE SANS ERREUR", flush=True)
    finally:
        if result is not None:
            result.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
