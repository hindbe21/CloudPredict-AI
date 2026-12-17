"""Reconstruit la configuration figee ; aucun tuning ni lecture de Test."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import time

from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.ml.classification import LogisticRegression, LogisticRegressionModel
from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", default="hdfs://namenode:9000/cloudpredict/ml/livrable3/aya/v1/logistic_regression/pipeline")
    parser.add_argument("--data-base", default="hdfs://namenode:9000/cloudpredict/gold/livrable3/ml/v1")
    parser.add_argument("--output", default="hdfs://namenode:9000/cloudpredict/models/failure_prediction/v1_reconstructed")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("CloudPredict-Reconstruct-Frozen-LR")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.hadoop.dfs.replication", "2")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    prepared = None
    try:
        spark.sparkContext.setLogLevel("WARN")
        if not spark.sparkContext.master.startswith("spark://"):
            raise ValueError("Soumettre au cluster Spark Standalone.")
        root = args.output.rstrip("/")
        path = spark._jvm.org.apache.hadoop.fs.Path(root)
        if path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(path):
            raise ValueError("Destination deja presente ; choisir --output sans ecraser les resultats.")
        original = PipelineModel.load(args.source)
        old = original.stages[-1]
        if not isinstance(old, LogisticRegressionModel):
            raise TypeError("Le pipeline source doit se terminer par une regression logistique.")
        prep = PipelineModel(stages=original.stages[:-1])
        label, weight, features = old.getLabelCol(), old.getWeightCol(), old.getFeaturesCol()
        target = "failure_next_7_days"
        train = spark.read.parquet(args.data_base.rstrip("/") + "/train")
        counts = {r[target]: r["count"] for r in train.groupBy(target).count().collect()}
        if counts != {0: 2065856, 1: 432}:
            raise ValueError(f"Comptes Train inattendus : {counts}")
        n = sum(counts.values())
        w1, w0 = n / (2 * counts[1]), n / (2 * counts[0])
        train = (train.withColumn(label, F.col(target).cast("double"))
                 .withColumn(weight, F.when(F.col(label) == 1, w1).otherwise(w0)))
        prepared = (prep.transform(train).select(features, label, weight)
                    .repartition(8).persist(StorageLevel.DISK_ONLY))
        print("Train :", counts, flush=True)
        print("Configuration figee : regParam=0.01 elasticNetParam=0.5 seuil=0.99", flush=True)
        start = time.perf_counter()
        classifier = LogisticRegression(
            featuresCol=features, labelCol=label, weightCol=weight,
            maxIter=old.getMaxIter(), standardization=old.getStandardization(),
            regParam=0.01, elasticNetParam=0.5, threshold=0.99,
        ).fit(prepared)
        elapsed = time.perf_counter() - start
        PipelineModel(stages=prep.stages + [classifier]).write().save(root + "/pipeline")
        reloaded = PipelineModel.load(root + "/pipeline")
        clf = reloaded.stages[-1]
        if (clf.getRegParam(), clf.getElasticNetParam(), clf.getThreshold()) != (0.01, 0.5, 0.99):
            raise RuntimeError("Parametres recharges incorrects.")

        # Verification fonctionnelle sur Validation sans cible ; aucun choix de modele.
        probe = (spark.read.parquet(args.data_base.rstrip("/") + "/validation")
                 .drop(target, label, weight).orderBy("date", "serial_number").limit(20))
        result = reloaded.transform(probe).select("date", "serial_number", "prediction", "probability")
        rows = result.collect()
        if len(rows) != 20 or any(r["prediction"] not in (0.0, 1.0) for r in rows):
            raise RuntimeError("Echec du controle d'inference.")
        result.show(20, truncate=False)
        fingerprint = hashlib.sha256(json.dumps({
            "coefficients": clf.coefficients.toArray().tolist(),
            "intercept": clf.intercept,
        }, sort_keys=True).encode()).hexdigest()
        metadata = {
            "artifact": "v1_reconstructed", "source_pipeline": args.source,
            "reason": "Original final artifact unavailable; fixed configuration reconstructed on Aya cluster",
            "created_utc": datetime.now(timezone.utc).isoformat(), "spark": spark.version,
            "train_counts": counts, "class_weights": {"0": w0, "1": w1},
            "regParam": 0.01, "elasticNetParam": 0.5, "threshold": 0.99,
            "maxIter": clf.getMaxIter(), "standardization": clf.getStandardization(),
            "classifier_fit_seconds": elapsed, "classifier_sha256": fingerprint,
            "preprocessing_refitted": False, "test_read": False,
            "validation_usage": "20 rows, inference without target; no tuning",
            "original_test_metrics_apply_to_this_artifact": False,
        }
        (spark.createDataFrame([(json.dumps(metadata),)], ["value"])
         .coalesce(1).write.mode("errorifexists").text(root + "/metadata"))
        print("RECHARGEMENT ET INFERENCE SANS CIBLE : OK", flush=True)
        print("Pipeline :", root + "/pipeline", flush=True)
        print("RECONSTRUCTION TERMINEE — TEST NON UTILISE", flush=True)
    finally:
        if prepared is not None:
            prepared.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
