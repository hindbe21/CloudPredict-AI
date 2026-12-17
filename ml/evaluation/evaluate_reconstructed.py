"""Audit du modele reconstruit fige : aucun fit, tuning ou changement de seuil."""
import argparse
from datetime import datetime, timezone
import hashlib
import json

from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser()
    root = "hdfs://namenode:9000/cloudpredict"
    parser.add_argument("--test", default=root + "/gold/livrable3/ml/v1/test")
    parser.add_argument("--model-root", default=root + "/models/failure_prediction/v1_reconstructed")
    parser.add_argument("--output", default=root + "/ml/livrable3/aya/reconstructed_test_v1")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("CloudPredict-Frozen-Reconstructed-Test")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.hadoop.dfs.replication", "2").getOrCreate())
    scored = None
    try:
        spark.sparkContext.setLogLevel("WARN")
        def exists(path):
            p = spark._jvm.org.apache.hadoop.fs.Path(path)
            return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)
        if exists(args.output):
            raise ValueError("Resultats deja presents : ne pas reevaluer ni ecraser cet audit.")
        if not exists(args.test):
            raise ValueError("Jeu Test absent : fournir le dataset de Hind, sans le reconstruire autrement.")
        metadata = json.loads(spark.read.text(args.model_root + "/metadata").first()[0])
        model = PipelineModel.load(args.model_root + "/pipeline")
        clf = model.stages[-1]
        params = (clf.getRegParam(), clf.getElasticNetParam(), clf.getThreshold())
        if params != (0.01, 0.5, 0.99):
            raise ValueError(f"Configuration differente de la configuration figee : {params}")
        fingerprint = hashlib.sha256(json.dumps({
            "coefficients": clf.coefficients.toArray().tolist(),
            "intercept": clf.intercept,
        }, sort_keys=True).encode()).hexdigest()
        if fingerprint != metadata["classifier_sha256"]:
            raise ValueError("Empreinte du classifieur differente de la reconstruction sauvegardee.")
        data = spark.read.parquet(args.test)
        target = "failure_next_7_days"
        if "label" in data.columns or "prediction" in data.columns:
            raise ValueError("Le Test doit contenir les donnees preparees, pas des predictions.")
        info = data.agg(F.count("*").alias("rows"),
                        F.sum(F.when(F.col(target) == 1, 1).otherwise(0)).alias("positives"),
                        F.sum(F.when(F.col(target).isNull() | ~F.col(target).isin(0, 1), 1).otherwise(0)).alias("invalid"),
                        F.min("date").alias("start"), F.max("date").alias("end")).first()
        if (info.rows, info.positives, info.invalid) != (1618193, 133, 0):
            raise ValueError(f"Comptes Test differents du jeu evalue par Zohra : {info}")
        # Conservation de la cible hors features, sans jointure susceptible de doubler les lignes.
        labeled = data.withColumnRenamed(target, "audit_target")
        scored = (model.transform(labeled)
                  .select(F.col("audit_target").cast("double").alias("label"),
                          "prediction", "probability")
                  .persist(StorageLevel.DISK_ONLY))
        confusion = {(int(r.label), int(r.prediction)): r["count"]
                     for r in scored.groupBy("label", "prediction").count().collect()}
        tn, fp = confusion.get((0, 0), 0), confusion.get((0, 1), 0)
        fn, tp = confusion.get((1, 0), 0), confusion.get((1, 1), 0)
        if tn + fp + fn + tp != info.rows:
            raise ValueError("Nombre de predictions different du nombre d'entrees.")
        def ratio(a, b):
            return a / b if b else 0.0
        precision, recall = ratio(tp, tp + fp), ratio(tp, tp + fn)
        evaluator = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="probability", numBins=0)
        result = {
            "artifact": "v1_reconstructed", "model_path": args.model_root + "/pipeline",
            "classifier_sha256": fingerprint, "test_path": args.test,
            "evaluated_utc": datetime.now(timezone.utc).isoformat(),
            "regParam": params[0], "elasticNetParam": params[1], "threshold": params[2],
            "observations": info.rows, "positives": info.positives,
            "start": str(info.start), "end": str(info.end),
            "precision": precision, "recall": recall,
            "f1": ratio(2 * tp, 2 * tp + fp + fn),
            "pr_auc": evaluator.evaluate(scored, {evaluator.metricName: "areaUnderPR"}),
            "roc_auc": evaluator.evaluate(scored, {evaluator.metricName: "areaUnderROC"}),
            "tn": tn, "fp": fp, "fn": fn, "tp": tp,
            "evaluation_unit": "disk_day_observation",
            "test_previously_used_for_original_model": True,
            "purpose": "audit only; no subsequent tuning or threshold selection",
        }
        text = json.dumps(result, indent=2)
        spark.createDataFrame([(text,)], ["value"]).coalesce(1).write.mode("errorifexists").text(args.output)
        print(text, flush=True)
        print("AUDIT DU MODELE RECONSTRUIT TERMINE SANS MODIFICATION DU MODELE", flush=True)
    finally:
        if scored is not None:
            scored.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
