"""Test fonctionnel sur donnees synthetiques, sans ecriture dans HDFS/Kafka."""
import json
from pathlib import Path
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType
from predict_to_hdfs import MODEL_PATH, parse_events, predict_events


spark = SparkSession.builder.appName("CloudPredict-Test-Inference-Inputs").getOrCreate()
try:
    spark.sparkContext.setLogLevel("WARN")
    schema = StructType.fromJson(json.loads(
        Path(__file__).with_name("backblaze_schema.json").read_text()
    ))
    base = {"date": "2025-12-01", "serial_number": "synthetic-A",
            "model": "ST8000DM002", "capacity_bytes": 8000000000000}
    values = [json.dumps(base), json.dumps(dict(base, model="unknown-synthetic-model")),
              '{"date":', json.dumps(dict(base, serial_number="")),
              json.dumps(dict(base, capacity_bytes=None))]
    source = (spark.createDataFrame([(value, i) for i, value in enumerate(values)], ["value", "offset"])
              .withColumn("key", F.lit("synthetic-key"))
              .withColumn("topic", F.lit("synthetic-only"))
              .withColumn("partition", F.lit(0)).withColumn("timestamp", F.current_timestamp()))
    output = predict_events(parse_events(source, schema), PipelineModel.load(MODEL_PATH)).cache()
    assert output.count() == 5
    assert output.filter("status = 'scored'").count() == 2
    assert output.filter("status = 'invalid_input' AND risk_score IS NULL AND alert IS NULL").count() == 3
    assert output.filter("status = 'scored' AND (risk_score IS NULL OR risk_score < 0 OR risk_score > 1 OR prediction != CAST(alert AS INT))").count() == 0
    print("TEST ENTREES INFERENCE REUSSI : 2 predictions sans failure/label, 3 rejets traces")
finally:
    spark.stop()
