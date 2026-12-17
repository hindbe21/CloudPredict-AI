"""Transfert incremental des predictions Parquet vers PostgreSQL."""
import argparse
import os
import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession


COLUMNS = [
    "kafka_topic", "kafka_partition", "kafka_offset", "model_version", "model_path",
    "date", "serial_number", "model", "kafka_key", "kafka_timestamp", "processed_at",
    "risk_score", "prediction", "alert", "threshold", "is_invalid", "status", "raw_json",
]
INSERT = """
INSERT INTO predictions (
    kafka_topic, kafka_partition, kafka_offset, model_version, model_path,
    event_date, serial_number, disk_model, kafka_key, kafka_timestamp, processed_at,
    risk_score, prediction, alert, threshold, is_invalid, status, raw_json
) VALUES %s
ON CONFLICT (kafka_topic, kafka_partition, kafka_offset, model_version) DO NOTHING
"""


def write_batch(batch, batch_id):
    # Connexion et transaction sur le driver. Un echec remonte a Spark :
    # le checkpoint n'est pas valide et le lot pourra etre rejoue.
    connection = psycopg2.connect(connect_timeout=10, options="-c timezone=UTC")
    attempted = inserted = 0
    try:
        with connection:
            with connection.cursor() as cursor:
                chunk = []
                for row in batch.select(*COLUMNS).toLocalIterator():
                    chunk.append(tuple(row))
                    attempted += 1
                    if len(chunk) == 500:
                        execute_values(cursor, INSERT, chunk, page_size=500)
                        inserted += cursor.rowcount
                        chunk = []
                if chunk:
                    execute_values(cursor, INSERT, chunk, page_size=500)
                    inserted += cursor.rowcount
        print(f"Lot {batch_id} : {attempted} lignes lues, {inserted} nouvelles insertions ; transaction validee", flush=True)
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="hdfs://namenode:9000/cloudpredict/predictions/inference_demo_v1")
    parser.add_argument("--checkpoint", default="hdfs://namenode:9000/cloudpredict/checkpoints/predictions_postgres_demo_v1")
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()
    for key in ("PGHOST", "PGDATABASE", "PGUSER", "PGPASSWORD"):
        if not os.environ.get(key):
            parser.error(f"Variable {key} absente du conteneur Master.")
    if args.input.rstrip("/") == args.checkpoint.rstrip("/"):
        parser.error("Le checkpoint doit etre distinct du repertoire de predictions.")
    spark = (SparkSession.builder.appName("CloudPredict-Predictions-Postgres")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.parquet.enableVectorizedReader", "false")
             .config("spark.sql.files.maxPartitionBytes", "16777216")
             .config("spark.hadoop.dfs.replication", "2").getOrCreate())
    query = None
    try:
        spark.sparkContext.setLogLevel("WARN")
        # Les premieres predictions doivent deja exister pour fixer le schema.
        schema = spark.read.parquet(args.input).schema
        missing = set(COLUMNS) - set(schema.fieldNames())
        if missing:
            raise ValueError(f"Colonnes absentes : {sorted(missing)}")
        source = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 1)
                  .parquet(args.input))
        writer = (source.writeStream.foreachBatch(write_batch)
                  .option("checkpointLocation", args.checkpoint)
                  .queryName("cloudpredict_predictions_postgres"))
        writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime="10 seconds")
        query = writer.start()
        query.awaitTermination()
        print("TRANSFERT POSTGRES TERMINE SANS ERREUR", flush=True)
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
