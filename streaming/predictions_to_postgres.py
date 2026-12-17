"""Transfert incremental des predictions Parquet vers PostgreSQL."""
import argparse
import os
import time
from functools import partial
from itertools import chain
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


def write_partition(rows, connection_options, batch_size):
    # Transaction locale au worker ; rejeu idempotent par cle unique.
    rows = iter(rows)
    first = next(rows, None)
    if first is None:
        yield (0, 0)
        return
    connection = psycopg2.connect(**connection_options)
    attempted = inserted = 0
    try:
        with connection:
            with connection.cursor() as cursor:
                chunk = []
                for row in chain((first,), rows):
                    chunk.append(tuple(row))
                    attempted += 1
                    if len(chunk) == batch_size:
                        execute_values(cursor, INSERT, chunk, page_size=batch_size)
                        inserted += cursor.rowcount
                        chunk = []
                if chunk:
                    execute_values(cursor, INSERT, chunk, page_size=batch_size)
                    inserted += cursor.rowcount
    finally:
        connection.close()
    yield (attempted, inserted)


def write_batch(batch, batch_id, connection_options, batch_size, partitions,
                db_retries=6, retry_delay=5):
    # Seuls les compteurs remontent au driver.
    for attempt in range(db_retries + 1):
        try:
            counts = (batch.select(*COLUMNS).repartition(partitions).rdd
                      .mapPartitions(partial(write_partition,
                                             connection_options=connection_options,
                                             batch_size=batch_size)).collect())
            break
        except Exception as error:
            # Erreur psycopg2 encapsulee par Spark ; reprise des connexions uniquement.
            transient = any(name in str(error) for name in (
                "psycopg2.OperationalError", "psycopg2.InterfaceError"))
            if not transient or attempt == db_retries:
                raise
            print(f"Lot {batch_id} : connexion PostgreSQL interrompue ; reprise {attempt + 1}/{db_retries} dans {retry_delay}s", flush=True)
            time.sleep(retry_delay)
    attempted = sum(item[0] for item in counts)
    inserted = sum(item[1] for item in counts)
    print(f"Lot {batch_id} : {attempted} lignes lues, {inserted} nouvelles insertions ; transactions par partition validees", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="hdfs://namenode:9000/cloudpredict/predictions/inference_demo_v1")
    parser.add_argument("--checkpoint", default="hdfs://namenode:9000/cloudpredict/checkpoints/predictions_postgres_demo_v1")
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--db-retries", type=int, default=6)
    parser.add_argument("--retry-delay", type=float, default=5)
    parser.add_argument("--run-seconds", type=int, help="Arret propre apres une duree de validation")
    args = parser.parse_args()
    if args.batch_size < 1 or args.partitions < 1:
        parser.error("--batch-size et --partitions doivent etre strictement positifs.")
    if args.db_retries < 0 or args.retry_delay < 0 or (args.run_seconds is not None and args.run_seconds < 1):
        parser.error("Parametres de reprise ou de duree invalides.")
    for key in ("PGHOST", "PGDATABASE", "PGUSER", "PGPASSWORD"):
        if not os.environ.get(key):
            parser.error(f"Variable {key} absente du conteneur Master.")
    if args.input.rstrip("/") == args.checkpoint.rstrip("/"):
        parser.error("Le checkpoint doit etre distinct du repertoire de predictions.")
    connection_options = dict(host=os.environ["PGHOST"],
                              port=os.environ.get("PGPORT", "5432"),
                              dbname=os.environ["PGDATABASE"],
                              user=os.environ["PGUSER"],
                              password=os.environ["PGPASSWORD"],
                              connect_timeout=10, options="-c timezone=UTC")
    spark = (SparkSession.builder.appName("CloudPredict-Predictions-Postgres")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.parquet.enableVectorizedReader", "false")
             .config("spark.sql.files.maxPartitionBytes", "16777216")
             .config("spark.hadoop.dfs.replication", "2").getOrCreate())
    query = None
    try:
        spark.sparkContext.setLogLevel("WARN")
        schema = spark.read.parquet(args.input).schema
        missing = set(COLUMNS) - set(schema.fieldNames())
        if missing:
            raise ValueError(f"Colonnes absentes : {sorted(missing)}")
        source = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 1)
                  .parquet(args.input))
        writer = (source.writeStream.foreachBatch(partial(
                  write_batch, connection_options=connection_options,
                  batch_size=args.batch_size, partitions=args.partitions,
                  db_retries=args.db_retries, retry_delay=args.retry_delay))
                  .option("checkpointLocation", args.checkpoint)
                  .queryName("cloudpredict_predictions_postgres"))
        writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime="10 seconds")
        query = writer.start()
        if args.run_seconds is None:
            query.awaitTermination()
        elif not query.awaitTermination(args.run_seconds):
            query.stop()
        print("TRANSFERT POSTGRES TERMINE SANS ERREUR", flush=True)
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
