"""Exporte les petits resultats agreges de kpi_hdfs.py, pas les donnees brutes."""
import argparse
import json
from decimal import Decimal
import psycopg2
from psycopg2.extras import Json, execute_values
from pyspark.sql import SparkSession


SCHEMA = """
CREATE TABLE IF NOT EXISTS kpi_snapshots (
    dataset_id text NOT NULL,
    scope text NOT NULL CHECK (scope IN ('global', 'par_jour', 'par_modele')),
    dimension text NOT NULL,
    metrics jsonb NOT NULL,
    source_path text NOT NULL,
    exported_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dataset_id, scope, dimension)
)
"""


def encode(value):
    if isinstance(value, Decimal):
        return float(value)
    return str(value)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="Dossier contenant global, par_jour, par_modele")
    parser.add_argument("--dataset-id", required=True, help="Identifiant explicite du jeu de donnees analyse")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("CloudPredict-KPI-Postgres").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        sets = {}
        for scope in ("global", "par_jour", "par_modele"):
            rows = spark.read.parquet(args.input.rstrip("/") + "/" + scope).limit(10001).collect()
            if not rows or len(rows) > 10000:
                raise ValueError(f"Resultats {scope} vides ou trop volumineux pour cet export agrege.")
            sets[scope] = [r.asDict(recursive=True) for r in rows]
        if len(sets["global"]) != 1:
            raise ValueError("Une seule ligne globale est attendue.")
        global_row = sets["global"][0]
        for scope in ("par_jour", "par_modele"):
            for metric in ("observations", "observations_avec_panne"):
                if sum(int(r[metric] or 0) for r in sets[scope]) != int(global_row[metric] or 0):
                    raise ValueError(f"Totaux incoherents : {scope}/{metric}")
        values, keys = [], set()
        for scope, rows in sets.items():
            for row in rows:
                dimension = "global" if scope == "global" else str(row["date" if scope == "par_jour" else "modele"])
                if (scope, dimension) in keys:
                    raise ValueError("Dimension KPI dupliquee.")
                keys.add((scope, dimension))
                metrics = json.loads(json.dumps(row, default=encode))
                values.append((args.dataset_id, scope, dimension, Json(metrics), args.input))
        conn = psycopg2.connect(connect_timeout=10, options="-c timezone=UTC")
        try:
            with conn:
                with conn.cursor() as cursor:
                    cursor.execute(SCHEMA)
                    # Remplacement atomique du seul jeu explicitement nomme.
                    cursor.execute("DELETE FROM kpi_snapshots WHERE dataset_id = %s", (args.dataset_id,))
                    execute_values(cursor, """INSERT INTO kpi_snapshots
                        (dataset_id, scope, dimension, metrics, source_path) VALUES %s""", values)
        finally:
            conn.close()
        print("Jeu de donnees :", args.dataset_id)
        print("Observations :", global_row["observations"])
        print("Dates :", len(sets["par_jour"]), "; modeles :", len(sets["par_modele"]))
        print("EXPORT KPI POSTGRES REUSSI")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
