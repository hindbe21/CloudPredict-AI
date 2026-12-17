"""Lectures PostgreSQL parametrees ; aucune modification des predictions."""
from contextlib import closing
import psycopg2
from psycopg2.extras import RealDictCursor


def connection():
    conn = psycopg2.connect(connect_timeout=5, options="-c timezone=UTC -c statement_timeout=10000")
    conn.set_session(readonly=True, autocommit=True)
    return conn


def options():
    with closing(connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT min(event_date) AS first_day, max(event_date) AS last_day, count(*) AS total FROM predictions")
        limits = dict(cur.fetchone())
        for name in ("model_version", "kafka_topic"):
            cur.execute(f"SELECT DISTINCT {name} FROM predictions ORDER BY {name}")
            limits[name] = [r[name] for r in cur.fetchall()]
        return limits


def filters(versions, topics, first_day, last_day, status="Toutes", serial=""):
    clauses, params = [], []
    for name, values in (("model_version", versions), ("kafka_topic", topics)):
        if values:
            clauses.append(f"{name} = ANY(%s)")
            params.append(values)
    if first_day and last_day:
        # Conserve les rejets sans date pour qu'ils restent visibles.
        clauses.append("(event_date BETWEEN %s AND %s OR event_date IS NULL)")
        params.extend([first_day, last_day])
    if status == "Alertes":
        clauses.append("alert IS TRUE")
    elif status == "Sans alerte":
        clauses.append("status = 'scored' AND alert IS FALSE")
    elif status == "Entrées invalides":
        clauses.append("is_invalid IS TRUE")
    if serial:
        clauses.append("serial_number = %s")
        params.append(serial.strip())
    where = " WHERE " + " AND ".join(clauses) if clauses else ""
    return where, params


def snapshot(versions, topics, first_day, last_day, status="Toutes", serial=""):
    where, params = filters(versions, topics, first_day, last_day, status, serial)
    with closing(connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""SELECT count(*) AS observations, count(DISTINCT serial_number) AS disks,
            count(*) FILTER (WHERE alert) AS alerts,
            count(*) FILTER (WHERE is_invalid) AS invalids,
            count(DISTINCT serial_number) FILTER (WHERE alert) AS alerted_disks,
            max(risk_score) AS max_score,
            max(inserted_at) AS last_insert, array_agg(DISTINCT threshold) AS thresholds
            FROM predictions""" + where, params)
        summary = dict(cur.fetchone())
        cur.execute("""SELECT event_date AS date, count(*) AS observations,
            count(*) FILTER (WHERE alert) AS alerts FROM predictions""" + where
                    + " GROUP BY event_date ORDER BY event_date", params)
        daily = [dict(r) for r in cur.fetchall()]
        cur.execute("""SELECT disk_model, count(*) AS observations FROM predictions"""
                    + where + " GROUP BY disk_model ORDER BY observations DESC LIMIT 10", params)
        models = [dict(r) for r in cur.fetchall()]
        cur.execute("""SELECT event_date, serial_number, disk_model, risk_score, prediction,
            alert, status, model_version, threshold, kafka_topic, kafka_partition,
            kafka_offset, inserted_at FROM predictions""" + where
                    + " ORDER BY inserted_at DESC, kafka_topic, kafka_partition, kafka_offset LIMIT 500", params)
        rows = [dict(r) for r in cur.fetchall()]
        return summary, daily, models, rows


def analytics(versions, topics, first_day, last_day, status="Toutes", serial=""):
    where, params = filters(versions, topics, first_day, last_day, status, serial)
    with closing(connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""SELECT least(floor(risk_score * 10)::int, 9) AS bucket,
            count(*) AS observations FROM predictions""" + where
            + (" AND " if where else " WHERE ")
            + "risk_score IS NOT NULL GROUP BY bucket ORDER BY bucket", params)
        histogram = [dict(r) for r in cur.fetchall()]
        cur.execute("""SELECT serial_number, disk_model, event_date, risk_score,
            threshold, model_version, kafka_topic, kafka_partition, kafka_offset
            FROM predictions""" + where + (" AND " if where else " WHERE ")
            + "alert IS TRUE ORDER BY risk_score DESC, event_date DESC, kafka_offset DESC LIMIT 200", params)
        alerts = [dict(r) for r in cur.fetchall()]
        cur.execute("""SELECT serial_number, max(risk_score) AS max_score,
            count(*) AS observations, count(*) FILTER (WHERE alert) AS alerts,
            max(event_date) AS last_day FROM predictions""" + where
            + (" AND " if where else " WHERE ") + "serial_number IS NOT NULL"
            + " GROUP BY serial_number ORDER BY alerts DESC, max_score DESC NULLS LAST, serial_number LIMIT 100", params)
        disks = [dict(r) for r in cur.fetchall()]
        return histogram, alerts, disks


def disk_history(serial, versions, topics, first_day, last_day):
    where, params = filters(versions, topics, first_day, last_day, serial=serial)
    with closing(connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""SELECT event_date, model_version, threshold, max(risk_score) AS max_score,
            count(*) AS observations, count(*) FILTER (WHERE alert) AS alerts
            FROM predictions""" + where
            + " GROUP BY event_date, model_version, threshold ORDER BY event_date, model_version", params)
        return [dict(r) for r in cur.fetchall()]


def kpi_datasets():
    with closing(connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT to_regclass('public.kpi_snapshots') AS table_name")
        if cur.fetchone()["table_name"] is None:
            return []
        cur.execute("SELECT DISTINCT dataset_id FROM kpi_snapshots ORDER BY dataset_id")
        return [r["dataset_id"] for r in cur.fetchall()]


def kpi_snapshot(dataset_id):
    with closing(connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""SELECT scope, dimension, metrics, source_path, exported_at
            FROM kpi_snapshots WHERE dataset_id = %s ORDER BY scope, dimension""", (dataset_id,))
        return [dict(r) for r in cur.fetchall()]
