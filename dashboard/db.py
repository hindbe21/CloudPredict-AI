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


# Une ligne par disque et par date : la publication Kafka la plus recente remplace
# les rejeux. kafka_timestamp est suppose etre l'heure de publication du producteur.
def _daily_cte(topic, version, first_day, last_day, serial=""):
    where, params = filters([version], [topic], first_day, last_day, serial=serial)
    cte = """WITH scoped AS (SELECT serial_number, disk_model, event_date,
            kafka_timestamp, inserted_at, model_version, kafka_partition,
            kafka_offset, risk_score, alert, status, is_invalid, threshold
            FROM predictions""" + where + """),
        daily AS (SELECT DISTINCT ON (serial_number, event_date) * FROM scoped
            WHERE event_date IS NOT NULL AND nullif(trim(serial_number),'') IS NOT NULL
            ORDER BY serial_number, event_date, kafka_timestamp DESC NULLS LAST,
                inserted_at DESC, kafka_partition DESC, kafka_offset DESC) """
    return cte, params


def campaign_bounds(topic, version):
    with closing(connection()) as conn, conn.cursor() as cur:
        cur.execute("""SELECT min(event_date), max(event_date) FROM predictions
            WHERE kafka_topic=%s AND model_version=%s""", (topic, version))
        return cur.fetchone()


def disk_overview(topic, version, first_day, last_day, decision="Toutes", serial=""):
    cte, params = _daily_cte(topic, version, first_day, last_day, serial)
    cte += """, totals AS (SELECT count(*) AS observations,
            count(*) FILTER (WHERE is_invalid AND event_date IS NOT NULL) AS invalids,
            count(*) FILTER (WHERE event_date IS NULL) AS undated FROM scoped),
        ranked AS (SELECT *, count(*) OVER (PARTITION BY serial_number) AS observations,
            count(*) FILTER (WHERE alert) OVER (PARTITION BY serial_number) AS alerts,
            row_number() OVER (PARTITION BY serial_number ORDER BY event_date DESC) AS rank
            FROM daily),
        latest AS (SELECT * FROM ranked WHERE rank=1) """
    condition = {"Toutes": "", "Alerte au dernier relevé": " WHERE alert IS TRUE",
                 "Alerte passée seulement": " WHERE alerts>0 AND status='scored' AND alert IS FALSE",
                 "Sans alerte au dernier relevé": " WHERE status='scored' AND alert IS FALSE",
                 "Dernier relevé invalide": " WHERE is_invalid IS TRUE"}[decision]
    with closing(connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(cte + """SELECT count(*) AS disks,
            count(*) FILTER (WHERE alert) AS latest_alerts,
            count(*) FILTER (WHERE is_invalid) AS latest_invalids,
            count(*) FILTER (WHERE alerts>0) AS ever_alerts,
            (SELECT invalids FROM totals) AS invalids,
            (SELECT undated FROM totals) AS undated,
            (SELECT observations FROM totals) AS observations FROM latest""", params)
        summary = dict(cur.fetchone())
        cur.execute(cte + """SELECT serial_number, disk_model, event_date, risk_score,
            alert, status, threshold, model_version, alerts, observations,
            count(*) OVER () AS filtered_count
            FROM latest""" + condition + """ ORDER BY alert DESC NULLS LAST,
            (alerts>0) DESC, risk_score DESC NULLS LAST, serial_number LIMIT 250""", params)
        rows = [dict(r) for r in cur.fetchall()]
        summary["filtered_disks"] = rows[0]["filtered_count"] if rows else 0
        for row in rows:
            row.pop("filtered_count")
        return summary, rows


def disk_daily(serial, topic, version, first_day, last_day):
    cte, params = _daily_cte(topic, version, first_day, last_day, serial)
    with closing(connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(cte + """SELECT event_date, risk_score, threshold, alert, status
            FROM daily ORDER BY event_date""", params)
        return [dict(r) for r in cur.fetchall()]


def campaign_inventory():
    with closing(connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""SELECT kafka_topic, model_version, count(*) AS observations,
            count(*) FILTER (WHERE is_invalid) AS invalids, max(inserted_at) AS last_insert
            FROM predictions GROUP BY kafka_topic, model_version ORDER BY kafka_topic""")
        return [dict(r) for r in cur.fetchall()]


def kpi_snapshot(dataset_id):
    with closing(connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""SELECT scope, dimension, metrics, source_path, exported_at
            FROM kpi_snapshots WHERE dataset_id = %s ORDER BY scope, dimension""", (dataset_id,))
        return [dict(r) for r in cur.fetchall()]
