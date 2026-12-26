"""Cas FICTIFS dans une table temporaire : aucune donnee reelle n'est lue ni modifiee."""
from datetime import date
from unittest.mock import patch
import psycopg2
import db

# serie, date, publication Kafka, insertion SQL, offset, score (None = rejet)
ROWS = [
    # R : meme journee rejouee, l'ancienne alerte est remplacee par une decision negative
    ('R', '2025-01-02', '2026-01-01 10:00', '2026-01-01 10:00', 1, .999),
    ('R', '2025-01-02', '2026-01-01 11:00', '2026-01-01 11:00', 2, .2),
    # L : l'ancienne publication est transferee en SQL APRES la nouvelle
    ('L', '2025-01-02', '2026-01-01 11:00', '2026-01-01 11:00', 4, .1),
    ('L', '2025-01-02', '2026-01-01 10:00', '2026-01-01 12:00', 3, .999),
    # P : alerte un jour, puis plus d'alerte
    ('P', '2025-01-01', '2026-01-01 10:00', '2026-01-01 10:00', 5, .999),
    ('P', '2025-01-02', '2026-01-01 10:00', '2026-01-01 10:00', 6, .1),
    # rejet sans date
    ('X', None, '2026-01-01 10:00', '2026-01-01 10:00', 7, None),
]


def fixture():
    conn = psycopg2.connect()
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("""CREATE TEMP TABLE predictions (serial_number text, disk_model text,
            event_date date, kafka_timestamp timestamptz, inserted_at timestamptz,
            kafka_topic text, model_version text, kafka_partition int, kafka_offset bigint,
            risk_score float, alert boolean, status text, is_invalid boolean, threshold float)""")
        for s, day, published, inserted, offset, score in ROWS:
            bad = score is None
            cur.execute("INSERT INTO predictions VALUES (%s,'d',%s,%s,%s,'t','v',0,%s,%s,%s,%s,%s,.99)",
                        (s, day, published, inserted, offset, score, None if bad else score > .99,
                         'invalid_input' if bad else 'scored', bad))
    conn.set_session(readonly=True, autocommit=True)
    return conn


def overview(decision="Toutes"):
    return db.disk_overview('t', 'v', date(2025, 1, 1), date(2025, 1, 2), decision)


with patch('db.connection', side_effect=fixture):
    summary, rows = overview()
    disks = {r['serial_number']: r for r in rows}
    checks = {
        "R : une journee rejouee compte une seule fois": disks['R']['observations'] == 1,
        "R : l'alerte remplacee ne compte plus": disks['R']['alerts'] == 0,
        "L : la publication la plus recente gagne": disks['L']['risk_score'] == .1,
        "rejet sans date hors des rejets de la periode": summary['invalids'] == 0 and summary['undated'] == 1,
        "seul P a un jour en alerte": summary['ever_alerts'] == 1,
    }
    try:
        checks["filtre alerte passee = P"] = [r['serial_number'] for r in overview("Alerte passée seulement")[1]] == ['P']
    except KeyError:
        checks["filtre alerte passee (absent)"] = False
    if hasattr(db, 'disk_daily'):
        daily = db.disk_daily('R', 't', 'v', date(2025, 1, 1), date(2025, 1, 2))
        checks["historique R = derniere publication"] = len(daily) == 1 and daily[0]['risk_score'] == .2

for name, ok in checks.items():
    print("OK   " if ok else "ECHEC", name)
raise SystemExit(0 if all(checks.values()) else 1)
