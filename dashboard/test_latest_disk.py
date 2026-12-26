from datetime import date
from unittest.mock import patch
import psycopg2
import db


def fixture():
    conn = psycopg2.connect()
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("""CREATE TEMP TABLE predictions (serial_number text, disk_model text,
            event_date date, kafka_timestamp timestamptz, inserted_at timestamp, kafka_topic text, model_version text,
            kafka_partition integer, kafka_offset bigint, risk_score float,
            alert boolean, status text, is_invalid boolean, threshold float)""")
        cur.execute("""INSERT INTO predictions (serial_number,disk_model,event_date,inserted_at,kafka_topic,model_version,kafka_partition,kafka_offset,risk_score,alert,status,is_invalid,threshold) VALUES
            ('A','disk','2025-01-01',now(),'test','v',0,0,.999,true,'scored',false,.99),
            ('A','disk','2025-01-02',now(),'test','v',0,1,.2,false,'scored',false,.99),
            ('B','disk','2025-01-01',now(),'test','v',0,2,.999,true,'scored',false,.99),
            ('B','disk','2025-01-03',now(),'test','v',0,3,NULL,NULL,'invalid_input',true,.99),
            ('A','disk',NULL,now(),'test','v',0,4,NULL,NULL,'invalid_input',true,.99),
            ('','disk','2025-01-02',now(),'test','v',0,5,NULL,NULL,'invalid_input',true,.99)""")
    conn.set_session(readonly=True, autocommit=True)
    return conn


with patch('db.connection', side_effect=fixture):
    summary, rows = db.disk_overview('test','v',date(2025,1,1),date(2025,1,3))
    assert summary['disks']==2 and summary['latest_alerts']==0 and summary['ever_alerts']==2
    assert summary['invalids']==2 and summary['undated']==1
    by_id={r['serial_number']:r for r in rows}
    assert by_id['A']['risk_score']==.2 and by_id['A']['alerts']==1
    assert by_id['B']['status']=='invalid_input' and by_id['B']['risk_score'] is None
    _, rows = db.disk_overview('test','v',date(2025,1,1),date(2025,1,3),'Alerte au dernier relevé')
    assert rows==[], 'Une ancienne alerte ne doit pas devenir la derniere decision.'
    _, rows = db.disk_overview('test','v',date(2025,1,1),date(2025,1,3),'Alerte passée seulement')
    assert [r['serial_number'] for r in rows]==['A'], 'Un rejet recent ne signifie pas absence d’alerte.'
print('LATEST DISK OK : derniere decision, ancienne alerte, rejets dates/non dates, identifiants absents')
