"""Integration en lecture seule avec la base locale et Streamlit AppTest."""
from contextlib import closing
from unittest.mock import patch
import psycopg2
from streamlit.testing.v1 import AppTest
import db
from disk_view import BACKBLAZE


def main():
    choices = db.options()
    assert choices["total"] > 0, "Ce test attend les predictions de demonstration."
    summary, _, _, _ = db.snapshot([], [], choices["first_day"], choices["last_day"])
    histogram, alerts, disks = db.analytics([], [], choices["first_day"], choices["last_day"])
    assert sum(r["observations"] for r in histogram) == summary["observations"] - summary["invalids"]
    assert all(r["risk_score"] > r["threshold"] for r in alerts)
    topics = [t for t in choices["kafka_topic"] if t in BACKBLAZE][:1]
    summary, _, _, _ = db.snapshot([], topics, choices["first_day"], choices["last_day"])
    _, _, disks = db.analytics([], topics, choices["first_day"], choices["last_day"])
    app = AppTest.from_file("app.py", default_timeout=60).run()
    assert not app.exception, app.exception
    assert any(tab.label == "Évaluation ML" for tab in app.tabs)
    assert any(m.label == "Précision · Test reconstruit" and m.value == "0.624 %" for m in app.metric)
    assert any(m.label == "AUC-PR après tuning · Validation" and m.value == "0.03849" for m in app.metric)
    metric = lambda label: next(m.value for m in app.metric if m.label == label)
    assert metric("Observations") == f"{summary['observations']:,}".replace(",", " ")
    assert any(tab.label == "Validation technique" for tab in app.tabs)
    if db.kpi_datasets():
        assert any(m.label == "Observations historiques" for m in app.metric)
    if disks:
        serial = disks[0]["serial_number"]
        app.selectbox(key="disk_detail").set_value(serial).run()
        assert not app.exception, app.exception
        history = db.disk_history(serial, [], topics, choices["first_day"], choices["last_day"])
        assert sum(r["observations"] for r in history) == disks[0]["observations"]
    expected_alerts = db.snapshot([], topics, choices["first_day"], choices["last_day"], status="Alertes")[0]
    app.selectbox(key="status").set_value("Alertes").run()
    assert not app.exception, app.exception
    assert metric("Observations") == f"{expected_alerts['observations']:,}".replace(",", " ")
    reset = next(button for button in app.button if button.label == "Réinitialiser les filtres")
    reset.click().run()
    assert not app.exception, app.exception
    assert metric("Observations") == f"{summary['observations']:,}".replace(",", " ")
    app.text_input(key="serial").set_value("' OR 1=1 --").run()
    assert not app.exception
    assert metric("Observations") == "0", "Le filtre doit rester une valeur SQL parametree."
    assert any("Aucun résultat" in item.value for item in app.info)
    with patch("db.options", return_value={"total": 0}):
        empty = AppTest.from_file("app.py", default_timeout=30).run()
        assert not empty.exception
        assert any("Aucune prédiction" in item.value for item in empty.info)
    with patch("db.options", side_effect=psycopg2.OperationalError("synthetic unavailable")):
        unavailable = AppTest.from_file("app.py", default_timeout=30).run()
        assert not unavailable.exception
        assert len(unavailable.error) >= 1
    with closing(db.connection()) as conn, conn.cursor() as cur:
        try:
            cur.execute("UPDATE predictions SET threshold = threshold WHERE false")
        except psycopg2.errors.ReadOnlySqlTransaction:
            pass
        else:
            raise AssertionError("La session dashboard doit etre en lecture seule.")
    print("DASHBOARD TEST OK: SQL counts, histogram, alert filters, disk history, reset, empty/unavailable states, read-only session")


if __name__ == "__main__":
    main()
