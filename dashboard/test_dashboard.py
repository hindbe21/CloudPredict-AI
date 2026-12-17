"""Integration en lecture seule avec la base locale et Streamlit AppTest."""
from contextlib import closing
from unittest.mock import patch
import psycopg2
from streamlit.testing.v1 import AppTest
import db


def main():
    choices = db.options()
    assert choices["total"] > 0, "Ce test attend les predictions de demonstration."
    summary, _, _, _ = db.snapshot([], [], choices["first_day"], choices["last_day"])
    histogram, alerts, disks = db.analytics([], [], choices["first_day"], choices["last_day"])
    assert sum(r["observations"] for r in histogram) == summary["observations"] - summary["invalids"]
    assert all(r["risk_score"] > r["threshold"] for r in alerts)
    app = AppTest.from_file("app.py", default_timeout=30).run()
    assert not app.exception, app.exception
    assert app.metric[0].value == f"{summary['observations']:,}".replace(",", " ")
    assert app.metric[1].value == f"{summary['disks']:,}".replace(",", " ")
    if db.kpi_datasets():
        assert any(m.label == "Observations historiques" for m in app.metric)
    if disks:
        serial = disks[0]["serial_number"]
        app.selectbox(key="disk_detail").set_value(serial).run()
        assert not app.exception, app.exception
        history = db.disk_history(serial, [], [], choices["first_day"], choices["last_day"])
        assert sum(r["observations"] for r in history) == disks[0]["observations"]
    expected_alerts = db.snapshot([], [], choices["first_day"], choices["last_day"], status="Alertes")[0]
    app.selectbox(key="status").set_value("Alertes").run()
    assert not app.exception, app.exception
    assert app.metric[0].value == f"{expected_alerts['observations']:,}".replace(",", " ")
    reset = next(button for button in app.button if button.label == "Réinitialiser les filtres")
    reset.click().run()
    assert not app.exception, app.exception
    assert app.metric[0].value == f"{summary['observations']:,}".replace(",", " ")
    app.text_input(key="serial").set_value("' OR 1=1 --").run()
    assert not app.exception
    assert app.metric[0].value == "0", "Le filtre doit rester une valeur SQL parametree."
    assert any("Aucun résultat" in item.value for item in app.info)
    with patch("db.options", return_value={"total": 0}):
        empty = AppTest.from_file("app.py", default_timeout=30).run()
        assert not empty.exception
        assert any("Aucune prédiction" in item.value for item in empty.info)
    with patch("db.options", side_effect=psycopg2.OperationalError("synthetic unavailable")):
        unavailable = AppTest.from_file("app.py", default_timeout=30).run()
        assert not unavailable.exception
        assert len(unavailable.error) == 1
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
