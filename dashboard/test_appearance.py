"""Tests d'affichage sans base : reponses FICTIVES simulees, aucune donnee reelle."""
from datetime import date
from unittest.mock import patch
from streamlit.testing.v1 import AppTest
import ui

assert ui.decision_label(None, "invalid_input") == "Rejet"
assert ui.decision_label(True, "scored") == "Alerte"
assert ui.decision_label(False, "scored") == "Sans alerte"
assert ui.decision_label(None, "autre") == "Non déterminé"

day = date(2025, 11, 1)
row = dict(serial_number="FICTIF", disk_model="M", event_date=day, risk_score=None, alert=None,
           status="invalid_input", threshold=.99, model_version="v", alerts=1, observations=2)
summary = dict(disks=1, latest_alerts=0, latest_invalids=1, ever_alerts=1, invalids=1,
               undated=0, observations=2, filtered_disks=1)
daily = [dict(event_date=day, risk_score=None, threshold=.99, alert=None, status="invalid_input")]

SCRIPT = "import disk_view\ndisk_view.show()"
with patch("db.options", return_value=dict(total=2, kafka_topic=["cloudpredict.metrics.raw"], model_version=["v"])), \
     patch("db.campaign_bounds", return_value=(day, day)), \
     patch("db.disk_overview", return_value=(summary, [row])), \
     patch("db.disk_daily", return_value=daily):
    app = AppTest.from_string(SCRIPT, default_timeout=30).run()
    assert not app.exception, app.exception
    shown = app.dataframe[0].value
    assert list(shown["Décision"]) == ["Rejet"], "Un rejet ne doit pas paraitre sans alerte."
    # st.warning appartient au corps principal, pas a un panneau repliable
    assert any("Test audité" in w.value for w in app.warning)
    assert not any("Test audité" in w.value for e in app.expander for w in e.warning)
    assert [m.value for m in app.metric] == ["1", "0", "1", "1"]
print("APPEARANCE TEST OK : libelles de decision, rejet visible, avertissement hors panneau, compteurs")
