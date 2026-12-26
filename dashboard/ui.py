"""Presentation partagee : styles, formats et graphiques. Aucun calcul metier."""
import streamlit as st

NAVY, TEAL, ORANGE, GREY = "#142b44", "#0f6e78", "#b4531d", "#7d8a9b"

CSS = """<style>
.block-container {max-width:1360px; padding:3.5rem 2rem 3rem;}
.cp-hero {background:#142b44; color:#fff; border-radius:12px; padding:16px 22px; margin-bottom:8px;
 display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:6px 18px;}
.cp-hero h1 {color:#fff; font-size:1.6rem; padding:0; margin:0;}
.cp-hero p {color:#d8e6ef; margin:0; font-size:.95rem;}
h3 {font-size:1.35rem !important;} h4 {font-size:1.1rem !important;}
[data-testid="stMetric"] {background:#fff; border:1px solid #d9e2ea; border-top:3px solid #0f6e78;
 border-radius:10px; padding:12px 16px; height:100%;}
[data-testid="stMetricValue"] {font-variant-numeric:tabular-nums; font-size:1.8rem;}
[data-testid="stMetricLabel"] p {font-size:.9rem; white-space:normal; color:#405670;}
[data-testid="stTabs"] button p {font-size:1rem;}
[data-testid="stExpander"] {background:#fff;}
@media(max-width:700px) {
 .block-container {padding-left:1rem; padding-right:1rem;}
 /* KPI sur deux colonnes au lieu d'une longue pile */
 [data-testid="stHorizontalBlock"]:has([data-testid="stMetric"]) {flex-wrap:wrap; gap:.6rem;}
 [data-testid="stHorizontalBlock"]:has([data-testid="stMetric"]) > [data-testid="stColumn"]
   {min-width:calc(50% - .6rem) !important; flex:1 1 calc(50% - .6rem) !important;}
 [data-testid="stMetricValue"] {font-size:1.45rem;}
}
</style>"""


def header():
    st.markdown(CSS, unsafe_allow_html=True)
    st.markdown('<div class="cp-hero"><h1>CloudPredict AI</h1>'
                '<p>Rejeu historique Q4 2025, horizon de prédiction de 7 jours</p></div>',
                unsafe_allow_html=True)


def number(value):
    return f"{int(value):,}".replace(",", " ")


def decision_label(alert, status):
    """Un rejet n'est jamais presente comme une absence d'alerte."""
    if status == "invalid_input":
        return "Rejet"
    if status == "scored" and alert is not None:
        return "Alerte" if alert else "Sans alerte"
    return "Non déterminé"


def decision_style(value):
    return {"Alerte": "background-color:#fbe5d8;color:#8a3a0f;font-weight:600",
            "Rejet": "background-color:#e6eaf0;color:#3f4c5e;font-weight:600"}.get(value, "")


def chart(spec, height=260):
    st.altair_chart(spec.properties(height=height).configure_axis(
        labelFontSize=12, titleFontSize=13, gridColor="#e3eaf0", labelLimit=240
    ).configure_view(stroke=None), use_container_width=True)
