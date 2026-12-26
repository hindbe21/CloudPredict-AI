import json
from datetime import date
from pathlib import Path

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st
import db
import ui

BACKBLAZE = {"cloudpredict.metrics.raw", "cloudpredict.metrics.multiday-v1"}
TECHNICAL = {"cloudpredict.metrics.inference-demo", "cloudpredict.metrics.validation-20261217", "cloudpredict.metrics.resilience-20261217"}


def campaign_type(topic):
    return "Rejeu Backblaze" if topic in BACKBLAZE else "Validation technique" if topic in TECHNICAL else "Non classée"


def alert_warning():
    path = Path(__file__).with_name("ml_results") / "evaluation.json"
    try:
        audit = json.loads(path.read_text(encoding="utf-8"))["reconstructed_test"]
        tp, fp = audit["tp"], audit["fp"]
    except (OSError, ValueError, KeyError):
        return "Fiabilité des alertes : audit indisponible."
    return (f"Sur le Test audité (décembre, par disque/jour), {tp} alertes sur {tp + fp} "
            f"({100 * tp / (tp + fp):.2f} %) précédaient une panne observée sous 7 jours. "
            "Ce taux ne décrit pas la sélection affichée.")


def show():
    st.subheader("Disques à examiner")
    st.caption("Relevés Backblaze rejoués, modèle expérimental. Une alerte n’est pas une panne confirmée.")
    try:
        options = db.options()
        if not options["total"]:
            st.info("Aucune prédiction enregistrée.")
            return
        topics = [t for t in options["kafka_topic"] if t in BACKBLAZE]
        if not topics:
            st.info("Aucune campagne Backblaze disponible. Les essais sont consultables dans Validation technique.")
            return
        a, b, period_col = st.columns([2, 1.4, 1.8])
        topic = a.selectbox("Campagne Backblaze", topics, key="disk_campaign")
        version = b.selectbox("Modèle appliqué", options["model_version"], key="disk_version")
        bounds = db.campaign_bounds(topic, version)
        if not all(bounds):
            st.info("Aucun relevé daté pour cette campagne et cette version.")
            return
        period = period_col.date_input("Période des relevés", value=tuple(bounds), format="DD/MM/YYYY", key=f"disk_period_{topic}_{version}")
        if len(period) != 2:
            st.info("Choisir le début et la fin de la période.")
            return
        left, right = st.columns(2)
        decision = left.selectbox("Décision au dernier relevé disponible", ["Toutes", "Alerte au dernier relevé", "Alerte passée seulement", "Sans alerte au dernier relevé", "Dernier relevé invalide"], key="disk_decision", help="Alerte passée : dernier relevé valide sans alerte, mais un ancien jour signalé. Les derniers rejets sont séparés.")
        serial = right.text_input("Numéro de série exact", key="disk_serial", placeholder="Tous les disques")
        summary, rows = db.disk_overview(topic, version, *period, decision=decision, serial=serial)
    except psycopg2.errors.QueryCanceled:
        st.error("Le calcul de la vue dépasse le délai SQL. Réduire la période ou rechercher un disque ; cela ne signifie pas que PostgreSQL est arrêté.")
        return
    except psycopg2.Error:
        st.error("Consultation des disques indisponible : vérifier PostgreSQL.")
        return
    cards = st.columns(4)
    for card, label, value in zip(cards,
            ["Disques avec relevé daté", "Alerte au dernier relevé", "Au moins un jour en alerte", "Rejets datés dans la période"],
            [summary["disks"], summary["latest_alerts"], summary["ever_alerts"], summary["invalids"]]):
        card.metric(label, ui.number(value))
    st.warning(alert_warning())
    if period[0] <= date(2025, 10, 31) and period[1] >= date(2025, 10, 1):
        st.caption("Octobre appartient à Train : cette sélection n’est pas une évaluation indépendante.")
    with st.expander("Périmètre des compteurs"):
        st.write("Compteurs avant filtre de décision. Une publication retenue par disque et date ; les événements bruts restent disponibles dans le détail.")
        st.write(f"{ui.number(summary['observations'])} événements ; {summary['undated']} sans date, exclus du classement temporel. Identifiants absents exclus des disques.")
    if not rows:
        st.info("Aucun disque pour cette sélection.")
        return
    frame = pd.DataFrame(rows).rename(columns={"serial_number": "Disque", "disk_model": "Modèle matériel", "event_date": "Dernier relevé disponible", "risk_score": "Dernier score", "alert": "Alerte au dernier relevé", "status": "État du relevé", "threshold": "Seuil", "model_version": "Version", "alerts": "Jours en alerte", "observations": "Jours relevés"})
    shown = frame.copy()
    shown.insert(1, "Décision", [ui.decision_label(r["alert"], r["status"]) for r in rows])
    st.caption(f"{ui.number(summary['filtered_disks'])} résultats, 250 affichés au maximum. Alertes au dernier relevé en premier.")
    st.dataframe(shown.style.map(ui.decision_style, subset=["Décision"]), hide_index=True, use_container_width=True, height=360,
                 column_order=["Disque", "Décision", "Dernier score", "Jours en alerte", "Dernier relevé disponible", "Modèle matériel"],
                 column_config={"Dernier score": st.column_config.ProgressColumn(min_value=0, max_value=1, format="%.4f"),
                                "Dernier relevé disponible": st.column_config.DateColumn("Dernier relevé", format="DD/MM/YYYY")})
    st.download_button("Exporter les disques affichés", frame.to_csv(index=False).encode("utf-8-sig"), file_name="disques_a_examiner.csv", mime="text/csv")

    split, detail = st.columns([1, 2])
    with split:
        st.markdown("#### Dernières décisions")
        segments = pd.DataFrame([
            {"Décision": "Alerte", "Disques": summary['latest_alerts']},
            {"Décision": "Sans alerte", "Disques": summary['disks']-summary['latest_alerts']-summary['latest_invalids']},
            {"Décision": "Rejet", "Disques": summary['latest_invalids']},
        ])
        segments["texte"] = segments["Disques"].map(ui.number)
        order = ["Alerte", "Sans alerte", "Rejet"]
        bars = alt.Chart(segments).encode(
            y=alt.Y("Décision:N", sort=order, title=None),
            x=alt.X("Disques:Q", axis=None, scale=alt.Scale(domainMax=max(1, int(segments["Disques"].max())) * 1.3)))
        color = alt.Color("Décision:N", scale=alt.Scale(domain=order, range=[ui.ORANGE, ui.TEAL, ui.GREY]), legend=None)
        ui.chart(bars.mark_bar(cornerRadiusEnd=4).encode(color=color, tooltip=["Décision:N", "Disques:Q"])
                 + bars.mark_text(align="left", dx=6, fontSize=14).encode(text="texte:N"), height=190)
        st.caption("Tous les disques de la sélection, avant filtre de décision.")
    with detail:
        st.markdown("#### Évolution d’un disque")
        selected = st.selectbox("Historique d’un disque affiché", [r["serial_number"] for r in rows], key="disk_history_select", label_visibility="collapsed")
        try:
            history = db.disk_daily(selected, topic, version, *period)
        except psycopg2.Error:
            st.error("Historique indisponible.")
            return
        hist = pd.DataFrame(history)
        dated = hist.dropna(subset=["risk_score"])
        if not dated.empty:
            dated = dated.assign(decision=[ui.decision_label(a, s) for a, s in zip(dated["alert"], dated["status"])])
            points = alt.Chart(dated).mark_point(filled=True, size=110, opacity=1).encode(
                x=alt.X("event_date:T", title="Date du relevé", axis=alt.Axis(format="%d/%m", tickCount=5), scale=alt.Scale(padding=16)),
                y=alt.Y("risk_score:Q", title="Score retenu", scale=alt.Scale(domain=[0, 1.05])),
                color=alt.Color("decision:N", scale=alt.Scale(domain=["Alerte", "Sans alerte"], range=[ui.ORANGE, ui.TEAL]), legend=alt.Legend(title=None, orient="top")),
                tooltip=[alt.Tooltip("event_date:T", title="Date"), alt.Tooltip("risk_score:Q", title="Score"), alt.Tooltip("threshold:Q", title="Seuil")])
            rule = alt.Chart(dated[["threshold"]].drop_duplicates()).mark_rule(strokeDash=[6, 4], color=ui.ORANGE).encode(y="threshold:Q")
            ui.chart(points + rule, height=220)
        st.caption("Un score par jour. Pointillés : seuil. Les jours rejetés n’ont pas de point.")
    with st.expander("Relevés du disque"):
        st.dataframe(hist.rename(columns={"event_date": "Date", "risk_score": "Score", "threshold": "Seuil", "alert": "Alerte", "status": "État"}), hide_index=True, use_container_width=True)


def technical():
    st.subheader("Validation technique de la chaîne")
    st.caption("Inventaire SQL et essais archivés · Pas de supervision en direct")
    try:
        inventory = db.campaign_inventory()
    except psycopg2.Error:
        st.error("Inventaire PostgreSQL indisponible.")
        return
    if inventory:
        frame = pd.DataFrame(inventory)
        frame["Type de campagne"] = frame["kafka_topic"].map(campaign_type)
        st.dataframe(frame, hide_index=True, use_container_width=True, column_config={
            "kafka_topic": "Topic Kafka", "model_version": "Version", "observations": "Observations",
            "invalids": "Rejets", "last_insert": st.column_config.DatetimeColumn("Dernière insertion (UTC)", format="DD/MM/YYYY HH:mm")},
            column_order=["Type de campagne", "kafka_topic", "observations", "invalids", "last_insert", "model_version"])
    st.markdown("#### Essais documentés du 17 décembre 2026")
    st.markdown("| Essai | Résultat |\n| --- | --- |\n| Trois applications simultanées | 10 événements rapprochés ; troisième worker temporaire nécessaire |\n| Perte d’un exécutant | Réallocation sur l’autre worker ; événements injectés ensuite traités |\n| PostgreSQL indisponible | Reprise du même transfert après rétablissement ; huit événements conservés |\n| Messages invalides | Trois rejets sans score ni décision, cinq entrées valides |\n| Transfert historique | 516 851 prédictions transférées ; réexécution du checkpoint sans doublon supplémentaire |\n")
    with st.expander("Limites et preuves"):
        st.write("Pas de coupure validée pendant un commit, pas de redémarrage automatique du driver après crash ni d’installation testée sur un autre PC. Résultats archivés, pas de supervision en direct.")
        st.code("docs/validation_finale.md\ndocs/tests_resilience.md\ndocs/preuves/livrable3/aya/")
