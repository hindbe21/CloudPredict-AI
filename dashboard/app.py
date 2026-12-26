"""Supervision locale des predictions et des KPI reels de PostgreSQL."""
from datetime import datetime, timezone
import altair as alt
import pandas as pd
import psycopg2
import streamlit as st
import db
import ml_evaluation
import ml_compact
import disk_view
import ui


st.set_page_config(page_title="CloudPredict AI · Supervision", page_icon="💽", layout="wide",
                   initial_sidebar_state="collapsed")
ui.header()

with st.sidebar:
    st.markdown("### Espace de supervision")
    auto_refresh = st.toggle("Actualisation automatique", value=False)
    st.caption("Toutes les dix secondes, tant que la page est ouverte.")
    st.divider()
    st.markdown("**Données Backblaze Q4 2025**")
    st.caption("Rejeu historique · Octobre à décembre 2025")
    st.markdown("**Modèle expérimental**")
    st.caption("Seuil 0,99 · Scores non calibrés")
    st.divider()
    st.caption("Consultation en lecture seule · PostgreSQL")


number = ui.number
plot = ui.chart


def reset_filters(first, last):
    st.session_state.update(versions=[], status="Toutes", serial="", disk_detail="")
    if first and last:
        st.session_state["period"] = (first, last)


def only_alerts():
    st.session_state["status"] = "Alertes"


def formatted_rows(records):
    return pd.DataFrame(records).rename(columns={
        "event_date": "Date", "serial_number": "Disque", "disk_model": "Modèle",
        "risk_score": "Score", "prediction": "Prédiction", "alert": "Alerte",
        "status": "Statut", "model_version": "Version", "threshold": "Seuil",
        "kafka_topic": "Topic", "kafka_partition": "Partition", "kafka_offset": "Offset",
        "inserted_at": "Insertion UTC",
    })


@st.fragment(run_every="10s" if auto_refresh else None)
def dashboard():
    try:
        choices = db.options()
    except psycopg2.Error:
        st.error("Connexion PostgreSQL indisponible. Vérifie le service postgres et la configuration locale.")
        return
    if not choices["total"]:
        st.info("Aucune prédiction enregistrée. Lance le transfert HDFS vers PostgreSQL, puis actualise cette page.")
        return
    heading, actions = st.columns([3, 2])
    heading.subheader("Détail par observation")
    with actions:
        refresh, reset = st.columns(2)
        refresh.button("Actualiser", use_container_width=True)
        reset.button("Réinitialiser les filtres", on_click=reset_filters,
                     args=(choices["first_day"], choices["last_day"]), use_container_width=True)
    with st.expander("Choisir la campagne et la période", expanded=True):
        category = st.radio("Type de campagne pour le détail", ["Backblaze", "Validation technique", "Non classée"], horizontal=True)
        cols = st.columns([2, 2, 1.5])
        allowed = [t for t in choices["kafka_topic"] if disk_view.campaign_type(t) == {"Backblaze": "Rejeu Backblaze", "Validation technique": "Validation technique", "Non classée": "Non classée"}[category]]
        if not allowed:
            st.info("Aucune campagne de cette catégorie.")
            return
        if st.session_state.get("topic") not in allowed:
            st.session_state.pop("topic", None)
        topics = [cols[0].selectbox("Campagne (topic Kafka)", allowed, key="topic")]
        versions = cols[1].multiselect("Version du modèle", choices["model_version"], key="versions", placeholder="Toutes les versions")
        status = cols[2].selectbox("Décision", ["Toutes", "Alertes", "Sans alerte", "Entrées invalides"], key="status")
        left, right = st.columns(2)
        if choices["first_day"] and choices["last_day"]:
            period = left.date_input("Dates des observations", value=(choices["first_day"], choices["last_day"]), key="period", format="DD/MM/YYYY")
            if len(period) != 2:
                st.info("Sélectionne une date de début et une date de fin.")
                return
            first, last = period
        else:
            first = last = None
        serial = right.text_input("Numéro de série exact", key="serial", placeholder="Rechercher un disque")
        st.caption("Événements bruts, rejeux compris, d’une seule campagne. Les rejets sans date restent visibles.")
    try:
        scope = (versions, topics, first, last, status, serial)
        summary, daily, models, records = db.snapshot(*scope)
        histogram, alerts, disks = db.analytics(*scope) if summary["observations"] else ([], [], [])
    except psycopg2.Error:
        st.error("Lecture des prédictions impossible. Vérifie la table predictions et les logs du service.")
        return
    cards = st.columns(4)
    for card, label, value, help_text in zip(cards,
        ["Observations", "Disques distincts", "Observations en alerte", "Entrées invalides"],
        [summary["observations"], summary["disks"], summary["alerts"], summary["invalids"]],
        ["Tous les événements correspondant aux filtres, y compris les rejeux à nouveaux offsets.",
         "Nombre de numéros de série différents dans la sélection.",
         "Décisions positives du modèle, pas des pannes confirmées.",
         "Entrées conservées sans prédiction après les contrôles de qualité."]):
        card.metric(label, number(value), help=help_text)
    if not records:
        st.info("Aucun résultat pour ces filtres.")
        return
    thresholds = ", ".join(f"{v:g}" for v in (summary["thresholds"] or []))
    rate = 100 * summary["alerts"] / summary["observations"]
    st.caption(f"{number(summary['alerted_disks'])} disques avec au moins une alerte · "
               f"Taux d’alerte : {rate:.2f} % · Seuil(s) : {thresholds} · "
               f"Dernière insertion : {summary['last_insert']:%d/%m/%Y %H:%M} UTC")

    overview, alert_tab, data_tab = st.tabs(["Vue d’ensemble", "Examiner les alertes", "Toutes les observations"])
    with overview:
        left, right = st.columns(2)
        with left:
            st.markdown("#### Activité par date")
            metric = st.selectbox("Mesure affichée", ["Observations", "Alertes"], key="timeline_metric", label_visibility="collapsed")
            chart = pd.DataFrame(daily)
            chart = chart[chart["date"].notna()]
            if not chart.empty:
                field = "observations" if metric == "Observations" else "alerts"
                plot(alt.Chart(chart).mark_bar(color="#087e8b" if field == "observations" else "#d96b36", cornerRadiusTopLeft=4, cornerRadiusTopRight=4).encode(
                    x=alt.X("date:T", title="Date du relevé", axis=alt.Axis(format="%d/%m", tickCount=6)),
                    y=alt.Y(f"{field}:Q", title=metric),
                    tooltip=[alt.Tooltip("date:T", title="Date"), alt.Tooltip("observations:Q", title="Observations"), alt.Tooltip("alerts:Q", title="Alertes")],
                ))
            else:
                st.info("Pas de date valide dans cette sélection.")
        with right:
            st.markdown("#### Distribution des scores")
            if histogram:
                counts = {r["bucket"]: r["observations"] for r in histogram}
                bins = pd.DataFrame([{"interval": f"{i/10:.1f}–{(i+1)/10:.1f}", "observations": counts.get(i, 0)} for i in range(10)])
                plot(alt.Chart(bins).mark_bar(color="#4569a5", cornerRadiusTopLeft=3, cornerRadiusTopRight=3).encode(
                    x=alt.X("interval:N", sort=None, title="Score de classe positive", axis=alt.Axis(labelAngle=-35)),
                    y=alt.Y("observations:Q", title="Observations"),
                    tooltip=[alt.Tooltip("interval:N", title="Intervalle"), alt.Tooltip("observations:Q", title="Observations")],
                ))
                st.caption("Calcul sur toute la sélection, sans les entrées rejetées. Un score élevé reste une sortie du modèle expérimental.")
            else:
                st.info("Aucun score disponible pour cette sélection.")
        with st.expander("Modèles de disques représentés"):
            frame = pd.DataFrame(models).rename(columns={"disk_model": "Modèle", "observations": "Observations"})
            st.dataframe(frame, hide_index=True, use_container_width=True)
            st.caption("Les dix modèles les plus représentés dans la sélection.")

    with alert_tab:
        st.markdown("#### Observations à examiner")
        st.caption("Les alertes sont classées par score décroissant. Plusieurs alertes peuvent concerner le même disque.")
        st.button("Filtrer toute la vue sur les alertes", on_click=only_alerts)
        if alerts:
            st.dataframe(formatted_rows(alerts), hide_index=True, use_container_width=True,
                         column_order=["Disque", "Score", "Date", "Modèle", "Version", "Seuil", "Topic", "Partition", "Offset"],
                         column_config={"Score": st.column_config.ProgressColumn(min_value=0, max_value=1, format="%.4f")})
            st.caption("Les 200 observations en alerte aux scores les plus élevés, selon les filtres actifs.")
        else:
            st.info("Aucune alerte pour ces filtres. Cela ne garantit pas l’absence de panne.")
        st.markdown("#### Suivre un disque")
        available = [""] + [r["serial_number"] for r in disks]
        if st.session_state.get("disk_detail", "") not in available:
            st.session_state["disk_detail"] = ""
        selected = st.selectbox("Disque à examiner", available, key="disk_detail",
                                format_func=lambda value: value or "Sélectionner un disque")
        st.caption("Cette vue montre le maximum des événements bruts, rejeux compris. Liste limitée à 100 disques, classés par nombre d’alertes puis score maximal. Utilise la recherche exacte en haut pour un autre disque.")
        if selected:
            try:
                history = db.disk_history(selected, versions, topics, first, last)
            except psycopg2.Error:
                st.error("Historique du disque indisponible.")
                return
            history_frame = pd.DataFrame(history)
            dated = history_frame[history_frame["event_date"].notna() & history_frame["max_score"].notna()]
            if not dated.empty:
                trace = alt.Chart(dated).mark_line(point=True).encode(
                    x=alt.X("event_date:T", title="Date du relevé"),
                    y=alt.Y("max_score:Q", title="Score maximal", scale=alt.Scale(domain=[0, 1])),
                    color=alt.Color("model_version:N", title="Version"),
                    tooltip=["event_date:T", "max_score:Q", "observations:Q", "alerts:Q"],
                )
                rule = alt.Chart(dated[["threshold"]].drop_duplicates()).mark_rule(color="#d96b36", strokeDash=[6, 4]).encode(y="threshold:Q")
                plot(trace + rule)
            st.caption("Maximum par date et version ; pointillés : seuil enregistré. L’historique inclut toutes les décisions du disque dans la période et les campagnes sélectionnées.")
            st.dataframe(history_frame.rename(columns={"event_date": "Date", "max_score": "Score maximal", "observations": "Observations", "alerts": "Alertes", "model_version": "Version", "threshold": "Seuil"}), hide_index=True, use_container_width=True)

    with data_tab:
        frame = formatted_rows(records)
        shown = frame.copy()
        shown.insert(0, "Décision", [ui.decision_label(r["alert"], r["status"]) for r in records])
        first_columns = ["Décision", "Disque", "Score", "Date", "Modèle"]
        st.dataframe(shown.style.map(ui.decision_style, subset=["Décision"]), hide_index=True, use_container_width=True,
                     column_order=first_columns + [c for c in frame.columns if c not in first_columns + ["Alerte", "Prédiction", "Statut"]],
                     column_config={"Score": st.column_config.ProgressColumn(min_value=0, max_value=1, format="%.4f")})
        st.download_button("Exporter les observations affichées", frame.to_csv(index=False).encode("utf-8-sig"),
                           file_name="cloudpredict_predictions.csv", mime="text/csv")
        st.caption("Tableau et export : 500 dernières lignes filtrées. Les compteurs et graphiques portent sur toute la sélection.")
    st.caption("Lecture PostgreSQL · " + datetime.now(timezone.utc).strftime("%d/%m/%Y à %H:%M:%S UTC"))


@st.fragment(run_every="10s" if auto_refresh else None)
def historical_kpi():
    st.subheader("Historique et pannes observées")
    st.caption("Relevés historiques · failure = 1 · Indépendants des alertes ML")
    try:
        datasets = db.kpi_datasets()
        if not datasets:
            st.info("Aucun KPI historique exporté. Cette vue sera alimentée par le programme batch de Hind.")
            return
        dataset = st.selectbox("Jeu de données historique", datasets, key="kpi_dataset")
        records = db.kpi_snapshot(dataset)
    except psycopg2.Error:
        st.error("Les KPI historiques ne sont pas accessibles pour le moment.")
        return
    global_rows = [r for r in records if r["scope"] == "global"]
    if not global_rows:
        st.info("Aucun résultat global pour ce jeu de données.")
        return
    item, metrics = global_rows[0], global_rows[0]["metrics"]
    cards = st.columns(4)
    for card, label, key in zip(cards,
            ["Observations historiques", "Disques distincts", "Relevés avec panne (failure = 1)"],
            ["observations", "disques_distincts", "observations_avec_panne"]):
        card.metric(label, number(metrics[key]))
    cards[3].metric("Observations avec panne (%)", f"{float(metrics['pct_observations_avec_panne']):.4f}")
    daily = pd.DataFrame([r["metrics"] for r in records if r["scope"] == "par_jour"])
    models = pd.DataFrame([r["metrics"] for r in records if r["scope"] == "par_modele"])
    st.caption(f"{len(daily)} dates · {len(models)} modèles · Export du {item['exported_at']:%d/%m/%Y à %H:%M} UTC")
    left, right = st.columns(2)
    with left:
        st.markdown("#### Pannes constatées par date")
        if not daily.empty:
            daily = daily.sort_values("date")
            peak = int(daily["observations_avec_panne"].max())
            ticks = list(range(peak + 1)) if peak <= 10 else alt.Undefined
            plot(alt.Chart(daily).mark_bar(color=ui.ORANGE).encode(
                x=alt.X("date:T", title="Date", axis=alt.Axis(format="%d/%m", tickCount=6)),
                y=alt.Y("observations_avec_panne:Q", title="Relevés avec panne", axis=alt.Axis(values=ticks, format="d", tickMinStep=1)),
                tooltip=["date:T", "observations:Q", "observations_avec_panne:Q"],
            ))
    with right:
        st.markdown("#### Modèles les plus représentés")
        if not models.empty:
            top = models.sort_values("observations", ascending=False).head(12)
            plot(alt.Chart(top).mark_bar(color="#087e8b", cornerRadiusEnd=3).encode(
                y=alt.Y("modele:N", sort="-x", title=None, axis=alt.Axis(labelOverlap=False, labelLimit=220)),
                x=alt.X("observations:Q", title="Observations"),
                tooltip=["modele:N", "observations:Q", "disques_distincts:Q", "observations_avec_panne:Q"],
            ), height=340)
    with st.expander("Consulter et exporter les résultats complets"):
        st.markdown("**Par date**")
        labels = {"date": "Date", "modele": "Modèle", "observations": "Observations",
                  "disques_distincts": "Disques distincts", "observations_avec_panne": "Avec panne",
                  "pct_observations_avec_panne": "Avec panne (%)"}
        st.dataframe(daily, hide_index=True, use_container_width=True, column_config=labels)
        st.markdown("**Par modèle**")
        if not models.empty:
            st.dataframe(models.sort_values("observations", ascending=False), hide_index=True, use_container_width=True, column_config=labels)
        st.download_button("Exporter les KPI quotidiens", daily.to_csv(index=False).encode("utf-8-sig"),
                           file_name=f"cloudpredict_kpi_{dataset}.csv", mime="text/csv")
        st.caption(f"Source des agrégats : {item['source_path']}")


@st.fragment(run_every="10s" if auto_refresh else None)
def disks_dashboard():
    disk_view.show()


predictions_tab, historical_tab, evaluation_tab, technical_tab = st.tabs(["Prédictions par disque", "Historique des données", "Évaluation ML", "Validation technique"])
with predictions_tab:
    disk_tab, observation_tab = st.tabs(["Disques à examiner", "Détail par observation"])
    with disk_tab:
        disks_dashboard()
    with observation_tab:
        dashboard()
with evaluation_tab:
    ml_summary, ml_detail = st.tabs(["Vue synthétique", "Protocole et résultats détaillés"])
    with ml_summary:
        ml_compact.show()
    with ml_detail:
        ml_evaluation.show()
with historical_tab:
    historical_kpi()
with technical_tab:
    disk_view.technical()
    with st.expander("Définitions et lecture des résultats"):
        st.subheader("Ce que montre cette démonstration")
        st.write("Le pipeline reconstruit produit un score à partir des mesures SMART d’un relevé. Les décisions stockées utilisent un seuil fixé à 0,99, sans ajustement depuis les démonstrations.")
        st.markdown("""
    | Élément | Comment le lire |
    | --- | --- |
    | Observation | Un événement Kafka pour un disque et une date ; un rejeu crée un nouvel offset. |
    | Alerte | Une décision positive du modèle ; ce n’est pas une panne confirmée. |
    | Disque en alerte | Un numéro de série avec au moins une observation signalée dans la sélection. |
    | Score | Une sortie du classificateur pondéré, sans calibration en probabilité réelle. |
    | Panne historique | Le champ `failure` du relevé, distinct de la cible future à sept jours. |
    | `v1_reconstructed` | Artefact reconstruit et audité séparément sur Test ; résultats disponibles dans Évaluation ML. |
    """)
        st.info("Les filtres et graphiques servent à explorer les données. Ils ne modifient ni les prédictions, ni le modèle, ni son seuil.")
