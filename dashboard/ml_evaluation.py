import json
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st
import ui


def show():
    st.subheader("Évaluation ML : des candidats au modèle intégré")
    st.write("Résultats d’évaluations sauvegardées, indépendants des filtres de campagnes. Aucun entraînement ni calcul Test n’est lancé depuis cette page.")
    path = Path(__file__).with_name("ml_results") / "evaluation.json"
    try:
        results = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        st.error("Les résultats ML sauvegardés sont indisponibles.")
        return
    st.dataframe(pd.DataFrame([
        {"Jeu": "Train", "Période 2025": "01/10–31/10", "Observations": 2066288, "Positives à 7 jours": 432},
        {"Jeu": "Validation", "Période 2025": "08/11–23/11", "Observations": 1075014, "Positives à 7 jours": 206},
        {"Jeu": "Test", "Période 2025": "01/12–24/12", "Observations": 1618193, "Positives à 7 jours": 133},
    ]), hide_index=True, use_container_width=True)
    with st.expander("Cible ML : ne pas confondre avec les pannes historiques"):
        st.write("La cible ML est failure_next_7_days. failure=1 marque le relevé du jour de la panne ; failure_next_7_days marque les relevés suivis d’une panne dans les 7 jours. Une même panne peut donc donner plusieurs positifs : les 18 pannes historiques et les 206 positifs de Validation ne se comparent pas.")
    st.markdown("#### 1. Candidats initiaux sur Validation")
    st.caption("Évaluation de Zohra : 1 075 014 observations, 206 positives et 39 disques positifs. Seuils par défaut, avant tuning ; résultats distincts du modèle final.")
    frame = pd.DataFrame(results["comparison"])
    labels = {"baseline_toujours_0": "Baseline : toujours 0", "logistic_regression": "Régression logistique", "random_forest": "Random Forest", "gbt": "GBT"}
    frame["modele"] = frame["modele"].map(labels)
    display = frame.copy()
    for col in ("accuracy", "precision", "rappel", "f1"):
        display[col] = display[col].map(lambda value: f"{value * 100:.4f} %")
    display = display.rename(columns={"modele": "Candidat", "accuracy": "Accuracy (%)", "precision": "Précision (%)", "rappel": "Rappel (%)", "f1": "F1 (%)", "roc_auc": "AUC-ROC", "pr_auc": "AUC-PR", "tn": "TN", "fp": "FP", "fn": "FN", "tp": "TP", "disques_detectes": "Disques détectés"})
    st.dataframe(display, hide_index=True, use_container_width=True)
    ui.chart(alt.Chart(frame).mark_bar(color=ui.TEAL).encode(
        x=alt.X("pr_auc:Q", title="AUC-PR Validation (pas un pourcentage d’accuracy)", axis=alt.Axis(tickCount=5, format=".3f", labelFlush=True)),
        y=alt.Y("modele:N", title=None, sort="-x"), tooltip=["modele:N", "pr_auc:Q"]), height=200)
    st.caption("La baseline a une accuracy élevée mais ne détecte aucun positif. Le fort déséquilibre impose aussi d’examiner précision, rappel et AUC-PR.")
    final = results["original_final_validation"]
    st.markdown("#### 2. Choix du modèle et du seuil sur Validation")
    st.write("Zohra a retenu la régression logistique optimisée : regParam=0,01, elasticNetParam=0,5, seuil=0,99. Les transformations sont apprises sur Train ; les choix sont faits sur Validation.")
    a, b, c = st.columns(3)
    a.metric("AUC-PR après tuning · Validation", f"{final['pr_auc']:.5f}")
    b.metric("Précision, original · Validation", f"{100 * final['precision']:.3f} %")
    c.metric("Rappel, original · Validation", f"{100 * final['rappel']:.2f} %")
    st.caption(f"Modèle original, Validation : TP={int(final['tp'])}, FP={int(final['fp'])}, FN={int(final['fn'])}, TN={int(final['tn'])} ; {int(final['disques_detectes'])}/39 disques positifs détectés. Ces métriques ne sont pas une nouvelle évaluation Validation de l’artefact reconstruit.")
    before = next(r for r in results["comparison"] if r["modele"] == "logistic_regression")
    st.markdown("**Effet du réglage (régression logistique, Validation)**")
    st.dataframe(pd.DataFrame([
        {"Réglage": label, "Fausses alertes": int(r["fp"]), "Positifs trouvés": int(r["tp"]),
         "Positifs manqués": int(r["fn"]), "Disques positifs détectés": f"{int(str(r['disques_detectes']).split('/')[0].split('.')[0])}/39"}
        for label, r in (("Avant (seuil par défaut)", before), ("Après tuning (seuil 0,99)", final))
    ]), hide_index=True, use_container_width=True)
    st.caption("Le réglage réduit les fausses alertes mais détecte moins de disques. Seuil choisi sur Validation : ces chiffres peuvent être optimistes.")
    audit = results["reconstructed_test"]
    st.markdown("#### 3. Audit Test du modèle réellement intégré")
    st.write(f"Artefact : {audit['artifact']} · Test : {f"{audit['observations']:,}".replace(",", " ")} observations, {audit['positives']} positives · du {audit['start']} au {audit['end']}.")
    a, b, c, d = st.columns(4)
    a.metric("Précision · Test reconstruit", f"{100 * audit['precision']:.3f} %")
    b.metric("Rappel · Test reconstruit", f"{100 * audit['recall']:.2f} %")
    c.metric("F1 · Test reconstruit", f"{100 * audit['f1']:.2f} %")
    d.metric("AUC-PR · Test reconstruit", f"{audit['pr_auc']:.5f}")
    st.dataframe(pd.DataFrame([
        {"Décision": "Alerte", "Positif réel": audit["tp"], "Négatif réel": audit["fp"]},
        {"Décision": "Pas d’alerte", "Positif réel": audit["fn"], "Négatif réel": audit["tn"]},
    ]), hide_index=True, use_container_width=True)
    prevalence = audit["positives"] / audit["observations"]
    st.write(f"Environ {audit['fp'] / audit['tp']:.0f} fausses alertes pour une alerte correcte. "
             f"Part de positifs dans le Test (repère AUC-PR d’un classement au hasard) : {prevalence:.5f}.")
    st.warning("Le modèle reste expérimental : beaucoup de fausses alertes et des pannes manquées. Les effectifs portent sur les observations disque/jour, pas les disques distincts. Ce Test avait déjà servi au modèle original ; cet audit séparé ne justifie aucun nouvel ajustement.")
    st.caption(f"Audit sauvegardé : {audit['evaluated_utc']} · seuil vérifié : {audit['threshold']} · AUC-ROC : {audit['roc_auc']:.5f}.")
    with st.expander("Provenance et export des évaluations"):
        st.write("Instantané des preuves versionnées du projet, embarqué dans l’image du dashboard ; aucune valeur n’est calculée à partir des KPI historiques.")
        for source in results["sources"]:
            st.code(source)
        st.code(audit["classifier_sha256"], language=None)
        st.download_button("Exporter les résultats ML sauvegardés", json.dumps(results, ensure_ascii=False, indent=2), file_name="cloudpredict_evaluations_ml.json", mime="application/json")
