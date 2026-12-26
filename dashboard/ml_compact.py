import json
from pathlib import Path
import altair as alt
import pandas as pd
import streamlit as st
import ui


def show():
    st.subheader("Performance du modèle")
    st.caption("Modèle v1_reconstructed, seuil 0,99. Résultats archivés du Test, du 1er au 24 décembre 2025.")
    try:
        data = json.loads((Path(__file__).with_name('ml_results')/'evaluation.json').read_text(encoding='utf-8'))
    except (OSError, ValueError):
        st.error("Résultats ML indisponibles.")
        return
    audit = data['reconstructed_test']
    for col, label, value in zip(st.columns(4),
            ['Précision · Test reconstruit','Rappel · Test reconstruit','F1 · Test reconstruit','AUC-PR · Test reconstruit'],
            [f"{audit['precision']*100:.3f} %",f"{audit['recall']*100:.2f} %",f"{audit['f1']*100:.2f} %",f"{audit['pr_auc']:.5f}"]):
        col.metric(label,value)
    st.warning(f"Modèle expérimental : {ui.number(audit['fp'])} fausses alertes pour {audit['tp']} alertes correctes, "
               f"et {audit['fn']} positifs manqués ({ui.number(audit['observations'])} observations, {audit['positives']} positives).")
    left, right = st.columns(2)
    with left:
        st.markdown("#### Classement des candidats")
        frame = pd.DataFrame(data['comparison'])
        frame['modele'] = frame['modele'].replace({'baseline_toujours_0':'Baseline','logistic_regression':'Régression logistique','random_forest':'Random Forest','gbt':'GBT'})
        ui.chart(alt.Chart(frame).mark_bar(color=ui.TEAL,cornerRadiusEnd=4).encode(
            x=alt.X('pr_auc:Q',title='AUC-PR (Validation)',axis=alt.Axis(tickCount=4,format='.3f',labelFlush=True)), y=alt.Y('modele:N',title=None,sort='-x'),tooltip=['modele:N','pr_auc:Q']), height=260)
        st.caption("Candidats initiaux sur Validation, avant tuning. Ce n’est pas le jeu Test de la matrice.")
    with right:
        st.markdown("#### Matrice de confusion")
        cells=pd.DataFrame([
            {'Décision':'Alerte','Réalité':'Positive','Effectif':audit['tp']},
            {'Décision':'Alerte','Réalité':'Négative','Effectif':audit['fp']},
            {'Décision':'Pas d’alerte','Réalité':'Positive','Effectif':audit['fn']},
            {'Décision':'Pas d’alerte','Réalité':'Négative','Effectif':audit['tn']},
        ])
        cells['texte']=cells['Effectif'].map(ui.number)
        base=alt.Chart(cells).encode(x=alt.X('Réalité:N',sort=['Positive','Négative'],title='Cible réelle à 7 jours',axis=alt.Axis(labelAngle=0)), y=alt.Y('Décision:N',sort=['Alerte','Pas d’alerte'],title=None))
        blocks=base.mark_rect().encode(color=alt.Color('Effectif:Q',scale=alt.Scale(type='sqrt',range=['#eef5f7','#173b55']),legend=None),tooltip=['Décision:N','Réalité:N','Effectif:Q'])
        labels=base.mark_text(fontSize=18,fontWeight='bold').encode(text=alt.Text('texte:N'),color=alt.condition(alt.datum.Effectif>100000,alt.value('white'),alt.value('#173b55')))
        ui.chart(blocks+labels, height=260)
        st.caption("Test reconstruit : effectifs par observation, pas par disque.")
    with st.expander("Réglages et limites"):
        st.write("LR · regParam=0,01 · elasticNetParam=0,5 · seuil=0,99. Choix sur Validation ; aucun ajustement après Test.")
        st.write("Audit du modèle reconstruit sur un Test déjà utilisé pour l’original. Scores non calibrés. Le protocole et les sources sont accessibles dans le sous-onglet détaillé.")
