# Dashboard CloudPredict AI

## Organisation de la présentation

Le thème partagé est défini dans `.streamlit/config.toml` et `ui.py`.
Les décisions sont affichées avec des libellés et couleurs explicites,
les dates au format français. Les tableaux et graphiques utilisent ces
styles communs. Le test `test_appearance.py` vérifie notamment qu'un rejet
ne devient pas une absence d'alerte et que l'avertissement Test reste visible.
Ces tests ne remplacent pas une vérification visuelle dans le navigateur.

La vue du parc privilégie les KPI, une répartition des dernières décisions
et une liste compacte des disques. Filtres avancés, périmètre, fiabilité et
relevés détaillés sont repliables. Le tableau affiche 250 disques maximum ;
le graphique de répartition utilise les compteurs complets, avant filtre
de décision. La synthèse ML présente les métriques Test, le classement des
candidats sur Validation et une matrice de confusion visuelle du Test ; les
jeux sont explicitement distingués. Le protocole détaillé reste accessible
dans un sous-onglet séparé. Aucun indicateur ni règle métier n’est supprimé.

Quatre espaces : Prédictions par disque, Historique des données, Évaluation
ML et Validation technique. La première vue sélectionne une seule campagne
Backblaze et une version. Elle distingue la décision au dernier relevé daté
de l’existence d’une alerte plus ancienne sur la période. En cas de rejeu
d’une même date, la dernière publication Kafka est retenue selon la règle
décrite ci-dessous. Les compteurs concernent la campagne/période/version/recherche
avant le filtre de décision ; le tableau et son export sont limités à
250 disques. Les événements sans date restent comptés, mais ne définissent
pas un dernier relevé ; les identifiants absents ne représentent pas un disque.

Les campagnes Backblaze reconnues sont raw et multiday-v1 ; inference-demo,
validation-20261217 et resilience-20261217 sont des validations techniques.
Tout nouveau topic est « Non classée » jusqu’à ajout explicite dans disk_view.py.
Le détail par observation permet de consulter ces catégories séparément,
avec une seule campagne à la fois pour éviter le cumul des rejeux.
Les graphiques historiques décrivent 2025, pas l’état actuel des disques.
La vue quotidienne retient désormais une publication par disque et date,
ordonnée par kafka_timestamp (heure de publication supposée dans notre
producteur), puis par insertion et identité technique pour départager.
Les compteurs de jours et l’historique utilisent la même règle, tandis
que les événements bruts restent disponibles dans le détail par observation.
Les rejets datés de la période et les événements sans date sont comptés
séparément. Le filtre « Alerte passée seulement » exige un dernier relevé
valide sans alerte ; un dernier relevé rejeté reste dans sa catégorie.
L’actualisation automatique est désactivée par défaut. Les dates proposées
correspondent à la campagne et à la version choisies. L’avertissement sur
les périodes d’entraînement et la fiabilité Test est visible dans la vue.
L’inventaire SQL et les preuves de tests ne constituent pas une supervision
en temps réel des services. Les KPI de panne et les métriques ML sont séparés.

## Évaluation ML

L’onglet « Évaluation ML » présente les jeux Train/Validation/Test, la
comparaison des candidats initiaux sur Validation, le modèle original
optimisé sur Validation et l’audit Test distinct de `v1_reconstructed`.
Les ratios précision/rappel/F1/accuracy sont affichés en pourcentage ;
les AUC restent entre 0 et 1. La matrice de confusion concerne les
observations disque/jour, pas les disques distincts.

Les données sont un instantané versionné dans `ml_results/evaluation.json`,
extrait des preuves listées dans son champ `sources`. L’image embarque
ces résultats ; les modifier nécessite une reconstruction du dashboard.
Aucun entraînement ou nouvel audit n’est déclenché par la consultation.
Les filtres de campagnes ne modifient pas ces évaluations sauvegardées.
Les KPI historiques restent accessibles séparément et comptent `failure=1`,
pas les labels `failure_next_7_days`.

Application Streamlit locale qui consulte la table PostgreSQL `predictions`.
L’interface comporte les quatre espaces décrits ci-dessus. Le détail par
observation affiche les observations, disques distincts, alertes et
entrées invalides, avec des filtres par version, topic, période et numéro
de série exact. Les filtres peuvent être réinitialisés en une action.

La vue d’ensemble affiche l’activité par date et la distribution des scores.
Ces graphiques et les compteurs portent sur toute la sélection SQL, pas
seulement sur les dernières lignes affichées.

L’espace d’alertes présente les 200 observations signalées aux scores les
plus élevés et distingue le nombre de disques concernés. Le détail d’un
disque montre le score maximal par date et version, le seuil enregistré et
le nombre de relevés. Les 100 disques proposés sont classés par nombre
d’alertes puis score maximal ; la recherche exacte permet d’examiner un
autre disque. L’historique du disque conserve toutes ses décisions dans
la période et les campagnes choisies.

```powershell
docker compose build dashboard
docker compose up -d --wait dashboard
```

Ouvrir <http://localhost:8501>. Le port n’est publié que sur l’interface
locale Windows. PostgreSQL reste accessible uniquement sur le réseau Docker.
Les identifiants sont transmis côté serveur depuis `.env`, exclu de Git.

Le dashboard utilise des sessions SQL en lecture seule. Les requêtes avec
filtres sont paramétrées. Les compteurs concernent toute la sélection, le
tableau et l’export CSV sont limités aux 500 dernières lignes.

L’affichage se réactualise toutes les dix secondes tant que la page est
ouverte ; ce comportement peut être suspendu depuis la barre latérale.
Les deux jobs Spark ne sont pas nécessaires pour consulter les
données déjà stockées ; ils doivent tourner pour alimenter de nouvelles
prédictions. Une même observation rejouée avec un nouvel offset reste une
nouvelle ligne, mais peut correspondre à un disque déjà compté.

Pour le topic initial de démonstration, le total attendu est dix observations
sur cinq disques et zéro alerte. Le topic multi-jours contient 10 307
observations et 84 observations en alerte. Sans filtre de topic, les
campagnes sont cumulées. Les scores ne sont pas des probabilités
calibrées, et zéro alerte ne signifie pas absence de panne. Le modèle utilisé
est `v1_reconstructed` ; les métriques Test du modèle original de Zohra ne
sont pas automatiquement celles de cet artefact.

En cas de problème :

```powershell
docker compose ps dashboard postgres
docker compose logs --tail 60 dashboard
```

Pour arrêter uniquement l’interface :

```powershell
docker compose stop dashboard
```

Capture à conserver : `docs/preuves/livrable3/aya/dashboard_predictions_10.png`.
L’onglet « Historique · KPI Spark SQL » affiche les instantanés du programme
de Hind exportés par `batch/export_kpi_postgres.py`. Le jeu historique
`livrable2_run01` a été exporté : 516 851 observations, 92 dates et 77 modèles.
Les pannes constatées de ces KPI sont distinctes des alertes prédites.
Aucun envoi Kafka ni entraînement n’est déclenché par l’interface.

Les tests Streamlit AppTest ont réussi sur la base locale : concordance des
compteurs SQL, filtre sans résultat, traitement d’une base vide ou indisponible
et refus d’une écriture dans une session du dashboard. Les nouveaux tests
contrôlent aussi l’histogramme complet, le filtre des alertes, l’historique
d’un disque et la réinitialisation des filtres. L’apparence dans un
navigateur reste à vérifier. Pour relancer ces contrôles :

```powershell
docker compose run --rm -T --no-deps -v ./dashboard:/app:ro dashboard python test_dashboard.py
```
