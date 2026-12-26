# Intégration du livrable 3 et premier test de la voie de prédiction

Les trois contributions ont été réunies dans `integration/livrable3` à
partir de la branche de Zohra, qui contenait déjà la préparation de Hind
et les entraînements d’Aya. Les essais d’inférence et PostgreSQL décrits
ici ont été réalisés le 17 décembre 2026 sur le PC d’Aya.

## Modèles et provenance

Hind a préparé les données et le découpage temporel. Aya a entraîné trois
candidats sur Train et exporté leurs prédictions Validation. Zohra a
réalisé la comparaison, le tuning et l’évaluation finale sur Test.
Les résultats du modèle original sont conservés dans
[ml_evaluation.md](ml_evaluation.md).

Le PC de Zohra étant devenu indisponible, le pipeline final n’a pas pu être
transféré. Une reconstruction a été effectuée à partir du prétraitement
d’Aya déjà ajusté sur Train et des paramètres figés : régression logistique,
`regParam=0.01`, `elasticNetParam=0.5`, seuil `0.99`.

Cette reconstruction utilise Train pour ajuster le classificateur et vingt
observations de Validation pour vérifier l’inférence sans cible. Elle ne
refait ni tuning ni évaluation Test. Les métriques Test du modèle original
ne sont pas attribuées automatiquement à cet artefact reconstruit.

Pipeline utilisé :

```text
hdfs://namenode:9000/cloudpredict/models/failure_prediction/v1_reconstructed/pipeline
```

Le rechargement et l’inférence sans cible ont réussi. Le dossier complet,
métadonnées comprises, a été exporté dans
`exports/ml/CloudPredict_Final_Reconstructed.zip`, hors Git.

## Chaîne testée

```text
Cinq relevés Backblaze → topic Kafka de démonstration → Spark ML
    → prédictions Parquet HDFS → transfert Spark → PostgreSQL
```

Le topic `cloudpredict.metrics.inference-demo` est distinct du topic
historique. Le Producer a envoyé cinq événements du 1er décembre 2025,
sans erreur. Il s’agit d’un rejeu de données historiques pour vérifier
le fonctionnement de l’inférence, pas d’une nouvelle évaluation ML.

| Élément | Valeur |
| --- | --- |
| Version du modèle | `v1_reconstructed` |
| Prédictions HDFS | `/cloudpredict/predictions/inference_demo_v1` |
| Checkpoint inférence | `/cloudpredict/checkpoints/inference_demo_v1` |
| Checkpoint transfert SQL | `/cloudpredict/checkpoints/predictions_postgres_demo_v1` |
| Base et table | `cloudpredict.predictions` (base `cloudpredict`, table `predictions`) |
| Connexion interne | `postgres:5432` |

La base n’expose pas de port sur Windows. Les identifiants locaux sont
dans `.env`, exclu de Git ; `.env.example` fournit les noms des variables
à configurer sur un autre PC.

## Résultats de l’inférence

| Contrôle | Résultat |
| --- | ---: |
| Messages envoyés | 5 |
| Prédictions enregistrées | 5 |
| Entrées invalides | 0 |
| Doublons d’offset | 0 |
| Décisions incohérentes | 0 |
| Alertes | 0 |

Les scores de classe positive sont compris entre 0,1908 et 0,2480. Ils sont
sous le seuil fixé à 0,99 ; les cinq décisions négatives sont donc cohérentes.
Ces scores ne sont pas présentés comme des probabilités de panne calibrées.

Le test synthétique préalable a aussi confirmé deux prédictions sans label
ni champ `failure`, dont un modèle de disque inconnu, et la conservation de
trois entrées invalides comme rejets sans score.

## Reprise HDFS et rejeu PostgreSQL

Une relance de l’inférence avec le même checkpoint, sans nouveau message,
a lu zéro nouvelle entrée. Le contrôle est resté à cinq sorties, sans
doublon d’offset et sans décision incohérente.

Le premier transfert PostgreSQL a enregistré les cinq prédictions avec
les mêmes identifiants, scores et version du modèle que dans HDFS.
Un second transfert utilisant un checkpoint neuf a volontairement rejoué
les fichiers déjà transférés :

```text
Lot 0 : 5 lignes lues, 0 nouvelles insertions ; transaction validee
TRANSFERT POSTGRES TERMINE SANS ERREUR
```

Le total SQL est resté cinq. La clé primaire
`(kafka_topic, kafka_partition, kafka_offset, model_version)` et
`ON CONFLICT DO NOTHING` empêchent les insertions répétées de ces événements.
Ce test de rejeu ne remplace pas un essai de coupure pendant une transaction.

## Code et commandes

- [Reconstruction du modèle](../ml/evaluation/reconstruct_final.py).
- [Inférence Kafka et vérifications](../streaming/INFERENCE.md).
- [Transfert PostgreSQL et reprise](../streaming/POSTGRES.md).
- [Initialisation de la table](../infra/postgres/init.sql).

## Preuves

- [Reconstruction et rechargement](preuves/livrable3/aya/final_model_reconstructed.png).
- [Inférence sur cinq événements](preuves/livrable3/aya/inference_kafka_hdfs_5.png).
- [Prédictions PostgreSQL](preuves/livrable3/aya/postgres_predictions_5.png).

Les captures du redémarrage de l’inférence et du rejeu SQL sont à ajouter
sous `inference_checkpoint_restart_5.png` et `postgres_replay_5.png`.

## Fonctionnement continu

Les deux applications ont été démarrées simultanément, chacune limitée à
un cœur. Après un nouvel envoi de cinq événements, le transfert a confirmé
`5 lignes lues, 5 nouvelles insertions ; transaction validee`. Le total
PostgreSQL est passé de cinq à dix.

Ce test confirme le fonctionnement continu de la chaîne sur ce petit flux.
Un micro-lot a duré environ 18 secondes pour un déclenchement toutes les
dix secondes : la fréquence configurée n’est pas une garantie de latence.
Les observations rejouées reçoivent de nouveaux offsets et sont conservées.

Preuve : [Total PostgreSQL à dix lignes](preuves/livrable3/aya/postgres_continuous_10.png).

## Travaux restants

- Compléter les captures du dashboard et préparer une démonstration courte.
- Faire relire l’intégration et les limites par Hind et Zohra avant fusion.
- La réallocation après perte d'un exécutant et la reprise après indisponibilité
  PostgreSQL sont testées, ainsi que trois entrées invalides. Les coupures en
  cours de commit et les crashs du driver restent à tester ; voir `tests_resilience.md`.

L’application démontre le traitement d’événements et la persistance des
prédictions. Le pipeline reconstruit a ensuite été évalué sans ajustement,
comme décrit ci-dessous ; sa précision reste faible.

## Audit Test du pipeline reconstruit

Le 17 décembre 2026, le jeu Test fourni par Hind a été ajouté dans HDFS
et évalué avec le pipeline sauvegardé `v1_reconstructed`. L'empreinte du
classifieur et les paramètres figés ont été vérifiés : `regParam=0.01`,
`elasticNetParam=0.5`, seuil `0.99`. Aucun entraînement ni tuning n'a été fait.

Sur 1 618 193 observations du 1er au 24 décembre 2025, dont 133 positives :
précision 0,623830 %, rappel 37,593985 %, F1 1,227295 %, AUC-PR 0,0221696858
et AUC-ROC 0,8114329176. La matrice de confusion contient 50 vrais positifs,
7 965 faux positifs, 83 faux négatifs et 1 610 095 vrais négatifs.

Les comptes portent sur les observations disque/jour, pas sur les disques
distincts. Les résultats concordent avec ceux de Zohra aux arrondis près,
mais sont enregistrés séparément pour cet artefact. Ce Test ayant déjà
servi au modèle original, il s'agit d'un audit, sans nouveau choix de modèle.
La faible précision et les nombreuses fausses alertes restent une limite.

Preuve : [résultats propres au modèle reconstruit](preuves/livrable3/aya/reconstructed_test_v1.json).
Protocole et provenance du ZIP : `ml/evaluation/RECONSTRUCTED_TEST.md`.

## Export des KPI historiques et protocole de finalisation

Les résultats Spark SQL de la campagne `livrable2_run01` ont été exportés
dans la table `kpi_snapshots` le 17 décembre 2026. L’export a confirmé
516 851 observations, 92 dates et 77 modèles. Ces résultats sont consultables
dans l’onglet historique du dashboard, séparément des alertes du modèle.
Les totaux quotidiens et par modèle sont rapprochés du total global avant
l’export. Le protocole multi-jours et de reprise est décrit dans
[finalisation_projet.md](finalisation_projet.md).

## Validation multi-jours réalisée

Le Producer a envoyé 10 307 événements, avec zéro erreur de livraison, en
46,2 secondes. La sélection porte sur 1 % des disques et les relevés du
8 au 10 novembre 2025. Son journal a été conservé sous
`docs/preuves/livrable3/aya/multiday-v1/producer.log`.

L’inférence a produit 10 307 sorties, zéro entrée invalide, zéro doublon
d’offset, zéro décision incohérente et 84 observations en alerte.
Une lecture SQL finale a confirmé les mêmes 10 307 lignes, 84 alertes,
zéro entrée invalide et trois dates dans PostgreSQL, pour le topic
`cloudpredict.metrics.multiday-v1` et la version `v1_reconstructed`.

Les KPI affichés pour ce jeu sont : 10 307 observations, 3 439 disques
distincts, une observation avec panne et 0,0097 % d’observations avec panne.
Les 84 alertes ne sont pas assimilées à 84 disques ni à 84 pannes. Ce rejeu
de trois jours ne permet pas à lui seul de mesurer la performance à sept jours.

## Transfert à plus grand volume : problème résolu

Une inférence batch complémentaire sur les 516 851 observations du livrable 2
a réussi dans HDFS : zéro entrée invalide, 2 236 observations en alerte,
zéro doublon d’offset et zéro décision incohérente après correction du contrôle.
Le premier transfert a échoué pendant la sérialisation de partitions
entières vers Python (`toLocalIterator`). Le correctif répartit chaque
micro-lot en huit partitions et écrit directement depuis les workers,
par groupes SQL de 100 lignes. Chaque partition a sa transaction ; un
échec partiel peut être rejoué grâce à la clé primaire et à `ON CONFLICT`.

Le 17 décembre 2026, le transfert complet a terminé sans erreur avec deux
exécutants de 512 Mo. Le contrôle PostgreSQL du topic `cloudpredict.metrics.raw`,
version `v1_reconstructed`, confirme 516 851 lignes, 2 236 alertes,
zéro entrée invalide et aucun JSON brut absent. Les dix événements initiaux
et les 10 307 événements multi-jours sont conservés dans leurs topics.
Les KPI historiques et les alertes du modèle restent des mesures distinctes.

La relance avec le même checkpoint a terminé sans nouveau micro-lot et
sans changer les comptes SQL. Preuve :
[contrôle PostgreSQL après reprise](preuves/livrable3/aya/postgres_historical_516851.txt).
