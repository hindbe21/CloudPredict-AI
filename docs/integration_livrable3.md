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

## Travaux restants

- Vérifier le fonctionnement continu des deux jobs avec de nouveaux messages,
  en partageant les deux cœurs entre les applications.
- Ajouter les indicateurs batch à PostgreSQL si retenus dans la démonstration.
- Préparer le dashboard bonus et ses vues sur les prédictions et alertes.
- Tester des interruptions et reprises plus proches des conditions réelles.
- Actualiser l’architecture et le README principal, préparer la démonstration
  et faire relire l’intégration par l’équipe avant fusion vers `main`.

L’application démontre le traitement d’événements et la persistance des
prédictions. Les limites de précision du modèle original et l’absence
d’évaluation Test du pipeline reconstruit restent documentées.
