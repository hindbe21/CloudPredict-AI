# Vérifications finales — 17 décembre 2026

## État des points demandés par Hind

| Point | État et preuve |
|---|---|
| Transfert des 516 851 prédictions | Validé : 516 851 lignes, 2 236 alertes, zéro invalide, JSON bruts conservés. Voir `preuves/livrable3/aya/postgres_historical_516851.txt`. |
| Évaluation du modèle reconstruit | Audit terminé sur 1 618 193 observations, dont 133 positives : précision 0,624 %, rappel 37,59 %, F1 1,23 %, AUC-PR 0,02217. Preuve : `preuves/livrable3/aya/reconstructed_test_v1.json`. |
| Trois applications simultanées | Trois applications observées RUNNING avec un cœur chacune ; dix événements attendus, dont cinq injectés après le démarrage des trois applications. Voir le protocole ci-dessous. |
| Panne d'un worker et de PostgreSQL | Réallocation d'un exécutant et reprise automatique après indisponibilité PostgreSQL testées sur huit événements isolés. Coupure en cours de commit et crash du driver non testés. Voir `tests_resilience.md`. |
| Messages invalides | Trois entrées invalides Kafka conservées dans HDFS et PostgreSQL, sans score ni décision ; cinq entrées valides traitées. |
| Monitoring | Interfaces Spark, Kafka UI et HDFS disponibles ; journaux Compose et `docker stats` accessibles. Pas de supervision centralisée ni d'alerte automatique validée. |
| Autre PC | Pas encore testé sur une installation neuve. Le modèle et les jeux de données doivent être fournis séparément du dépôt. |
| Rapport et architecture | Parcours historique et prédictif documentés ; intégrer au rapport les métriques propres au modèle reconstruit désormais disponibles. |

## Audit du modèle reconstruit

Suivre `ml/evaluation/RECONSTRUCTED_TEST.md`. Le seuil reste 0,99,
`regParam=0.01` et `elasticNetParam=0.5`. Le script charge uniquement le
pipeline sauvegardé, vérifie l'empreinte du classifieur et écrit les résultats
dans un nouveau répertoire, sans écraser les métriques de Zohra.

Le Test a déjà été utilisé pour le modèle original : l'évaluation réalisée
est un audit de l'artefact reconstruit, pas un Test indépendant permettant
une nouvelle sélection de modèle. Ne pas retoucher le modèle à partir de
cet audit.

## Fonctionnement simultané

Le Compose normal annonce deux cœurs. Trois applications réservant chacune
un cœur ne peuvent pas toutes obtenir un exécutant en même temps. Le test
emploie donc un troisième worker temporaire défini dans
`infra/spark/compose.validation.yml`. Ce résultat ne doit pas être présenté
comme obtenu sur le cluster de base à deux cœurs.

```powershell
docker compose -f docker-compose.yml -f infra/spark/compose.validation.yml up -d spark-worker-validation
```

Chaque soumission limite ses ressources avec
`--conf spark.executor.cores=1 --executor-memory 512m --total-executor-cores 1 --conf spark.cores.max=1`.
Les applications sont lancées en mode continu, avec des checkpoints distincts :

| Application | Chemin de sortie | Checkpoint sous `/cloudpredict/checkpoints/validation-20261217` |
|---|---|---|
| `kafka_to_hdfs.py` | `/cloudpredict/bronze/validation-20261217` | `/bronze` |
| `predict_to_hdfs.py` | `/cloudpredict/predictions/validation-20261217` | `/inference` |
| `predictions_to_postgres.py` | PostgreSQL, table `predictions` | `/postgres` |

Les deux premières lisent `cloudpredict.metrics.validation-20261217`.
La troisième lit les prédictions HDFS, avec `--batch-size 100 --partitions 2`.
Le modèle reste `v1_reconstructed`, seuil 0,99.

Déroulement observé :

1. Création d'un topic isolé à trois partitions.
2. Envoi de cinq observations du CSV Q4 du 8 novembre, puis inférence
   initiale pour créer le schéma Parquet nécessaire au transfert.
3. Démarrage des trois applications continues ; contrôle du Master :
   `app-20261217190526-0018` (inférence),
   `app-20261217190542-0019` (Bronze),
   `app-20261217190602-0020` (PostgreSQL), toutes RUNNING, un cœur chacune.
4. Nouvel envoi de cinq observations, une par seconde, zéro erreur Producer.
   Les mêmes disques peuvent réapparaître ; ce sont de nouveaux événements
   Kafka avec de nouveaux offsets, pas dix disques distincts.
5. PostgreSQL atteint dix lignes et zéro entrée invalide pendant que les
   trois applications tournent. Le transfert journalise les lots 0 à 3,
   de respectivement 3, 2, 3 et 2 insertions.
6. Arrêt explicite des trois processus de validation, puis du worker
   temporaire. L'interruption SIGINT produit des exceptions Py4J de fermeture
   dans les journaux ; elle ne constitue pas un test de panne validé.
7. Relecture finale avec `streaming/verify_pipeline_run.py` : contrôle des
   comptes et identités entre Bronze et prédictions, puis rapprochement des
   effectifs et bornes d'offsets par partition avec PostgreSQL.

Ne pas renvoyer le Producer dans ce topic pour retrouver dix lignes : les
nouveaux offsets seraient légitimement de nouveaux événements. Pour une
nouvelle campagne, choisir un nouveau topic et de nouveaux chemins.

Ce test de dix événements valide le raccordement simultané. Il ne mesure
pas un débit maximal, une latence garantie ou la résistance aux pannes.

## Prochaine étape

L'audit figé et la campagne isolée de reprise sont terminés ; ne pas
relancer le Test ni ajuster le modèle. Préparer la vérification sur un
autre PC et relire le rapport. Les limites des pannes effectivement
testées sont détaillées dans `tests_resilience.md`.
