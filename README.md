# CloudPredict AI

Projet Big Data de maintenance prédictive des disques à partir des relevés
SMART Backblaze Q4 2025. L’objectif ML est une panne dans les sept jours
suivant un relevé. Les fichiers historiques sont rejoués pour les démonstrations.

## Architecture réalisée

```mermaid
flowchart LR
    CSV[CSV Backblaze] --> Producer[Producer Python]
    Producer --> Kafka[Kafka : trois partitions]
    Kafka --> Archive[Spark Structured Streaming : archivage]
    Archive --> Bronze[HDFS Bronze : Parquet]
    Bronze --> SQL[Spark SQL : KPI]
    SQL --> PG[PostgreSQL]
    History[Historique par cohorte de disques] --> Preparation[Nettoyage, cible à sept jours, splits temporels]
    Preparation --> Train[Spark ML : LR, Random Forest, GBT]
    Train --> Model[PipelineModel sauvegardé dans HDFS]
    Kafka --> Inference[Spark : inférence]
    Model --> Inference
    Inference --> Predictions[Prédictions HDFS]
    Predictions --> Transfer[Spark : transfert transactionnel]
    Transfer --> PG
    PG --> Dashboard[Dashboard Streamlit local]
```

Le modèle retenu sur Validation est une régression logistique optimisée,
`regParam=0.01`, `elasticNetParam=0.5`, seuil `0.99`. Le pipeline utilisé sur
le PC d’intégration a été reconstruit après l’indisponibilité du PC de Zohra.
Il est identifié par `v1_reconstructed`. Les résultats Test du modèle original
ne sont pas automatiquement attribués à cet artefact reconstruit.

Un audit séparé du modèle reconstruit a ensuite été réalisé, avec paramètres
et seuil figés, sur le même jeu Test : précision 0,624 %, rappel 37,59 %,
F1 1,23 % et AUC-PR 0,02217. Voir le
[protocole et les résultats de cet audit](ml/evaluation/RECONSTRUCTED_TEST.md).
Les nombreuses fausses alertes restent une limite du modèle.

Les [tests de reprise et d'entrées invalides](docs/tests_resilience.md)
valident la réallocation d'un exécutant, une indisponibilité temporaire
de PostgreSQL et trois rejets tracés, sur une campagne synthétique isolée.

## Organisation du code

| Dossier | Contenu |
| --- | --- |
| `infra/` | Images Spark ML, configuration HDFS et table PostgreSQL |
| `kafka/producer/` | Lecture des CSV/ZIP, sélection des disques et publication JSON |
| `streaming/` | Archivage, inférence et transfert des prédictions vers PostgreSQL |
| `batch/` | Calcul SQL et export des KPI historiques |
| `ml/data_preparation/` | Nettoyage, labels et séparation temporelle de Hind |
| `ml/training/` | Trois candidats et prétraitement commun d’Aya |
| `ml/evaluation/` | Évaluation/tuning de Zohra et reconstruction figée |
| `dashboard/` | Consultation des prédictions et KPI dans PostgreSQL |
| `docs/` | Protocoles, résultats et captures |

## Environnement local

Docker Desktop en mode conteneurs Linux/WSL2 et Docker Compose sont requis.
Le cluster dispose d’un Master et de deux Workers, avec un cœur et 1 Go
annoncés par Worker. Tous les conteneurs tournent sur un même PC.
Les deux applications de prédiction et transfert utilisent chacune un cœur
lorsqu’elles fonctionnent simultanément.

Un fichier local `.env` doit fournir les paramètres de `.env.example`.
Sur un nouveau PC, copier l’exemple et définir un mot de passe local.
Ne pas remplacer un `.env` existant sans tenir compte des identifiants du
volume PostgreSQL déjà initialisé.

```powershell
docker compose build spark-master producer dashboard
docker compose up -d
docker compose ps -a
```

| Interface | Adresse |
| --- | --- |
| Spark Master | http://localhost:8080 |
| HDFS NameNode | http://localhost:9870 |
| Kafka UI | http://localhost:8081 |
| Dashboard | http://localhost:8501 |

PostgreSQL est accessible aux conteneurs à `postgres:5432`, sans port
publié sur Windows. Le Producer est un service ponctuel lancé avec
`docker compose run --rm producer ...`. Ne pas le relancer pour consulter
les résultats : cela ajoute de nouveaux événements.

## Procédures et résultats

- [Infrastructure Spark](docs/spark_cluster.md).
- [Intégration du livrable 2](docs/integration_livrable2.md).
- [Préparation ML](docs/ml_dataset.md).
- [Entraînement des trois candidats](ml/training/README.md).
- [Évaluation originale de Zohra](docs/ml_evaluation.md).
- [Intégration du modèle reconstruit et des prédictions](docs/integration_livrable3.md).
- [Commandes d’inférence](streaming/INFERENCE.md).
- [Écriture PostgreSQL et rejeu](streaming/POSTGRES.md).
- [Dashboard](dashboard/README.md).
- [Test multi-jours et finalisation](docs/finalisation_projet.md).

Les essais initiaux ont confirmé cinq prédictions, une reprise HDFS sans
doublon, un rejeu SQL sans insertion répétée et une alimentation continue
portant le total à dix observations sur cinq disques.

Le test multi-jours a ensuite confirmé 10 307 événements sur trois dates,
10 307 prédictions enregistrées dans PostgreSQL et 84 observations en alerte,
sans entrée invalide ni doublon d’offset. Le dashboard présente ces prédictions
et, séparément, les KPI historiques des deux campagnes.

L’inférence sur les 516 851 relevés du livrable 2 et leur transfert vers
PostgreSQL sont validés : 2 236 observations en alerte et zéro entrée invalide.
Le manque de mémoire initial a été résolu par une écriture depuis les workers,
en huit partitions et groupes SQL de 100 lignes. Les KPI historiques restent
distincts des prédictions et de leurs alertes.

## Données et limites

Les datasets, modèles et exports volumineux ne sont pas versionnés dans Git.
Un clone neuf ne contient pas les fichiers Backblaze ni les artefacts HDFS :
ils doivent être transférés séparément ou reconstruits selon les procédures.

La réplication HDFS à deux est répartie entre deux conteneurs du même PC ;
elle ne protège pas contre la perte de cette machine. Les checkpoints
assurent la progression des jobs et les clés SQL évitent les doublons d’un
même événement/version. Rejouer une ligne CSV crée cependant un nouvel
offset et peut répéter une observation métier.

La précision du modèle reste faible ; il s’agit d’un projet expérimental.
Les scores ne sont pas des probabilités calibrées et une absence d’alerte
ne garantit pas une absence de panne. Les démonstrations de fonctionnement
ne servent pas à réajuster le seuil ou à refaire le choix du modèle.

Pour arrêter les services tout en conservant les volumes :

```powershell
docker compose stop
```
