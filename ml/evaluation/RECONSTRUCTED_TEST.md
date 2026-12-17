# Audit Test du modèle reconstruit

Le modèle du dashboard est `v1_reconstructed`. Ses métriques ne doivent pas
être reprises du modèle original de Zohra. Le script
`evaluate_reconstructed.py` charge l'artefact existant et vérifie son
empreinte, `regParam=0.01`, `elasticNetParam=0.5` et le seuil `0.99`.
Il ne contient aucun entraînement ni sélection de seuil.

Le jeu Test attendu est celui fourni par Hind : 1 618 193 observations,
dont 133 positives, avec la cible `failure_next_7_days`. Le script refuse
un résultat déjà présent et des comptes différents. Les métriques portent
sur les observations disque/jour, pas sur les disques distincts.

Ce Test a déjà servi à évaluer le modèle original. Cet audit documente
l'artefact reconstruit ; il ne constitue pas un nouveau Test indépendant.
Aucune modification du modèle ou du seuil ne doit être décidée à partir
des résultats. Une nouvelle version ajustée nécessiterait une nouvelle
période d'évaluation indépendante.

## Préparer le Test

Décompresser le ZIP de Hind et identifier le dossier contenant directement
les fichiers Parquet. Conserver la version et la provenance du fichier.
Copier ce dossier dans le conteneur NameNode, puis vers le chemin HDFS
`/cloudpredict/gold/livrable3/ml/v1/test`. Ne pas réécrire Train ou Validation.
Vérifier que le chemin Test contient directement les Parquet, sans dossier
intermédiaire ajouté par la décompression.

## Exécuter une fois

Attendre la fin des autres applications Spark pour laisser les deux cœurs
au calcul de cet audit.

```powershell
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executor.cores=1 --executor-memory 512m --total-executor-cores 2 /opt/project/ml/evaluation/evaluate_reconstructed.py
```

Les résultats vont dans
`hdfs://namenode:9000/cloudpredict/ml/livrable3/aya/reconstructed_test_v1`.
Ils comprennent Precision, Recall, F1, AUC-PR, AUC-ROC, les quatre effectifs
de la matrice de confusion, l'empreinte du classifieur et les chemins lus.

```powershell
docker compose exec -T namenode hdfs dfs -cat /cloudpredict/ml/livrable3/aya/reconstructed_test_v1/part-*
```

## Résultat de l'audit du 17 décembre 2026

Le ZIP fourni par Hind a été récupéré depuis Téléchargements, puis extrait
dans `data/ml/CloudPredict_Test_v1/test` et copié dans HDFS. Son SHA-256 est
`53A4BBA1F005AC6986F727E2C36C810A811C5629FC9474611A2156AF2FD341F6`.
Il contient deux fichiers Parquet et `_SUCCESS`.

L'évaluation a terminé sans erreur sur 1 618 193 observations du
1er au 24 décembre 2025, dont 133 positives. L'empreinte du classifieur
correspond aux métadonnées de reconstruction ; ses paramètres et le seuil
n'ont pas changé.

| Métrique | Valeur |
|---|---:|
| Précision | 0,623830 % |
| Rappel | 37,593985 % |
| F1 | 1,227295 % |
| AUC-PR | 0,0221696858 |
| AUC-ROC | 0,8114329176 |
| Vrais positifs | 50 |
| Faux positifs | 7 965 |
| Faux négatifs | 83 |
| Vrais négatifs | 1 610 095 |

Les métriques concordent avec le bilan de Zohra, aux arrondis numériques
près ; cela ne démontre pas que les deux artefacts sont identiques octet
par octet. Les fausses alertes restent nombreuses : le bon fonctionnement
technique du pipeline ne signifie pas une précision suffisante pour un
déploiement opérationnel.

Preuve indépendante de l'artefact original :
`docs/preuves/livrable3/aya/reconstructed_test_v1.json`.
Les valeurs sont aussi conservées dans le répertoire HDFS indiqué plus haut.
Ne pas relancer l'évaluation : le script refuse un résultat existant.
