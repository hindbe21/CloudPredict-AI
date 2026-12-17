# Tests de reprise et de messages invalides

Tests du 17 décembre 2026 sur le topic séparé
`cloudpredict.metrics.resilience-20261217`, sans modifier le modèle ni les
campagnes existantes. Huit messages synthétiques ont été livrés : cinq
valides et trois invalides (JSON malformé, numéro de série vide, capacité nulle).

## Perte d'un worker

L'inférence continue réservait un cœur sur `spark-worker-1`. Après
`docker compose stop spark-worker-1`, Spark a constaté la perte de
l'exécutant 0 puis alloué l'exécutant 4 sur `spark-worker-2`, sans relancer
le driver. Les huit messages ont été envoyés après cet arrêt et traités.
Le worker a ensuite été rétabli avec `docker compose start spark-worker-1`.

Cela valide la réallocation d'un exécutant puis le traitement de nouvelles
entrées, pas une tâche tuée en plein calcul ni la perte du Master ou du driver.

## Rejets d'entrée

HDFS contient huit sorties, zéro doublon d'offset et zéro décision incohérente.
PostgreSQL contient cinq lignes `scored` et trois `invalid_input`.
Les trois rejets sont sans score, prédiction ni alerte, mais conservent
leur message brut et leur identité Kafka. Le test porte sur l'inférence
et son transfert SQL, pas sur toutes les règles de qualité de Bronze.

## Indisponibilité de PostgreSQL

PostgreSQL a été arrêté avant le transfert. Les workers ont rencontré des
`psycopg2.OperationalError`. Après les tentatives internes Spark, le driver
a annoncé une reprise du micro-lot. PostgreSQL a été rétabli avec
`docker compose up -d --wait postgres`. La même application a ensuite
écrit les huit lignes et terminé, sans relance manuelle de la commande.

Le correctif de `predictions_to_postgres.py` rejoue seulement les erreurs
de connexion `OperationalError` et `InterfaceError`. Il ne masque pas les
erreurs de schéma ou de contrainte. Options : `--db-retries` (6 reprises
en plus du premier essai) et `--retry-delay` (5 secondes par défaut ;
3 secondes pour ce test). Les réessais internes Spark et les délais réseau
s'ajoutent à cette attente : aucune durée maximale de panne n'est garantie.

Chaque partition conserve sa transaction. Les validations partielles
peuvent être rejouées grâce à `ON CONFLICT DO NOTHING`. Le checkpoint
avance seulement après réussite du micro-lot. Une relance avec le même
checkpoint a terminé sans nouveau lot ; le compte SQL est resté à huit.
Si toutes les reprises échouent, il faut relancer l'application avec le
même checkpoint après rétablissement du service.

La coupure au milieu d'un commit et le redémarrage automatique du driver
après un crash ne sont pas validés par cet essai.

## État final

PostgreSQL et les deux workers sont rétablis. Les comptes antérieurs sont
inchangés : 516 851 historiques, 10 307 multi-jours, 10 initiaux et 10 de
validation simultanée. L'inférence et le transfert acceptent désormais
`--run-seconds N` pour arrêter proprement une campagne après une durée
d'attente ; sans cette option, le mode continu reste inchangé.

Preuve : [journal et contrôles](preuves/livrable3/aya/resilience_20261217.txt).
Pour reproduire, choisir un nouveau topic et de nouveaux chemins, vérifier
les applications actives et réserver une période sans autre utilisation
de PostgreSQL. Ne pas supprimer les volumes ni les checkpoints existants.
