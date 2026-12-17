param(
    [ValidatePattern('^[a-z0-9][a-z0-9-]{0,45}$')]
    [string]$RunId = 'multiday-v1',
    [switch]$Resume
)

$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$topicName = "cloudpredict.metrics.$RunId"
$hdfsRoot = 'hdfs://namenode:9000/cloudpredict'
$predictionPath = "$hdfsRoot/predictions/$RunId"
$checkpointRoot = "$hdfsRoot/checkpoints/$RunId"
$bronzePath = "$hdfsRoot/bronze/$RunId"
$resultsPath = "$hdfsRoot/results/$RunId"
$proofDirectory = "docs/preuves/livrable3/aya/$RunId"
New-Item -ItemType Directory -Force $proofDirectory | Out-Null
$producerLog = Join-Path $proofDirectory 'producer.log'

function Invoke-Docker {
    param([Parameter(ValueFromRemainingArguments = $true)][string[]]$DockerArguments)
    & docker @DockerArguments
    if ($LASTEXITCODE -ne 0) { throw "Docker a termine avec le code $LASTEXITCODE. Arret du test ; ne pas refaire l'envoi." }
}

function Submit-Spark {
    param([string]$Script, [string[]]$JobArguments = @(), [switch]$Kafka)
    $submission = @('compose', 'exec', '-T', 'spark-master', '/opt/spark/bin/spark-submit',
        '--master', 'spark://spark-master:7077', '--deploy-mode', 'client',
        '--conf', 'spark.driver.host=spark-master', '--conf', 'spark.driver.bindAddress=0.0.0.0',
        '--conf', 'spark.executor.cores=1', '--executor-memory', '512m', '--total-executor-cores', '2')
    if ($Kafka) {
        $submission += @('--conf', 'spark.jars.ivy=/tmp/ivy', '--packages',
            'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7')
    }
    $submission += $Script
    $submission += $JobArguments
    Invoke-Docker @submission
}

Write-Host 'Precondition : arreter les deux jobs Spark continus avant ce test.'
Write-Host "Campagne : $RunId ; 1 % des disques, du 08 au 10 novembre 2025."
if (-not $Resume) {
    Invoke-Docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic $topicName --partitions 3 --replication-factor 1
    $offsets = @(Invoke-Docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic $topicName --time -1)
    $seenPartitions = 0
    foreach ($line in $offsets) {
        if ($line -match ':(\d+):(\d+)$') {
            $seenPartitions++
            if ([long]$Matches[2] -ne 0) { throw 'Ce topic a deja recu des messages. Utiliser -Resume pour reprendre, ou choisir un nouveau -RunId.' }
        }
    }
    if ($seenPartitions -ne 3) { throw 'Impossible de verifier les trois partitions vides.' }
    Write-Host 'Envoi unique du Producer ; ne pas interrompre cette etape.'
    $previousPreference = $ErrorActionPreference
    try {
        # Compose ecrit aussi ses messages de progression sur stderr sous Windows.
        $ErrorActionPreference = 'Continue'
        & docker compose run --rm -T producer --bootstrap kafka:29092 --topic $topicName --file /data/data_Q4_2025 --disk-percent 1 --start 2025-11-08 --end 2025-11-10 --every 1 --limit 0 2>&1 |
            Tee-Object -FilePath $producerLog
        $producerExit = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $previousPreference
    }
    if ($producerExit -ne 0) { throw 'Echec du Producer. Examiner producer.log avant tout nouvel envoi.' }
}

if (-not (Test-Path -LiteralPath $producerLog)) { throw 'Journal Producer absent : impossible de rapprocher les comptes.' }
$producerText = Get-Content -LiteralPath $producerLog -Raw
$counts = [regex]::Matches($producerText, '(\d+) messages, (\d+) erreurs')
if ($counts.Count -ne 1) { throw 'Bilan Producer absent ou ambigu ; verifier le journal.' }
$expected = [long]$counts[0].Groups[1].Value
$errors = [long]$counts[0].Groups[2].Value
if ($expected -le 0 -or $errors -ne 0) { throw 'Producer vide ou erreurs de livraison ; ne pas continuer.' }

Submit-Spark -Kafka -Script /opt/project/streaming/predict_to_hdfs.py -JobArguments @(
    '--topic', $topicName, '--output', $predictionPath, '--checkpoint', "$checkpointRoot/inference", '--available-now')
Submit-Spark -Script /opt/project/streaming/verify_predictions.py -JobArguments @('--path', $predictionPath, '--expected', "$expected")
Submit-Spark -Script /opt/project/streaming/predictions_to_postgres.py -JobArguments @(
    '--input', $predictionPath, '--checkpoint', "$checkpointRoot/postgres", '--available-now')
$countOutput = @(Invoke-Docker compose exec -T postgres psql -U cloudpredict -d cloudpredict -t -A -c "SELECT count(*) FROM predictions WHERE kafka_topic = '$topicName' AND model_version = 'v1_reconstructed';")
$numeric = @($countOutput | Where-Object { $_ -match '^\d+$' })
if ($numeric.Count -ne 1 -or [long]$numeric[0] -ne $expected) { throw 'Le nombre de lignes PostgreSQL differe du bilan Producer.' }

Submit-Spark -Kafka -Script /opt/project/streaming/kafka_to_hdfs.py -JobArguments @(
    '--topic', $topicName, '--output', $bronzePath, '--checkpoint', "$checkpointRoot/bronze", '--available-now')
Submit-Spark -Script /opt/project/batch/kpi_hdfs.py -JobArguments @('--input', $bronzePath, '--output', $resultsPath)
Submit-Spark -Script /opt/project/batch/export_kpi_postgres.py -JobArguments @('--input', $resultsPath, '--dataset-id', $RunId)

Write-Host "TEST MULTI-JOURS TERMINE : $expected evenements."
Write-Host "Dashboard : filtrer le topic $topicName ; onglet KPI : selectionner $RunId."
Write-Host 'Il reste a verifier les dates, les invalides et les reprises ; ne pas ajuster le modele sur cette demonstration.'
