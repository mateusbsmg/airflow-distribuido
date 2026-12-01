# Dispara N execucoes simultaneas da DAG fakestore_ingestion_pipeline, para
# simular o pico de demanda exigido pela Atividade 02 (minimo 5 execucoes ao
# mesmo tempo) e observar o autoscaler.py reagir.
#
# Uso (dentro da pasta do projeto, com os servicos ja no ar):
#   .\scripts\disparar_pico.ps1
#   .\scripts\disparar_pico.ps1 -Quantidade 8

param(
    [int]$Quantidade = 5
)

$dagId = "fakestore_ingestion_pipeline"
$timestamp = Get-Date -Format "yyyyMMddTHHmmss"

Write-Host "Disparando $Quantidade execucoes simultaneas de '$dagId'..."

$jobs = @()
for ($i = 1; $i -le $Quantidade; $i++) {
    $runId = "manual_pico_${timestamp}_$i"
    $jobs += Start-Job -ScriptBlock {
        param($runId, $dagId)
        docker compose exec -T airflow-scheduler airflow dags trigger $dagId --run-id $runId
    } -ArgumentList $runId, $dagId
}

Write-Host "Aguardando os $Quantidade disparos terminarem..."
$jobs | Wait-Job | Receive-Job
$jobs | Remove-Job

Write-Host "Pronto. Acompanhe em http://localhost:8082 (Airflow) e http://localhost:5555 (Flower)."
