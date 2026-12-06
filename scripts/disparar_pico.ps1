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
    # execution_date precisa ser distinto por causa da constraint unica
    # (dag_id, execution_date) do Airflow: disparos no mesmo segundo colidem e
    # so o primeiro cria DagRun de verdade (os demais falham com
    # DagRunAlreadyExists). 1s de distancia entre eles preserva a sobreposicao
    # real das execucoes, ja que cada uma dura ~20-25s.
    # sufixo Z explicito: sem ele, o Airflow interpreta a string no timezone
    # default do DAG (America/Sao_Paulo, UTC-3) em vez de UTC, e a execucao
    # fica com o logical_date ~3h no futuro — nunca roda de verdade.
    $execDate = (Get-Date).ToUniversalTime().AddSeconds($i).ToString("yyyy-MM-ddTHH:mm:ss") + "Z"
    $jobs += Start-Job -ScriptBlock {
        param($runId, $dagId, $execDate)
        docker compose exec -T airflow-scheduler airflow dags trigger $dagId --run-id $runId --exec-date $execDate
    } -ArgumentList $runId, $dagId, $execDate
}

Write-Host "Aguardando os $Quantidade disparos terminarem..."
$jobs | Wait-Job | Receive-Job
$jobs | Remove-Job

Write-Host "Pronto. Acompanhe em http://localhost:8082 (Airflow) e http://localhost:5555 (Flower)."
