#!/usr/bin/env bash
# Dispara N execucoes simultaneas da DAG fakestore_ingestion_pipeline (padrao: 5)
# para simular o pico de demanda exigido pela Atividade 02.
#
# Uso (dentro da pasta do projeto, com os servicos ja no ar):
#   bash scripts/disparar_pico.sh
#   bash scripts/disparar_pico.sh 8
set -euo pipefail

QUANTIDADE="${1:-5}"
DAG_ID="fakestore_ingestion_pipeline"
TIMESTAMP="$(date +%Y%m%dT%H%M%S)"

echo "Disparando ${QUANTIDADE} execucoes simultaneas de '${DAG_ID}'..."

pids=()
for i in $(seq 1 "$QUANTIDADE"); do
    run_id="manual_pico_${TIMESTAMP}_${i}"
    # execution_date precisa ser distinto por causa da constraint unica
    # (dag_id, execution_date) do Airflow: disparos no mesmo segundo colidem e
    # so o primeiro cria DagRun de verdade (os demais falham com
    # DagRunAlreadyExists). 1s de distancia entre eles preserva a sobreposicao
    # real das execucoes, ja que cada uma dura ~20-25s.
    # sufixo Z explicito: sem ele, o Airflow interpreta a string no timezone
    # default do DAG (America/Sao_Paulo, UTC-3) em vez de UTC, e a execucao
    # fica com o logical_date ~3h no futuro — nunca roda de verdade.
    exec_date="$(date -u -d "+${i} seconds" +%Y-%m-%dT%H:%M:%S)Z"
    docker compose exec -T airflow-scheduler airflow dags trigger "$DAG_ID" --run-id "$run_id" --exec-date "$exec_date" &
    pids+=($!)
done

for pid in "${pids[@]}"; do
    wait "$pid"
done

echo "Pronto. Acompanhe em http://localhost:8082 (Airflow) e http://localhost:5555 (Flower)."
