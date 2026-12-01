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
    docker compose exec -T airflow-scheduler airflow dags trigger "$DAG_ID" --run-id "$run_id" &
    pids+=($!)
done

for pid in "${pids[@]}"; do
    wait "$pid"
done

echo "Pronto. Acompanhe em http://localhost:8082 (Airflow) e http://localhost:5555 (Flower)."
