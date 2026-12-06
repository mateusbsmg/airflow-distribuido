"""
Autoscaler dos workers Celery (Atividade 02 - Airflow Distribuido).

ABORDAGEM ESCOLHIDA
--------------------
Sinal de demanda: tamanho da fila "default" no Redis (comando `LLEN default`,
via `docker exec` no container do broker). E a metrica mais direta de backlog
real: quantas tasks estao esperando um worker livre, ANTES de qualquer worker
pega-las. E o mesmo dado que um operador olharia no Redis Commander / Flower
na hora de decidir se precisa de mais gente.

Alternativas consideradas e descartadas:
  - API REST do Flower (/api/workers): exigiria manter o Flower sempre de pe
    e depender do formato de resposta dele; o Redis e a fonte primaria, o
    Flower so espelha a mesma informacao.
  - Consultar a tabela de metadados do Airflow (task_instance state=queued):
    mistura a metrica de infraestrutura (fila do broker) com o estado interno
    do orquestrador; um autoscaler de infraestrutura normalmente so enxerga o
    broker, nao o banco de uma aplicacao especifica.

Formula de escala (clamp 1..5):
    desejado = ceil(fila / TASKS_PER_WORKER), nunca abaixo de MIN nem acima de MAX

  TASKS_PER_WORKER = concorrencia de cada container worker (--concurrency=2
  no docker-compose.yaml). Ex.: 15 tasks na fila (5 execucoes simultaneas x
  3 tasks de captura) -> desejado = ceil(15/2) = 8 -> limitado a 5 (o teto).

Para CIMA: escala imediatamente (a fila so cresce se a demanda realmente
cresceu; nao ha motivo para esperar).

Para BAIXO: so reduz depois de `SCALE_DOWN_STREAK_NEEDED` leituras seguidas
indicando que precisa de menos workers, e respeitando um intervalo minimo
(`SCALE_DOWN_COOLDOWN_SECONDS`) desde a ultima reducao. Isso evita "flapping"
(subir e descer toda hora por causa de uma oscilacao momentanea da fila).

SEM PERDA DE TRABALHO: a reducao e feita com
`docker compose up -d --scale airflow-worker=N`, que para e REMOVE apenas os
containers excedentes. O Compose manda SIGTERM antes do SIGKILL
(stop_grace_period: 90s no docker-compose.yaml). O Celery trata SIGTERM como
"warm shutdown": o worker para de aceitar tasks novas mas termina a que ja
esta executando antes de sair. Como o grace period (90s) e maior que o tempo
maximo de processamento simulado (FAKESTORE_PROCESSING_SECONDS, ate 20s),
nenhuma task em andamento e interrompida.

USO
---
Rode este script no HOST (fora de qualquer container), dentro da pasta do
projeto, com o `docker compose up -d --scale airflow-worker=1` ja aplicado
pelo menos uma vez:

    python scripts/autoscaler.py

Pare com Ctrl+C a qualquer momento; os workers continuam no tamanho em que
estavam (o script so escala, nunca derruba tudo).
"""

from __future__ import annotations

import math
import subprocess
import sys
import time

COMPOSE_FILE = "docker-compose.yaml"
REDIS_CONTAINER = "atividade02-redis"
QUEUE_KEY = "default"
WORKER_SERVICE = "airflow-worker"

MIN_WORKERS = 1
MAX_WORKERS = 5
TASKS_PER_WORKER = 2

POLL_INTERVAL_SECONDS = 15
SCALE_DOWN_STREAK_NEEDED = 3
SCALE_DOWN_COOLDOWN_SECONDS = 60


def run(cmd: list[str]) -> str:
    resultado = subprocess.run(cmd, capture_output=True, text=True)
    if resultado.returncode != 0:
        raise RuntimeError(
            f"Comando falhou ({' '.join(cmd)}): {resultado.stderr.strip()}"
        )
    return resultado.stdout.strip()


def tamanho_fila() -> int:
    saida = run(["docker", "exec", REDIS_CONTAINER, "redis-cli", "LLEN", QUEUE_KEY])
    return int(saida)


def workers_ativos() -> int:
    saida = run(["docker", "compose", "-f", COMPOSE_FILE, "ps", "-q", WORKER_SERVICE])
    linhas = [linha for linha in saida.splitlines() if linha.strip()]
    return len(linhas)


def escalar_para(n: int) -> None:
    run(
        [
            "docker",
            "compose",
            "-f",
            COMPOSE_FILE,
            "up",
            "-d",
            "--no-recreate",
            # --no-deps: nao reavalia/reexecuta o airflow-init (depends_on) a cada
            # ajuste. Num host de 2 nucleos o init levava ~5 min e atrasava a subida
            # dos workers em pleno pico (ver evidencias/autoscaler_tentativa1_sobrecarga.log).
            "--no-deps",
            "--scale",
            f"{WORKER_SERVICE}={n}",
            WORKER_SERVICE,
        ]
    )


def workers_desejados(fila: int) -> int:
    if fila <= 0:
        bruto = MIN_WORKERS
    else:
        bruto = math.ceil(fila / TASKS_PER_WORKER)
    return max(MIN_WORKERS, min(MAX_WORKERS, bruto))


def main() -> None:
    print(f"[autoscaler] limites: min={MIN_WORKERS} max={MAX_WORKERS}")
    low_streak = 0
    last_scale_down = 0.0

    try:
        atual = workers_ativos()
    except RuntimeError as exc:
        print(f"[autoscaler] erro ao consultar workers ativos: {exc}", file=sys.stderr)
        sys.exit(1)

    print(f"[autoscaler] workers no momento do start: {atual}")

    while True:
        try:
            fila = tamanho_fila()
            atual = workers_ativos()
        except RuntimeError as exc:
            print(f"[autoscaler] erro de leitura, tentando de novo em {POLL_INTERVAL_SECONDS}s: {exc}")
            time.sleep(POLL_INTERVAL_SECONDS)
            continue

        desejado = workers_desejados(fila)
        agora = time.time()
        print(f"[autoscaler] fila={fila} workers_atual={atual} workers_desejado={desejado}")

        if desejado > atual:
            print(f"[autoscaler] ESCALANDO PARA CIMA: {atual} -> {desejado}")
            escalar_para(desejado)
            low_streak = 0
        elif desejado < atual:
            low_streak += 1
            tempo_desde_ultima_reducao = agora - last_scale_down
            if low_streak >= SCALE_DOWN_STREAK_NEEDED and tempo_desde_ultima_reducao > SCALE_DOWN_COOLDOWN_SECONDS:
                print(f"[autoscaler] ESCALANDO PARA BAIXO: {atual} -> {desejado}")
                escalar_para(desejado)
                last_scale_down = agora
                low_streak = 0
            else:
                print(
                    f"[autoscaler] demanda baixa ha {low_streak} leitura(s); "
                    f"aguardando streak={SCALE_DOWN_STREAK_NEEDED} e cooldown={SCALE_DOWN_COOLDOWN_SECONDS}s"
                )
        else:
            low_streak = 0

        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n[autoscaler] encerrado pelo usuario.")
