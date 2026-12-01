# Checklist de requisitos — Atividade 02 (Airflow Distribuído)

Base: `Atividade 02 - Airflow Distribuído.pdf`. Atualizar a coluna **Status** e
**Evidência** conforme cada etapa for executada de verdade com o Docker no ar — ver
`README.md` seção 4 para o passo a passo.

Legenda: ✅ Atendido e validado em execução real · 🟡 Implementado no código, falta
validar rodando · ❌ Pendente.

## 3. Tarefas

| # | Requisito | Onde está implementado | Status | Evidência |
|---|-----------|-------------------------|--------|-----------|
| 1 | Capturar Users, Products e Carts da FakeStore API | `dags/fakestore_ingestion_pipeline.py` — tasks `capturar_usuarios`, `capturar_produtos`, `capturar_carrinhos` | 🟡 | Graph da DAG + logs das 3 tasks |
| 2 | Paralelizar a captura dos 3 dados | As 3 tasks não têm dependência entre si (TaskGroup `captura`); o scheduler publica as 3 juntas na fila | 🟡 | Flower mostrando as 3 tasks em workers diferentes ao mesmo tempo |
| 3 | Estrutura distribuída com CeleryExecutor, workers fixados em 3 | `docker-compose.yaml` (`AIRFLOW__CORE__EXECUTOR: CeleryExecutor`) + `docker compose up -d --scale airflow-worker=3` | 🟡 | `docker compose ps` + Flower com 3 workers "Online" |
| 4 | Interromper os containers (workers) e destruí-los | `docker compose stop airflow-worker && docker compose rm -f airflow-worker` (README 4.3) | 🟡 | Saída do terminal do comando + `docker compose ps` vazio para o serviço |
| 5 | Modificar a estrutura para criar workers de forma dinâmica | `airflow-worker` já é um serviço único escalável via `--scale` (sem `container_name` fixo) — não há "modo fixo" separado de "modo dinâmico": o mesmo serviço serve os dois casos | 🟡 | — |
| 6 | Levantar os serviços com 5 workers | `docker compose up -d --scale airflow-worker=5` (README 4.4) | 🟡 | `docker compose ps` com 5 linhas + Flower |
| 7 | Sem derrubar os serviços, reduzir para 2 workers | `docker compose up -d --scale airflow-worker=2` — os demais serviços (postgres, redis, webserver, scheduler) continuam no ar o tempo todo | 🟡 | `docker compose ps` mostrando postgres/redis/webserver/scheduler com `Up` contínuo (mesmo `CREATED`/uptime) antes e depois do comando |
| 8 | Autoscaling automático, min 1 / max 5, sem perda de trabalho | `scripts/autoscaler.py` (polling da fila Redis) + `stop_grace_period: 90s` no worker (warm shutdown do Celery) | 🟡 | Log do `autoscaler.py` mostrando subida e descida + Graph da DAG sem tasks `failed` após o scale-down |
| 9 | Simular pico com ≥5 execuções simultâneas, tasks de captura com ~20s | `scripts/disparar_pico.ps1` / `.sh` + `FAKESTORE_PROCESSING_SECONDS=20` | 🟡 | Saída do script + Grid view do Airflow com 5+ runs simultâneos |
| 10 | Descrever a abordagem de autoscaling (sinal, quando sobe/desce, alternativas consideradas) | `README.md` seção 4.5 e cabeçalho de `scripts/autoscaler.py` | ✅ | Texto já escrito |

## 4. Requisitos obrigatórios

| # | Requisito | Onde está implementado | Status |
|---|-----------|-------------------------|--------|
| 11 | Fonte de dados: FakeStore API (`/users`, `/products`, `/carts`) | `FAKESTORE_BASE_URL` em `dags/fakestore_ingestion_pipeline.py` | ✅ |
| 12 | TaskFlow API (`@dag`/`@task`); dependências saem da chamada das funções | Todo o arquivo da DAG usa `@dag`/`@task`/`@task_group`; dependências via `>>` e via passagem de argumento (`salvar_carrinhos(carrinhos)` etc.) | ✅ |
| 13 | XComs automáticos via `return` (só dados pequenos entre tasks) | Cada task de captura retorna a lista já buscada; nenhuma task passa conexões, credenciais ou payloads gigantes via XCom além do necessário | ✅ |
| 14 | Timezone `America/Sao_Paulo` via `pendulum`, `start_date`, `catchup=False` | `pendulum.datetime(2024, 1, 1, tz="America/Sao_Paulo")`, `catchup=False` no `@dag(...)` | ✅ |

## 5. Modo de entrega

| # | Requisito | Status | Observação |
|---|-----------|--------|------------|
| 15 | Relatório com cada etapa (serviços separados, UI Airflow com graph, UI Flower com workers, escala automática com evidência de subida/descida e graph sem falha) | ❌ | Depende de rodar o Docker de verdade e capturar as telas — ver seção "Como gerar as evidências" no README. Este assistente não tem acesso a um navegador/Docker Desktop neste ambiente para tirar os prints; o roteiro exato de comandos e o que capturar em cada passo já está pronto no README 4.2–4.5. |
| 16 | PDF final com as evidências (prints de UI + saídas de terminal) | ❌ | Montar depois que os prints/logs da linha 15 existirem (ex.: colar no Word/Docs e exportar PDF, ou usar o `pdf` skill para juntar as imagens) |

## Itens fora do enunciado, mas adicionados por boas práticas de engenharia

- Persistência idempotente (upsert / delete+insert) em `postgres_marketplace`, com FKs
  entre `carrinhos`/`carrinho_itens` e `usuarios`/`produtos` — não era exigido, mas evita
  duplicar dado a cada re-execução e reaproveita o padrão já usado na Atividade 01.
- Retries com backoff exponencial e callbacks de falha/retry nas 3 tasks de captura.
- `airflow-triggerer` incluso na stack (suporte a tasks deferrable), para a arquitetura
  ficar completa mesmo sem o enunciado exigir explicitamente.

## Como fechar este checklist

1. Abrir o Docker Desktop.
2. Seguir o README.md da seção 4.2 até 4.6, na ordem, tirando o print/pegando o log pedido
   em cada etapa (colocar os arquivos em `evidencias/` dentro desta mesma pasta).
3. Voltar aqui e trocar cada 🟡 por ✅ (ou ❌ com o motivo, se algo não se comportar como
   esperado — e então abrir um item correspondente no QA, ver pasta `*-QA`).
4. Só então montar o PDF final de evidências.
