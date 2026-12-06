# Atividade 02 - Airflow Distribuído (CeleryExecutor + Autoscaling)

## 1. Contexto

Você é o arquiteto de soluções de Engenharia de Dados da **Calango Investimentos**, que
acabou de adquirir 70% de um marketplace. Na primeira Black Friday após a aquisição, o
volume de vendas foi 8x maior que o normal entre 20h e 23h: com 2 workers fixos, as tasks
ficaram mais de uma hora na fila e os relatórios de vendas atrasaram. Manter 5 workers
ligados o dia todo resolveria o pico, mas geraria custo ocioso na maior parte do tempo. A
diretoria pediu que **a capacidade de processamento acompanhe a demanda**.

## 2. Arquitetura

```
┌───────────────────┐  ┌───────────────────┐  ┌───────────────────┐
│ airflow-webserver │  │ airflow-scheduler │  │   airflow-flower  │
│      UI :8082     │  │   (+ triggerer)   │  │      UI :5555     │
└───────────────────┘  └───────────────────┘  └───────────────────┘
          │                │         │                  │
          │ lê estado      │ grava   │ publica tasks    │ monitora
          │                │         │                  │
          ▼                ▼         ▼                  ▼
┌──────────────────────────────┐  ┌──────────────────────────────────────────┐
│           postgres           │  │                  redis                   │
│     metadados do Airflow     │  │      fila "default" (broker Celery)      │
└──────────────────────────────┘  └──────────────────────────────────────────┘
                                            │                      │
                                            │ pegam tasks          │ LLEN default
                                            ▼                      ▼
                requests.get()    ┌───────────────────┐  ┌───────────────────┐
             ┌────────────────────┤   airflow-worker  │  │   autoscaler.py   │
             │                    │  (1 a 5, conc.=2) │◄─│  (no host, 15 s)  │
             │                    └───────────────────┘  └───────────────────┘
             │                              │
             │                              │
             │                              │ INSERT ... ON CONFLICT
             ▼                              ▼
┌────────────────────────┐        ┌──────────────────────────────────────────┐
│     FakeStore API      │        │           postgres_marketplace           │
│/users /products /carts │        │   usuarios, produtos, carrinhos, itens   │
└────────────────────────┘        └──────────────────────────────────────────┘
```

O `autoscaler.py` (seta `◄─`) ajusta a quantidade de workers com
`docker compose up -d --scale airflow-worker=N`, com base no `LLEN default` do Redis.

- **postgres**: metadados do Airflow (DAGs, execuções, estado de cada task).
- **postgres_marketplace**: onde Users/Products/Carts capturados da FakeStore API são
  gravados (porta `5435` no host, para inspeção com qualquer cliente SQL).
- **redis**: broker Celery — a fila `default` onde o scheduler publica as tasks.
- **airflow-webserver** (`http://localhost:8082`), **airflow-scheduler**,
  **airflow-triggerer**: núcleo central do Airflow.
- **airflow-flower** (`http://localhost:5555`): painel dos workers Celery.
- **airflow-worker**: serviço **escalável** — um único serviço no `docker-compose.yaml`,
  replicado em tempo real com `--scale`, manualmente ou pelo `scripts/autoscaler.py`.

## 3. DAG: `fakestore_ingestion_pipeline`

- `captura` (TaskGroup): `capturar_usuarios`, `capturar_produtos`, `capturar_carrinhos` —
  3 tasks **sem dependência entre si**, publicadas juntas na fila e processadas em paralelo
  por workers diferentes. Cada uma tem retry com backoff exponencial e, após buscar os
  dados, aguarda `FAKESTORE_PROCESSING_SECONDS` (padrão 20s) para simular processamento.
- `persistencia` (TaskGroup): `preparar_schema` -> `salvar_usuarios` + `salvar_produtos`
  (paralelo) -> `salvar_carrinhos` (depende dos dois, por causa das FKs). Todas as
  gravações são **idempotentes** (`ON CONFLICT ... DO UPDATE`, ou delete+insert para os
  itens de carrinho): rodar a mesma captura de novo nunca duplica linha.
- TaskFlow API (`@dag`/`@task`/`@task_group`) em todo o pipeline; XComs automáticos via
  `return`; `catchup=False`; timezone `America/Sao_Paulo` via `pendulum`.

## 4. Como rodar

### 4.1. Pré-requisitos

- Docker Desktop rodando.
- Copiar `.env.example` para `.env` (ajustar `FAKESTORE_PROCESSING_SECONDS` se quiser
  testes mais rápidos em desenvolvimento).

```powershell
Copy-Item .env.example .env
```

### 4.2. Subir com 3 workers fixos (primeira entrega do enunciado)

```powershell
docker compose up -d --build --scale airflow-worker=3
docker compose ps
```

Acesse `http://localhost:8082` (login do `.env`, padrão `admin`/`admin`), ative e dispare a
DAG `fakestore_ingestion_pipeline`. Acesse `http://localhost:5555` e confira os 3 workers
"Online". Capture o Graph da execução (tudo verde) e a tela do Flower.

### 4.3. Derrubar e destruir os workers

```powershell
docker compose stop airflow-worker
docker compose rm -f airflow-worker
docker compose ps
```

### 4.4. Estrutura dinâmica: subir com 5, reduzir para 2 sem derrubar o resto

```powershell
docker compose up -d --scale airflow-worker=5
docker compose ps   # 5 workers, demais serviços intactos

docker compose up -d --scale airflow-worker=2
docker compose ps   # 2 workers; postgres/redis/webserver/scheduler nunca pararam
```

### 4.5. Autoscaling automático

1. Garanta que há pelo menos 1 worker no ar (`docker compose up -d --scale airflow-worker=1`).
2. Em um terminal **no host**, dentro da pasta do projeto, rode o autoscaler:

   ```powershell
   python scripts/autoscaler.py
   ```

3. Em outro terminal, dispare o pico (5 execuções simultâneas, cada uma com 3 tasks de
   captura de ~20s cada — 15 tasks competindo pela fila ao mesmo tempo):

   ```powershell
   .\scripts\disparar_pico.ps1 -Quantidade 5
   ```

4. Acompanhe o terminal do autoscaler: a contagem de workers deve subir (até o teto de 5)
   enquanto a fila estiver cheia e descer de volta (até o piso de 1) alguns minutos depois
   do pico passar. Confira também no Flower e no Graph da DAG (sem tasks `failed`).

A abordagem de escala e a fórmula usada estão documentadas no cabeçalho de
`scripts/autoscaler.py`; resumo:

- **Sinal de demanda**: tamanho da fila `default` no Redis (`LLEN default`). É o backlog
  real de tasks esperando um worker, a mesma informação que o Redis Commander/Flower
  mostrariam.
- **Alternativas consideradas**: API REST do Flower (descartada — dependeria do Flower
  sempre no ar e do seu formato de resposta; o Redis já é a fonte primária dessa
  informação) e consulta direta ao metadados do Airflow (descartada — misturaria a
  métrica de infraestrutura do broker com o estado interno do orquestrador).
- **Fórmula**: `desejado = clamp(ceil(fila / concorrencia_por_worker), 1, 5)`.
- **Subida**: imediata. **Descida**: só após 3 leituras seguidas indicando excesso de
  capacidade e um cooldown mínimo de 60s desde a última redução (evita *flapping*).
- **Sem perda de trabalho**: a redução usa `docker compose up -d --scale N`, que remove
  só os containers excedentes; o Compose manda SIGTERM antes do SIGKILL
  (`stop_grace_period: 90s`). **Correção de 06/12/2026**: com o padrão da imagem
  (`DUMB_INIT_SETSID=1`) o `dumb-init` repassava o SIGTERM a TODO o grupo de processos do
  container, inclusive as tasks em execução, que morriam na hora (`up_for_retry`, tentativas
  até 4) — o grace period só protegia o container, não a task. O worker agora define
  `DUMB_INIT_SETSID=0`: o sinal vai só ao processo principal do Celery, que faz o *warm
  shutdown* (para de aceitar tasks novas e termina as ativas). No pico final (redução 5->1
  com tasks em andamento) as 35 task instances ficaram `success` na tentativa 1. Retries
  automáticos + gravações idempotentes continuam como rede de segurança.
- **Healthcheck do worker espaçado** (`interval: 120s`): o `celery inspect ping` a cada 30s
  em 5 workers saturava os 2 núcleos do host e derrubava tudo para `unhealthy`.
- **`--no-deps` na escala**: o autoscaler passou a escalar com `--no-deps`, evitando que
  cada `up` reexecute o `airflow-init` (levava ~5 min e atrasava a subida em pleno pico).

### 4.6. Derrubar tudo

```powershell
docker compose down       # mantém os dados dos volumes
docker compose down -v    # remove também os volumes (reset total)
```

## 5. Limitação conhecida (documentada, não é bug)

Como o `airflow-worker` é um serviço escalável sem `hostname` fixo, cada cópia aparece no
Flower e nos logs com o ID do container (não com um nome fixo tipo `worker-1`). Além disso,
a leitura de log *ao vivo* de uma task em execução (o webserver buscando via HTTP na porta
8793 do worker que a executa) pode não resolver corretamente quando os workers são
efêmeros; o log completo, porém, sempre fica disponível depois que a task termina, porque
todos os workers compartilham o mesmo volume `./logs`.

O Redis desta stack (`redis:7.2-alpine`) não tem persistência customizada, mas isso NÃO
significa que qualquer reinício perde a fila: um `docker compose restart redis`
comum preserva a fila, porque o SIGTERM do `restart`
aciona o SAVE (RDB) padrão do Redis antes de sair, na mesma camada de disco do container.
A fila só seria perdida de fato num `kill -9` do processo ou na recriação do container sem
volume — cenários mais raros que um restart administrativo.

## 6. Requisitos obrigatórios atendidos

- **Fonte de dados**: FakeStore API (`/users`, `/products`, `/carts`), em
  `dags/fakestore_ingestion_pipeline.py`.
- **TaskFlow API**: a DAG usa `@dag`, `@task` e `@task_group`; as dependências saem da
  chamada das funções (ex.: `salvar_carrinhos(carrinhos)`).
- **XComs automáticos via `return`**: cada task de captura retorna a lista buscada, sem
  passar conexões ou credenciais entre tasks.
- **Agendamento**: `start_date` com `pendulum` em `America/Sao_Paulo` e `catchup=False`.

## 7. Evidências de execução

O relatório com as evidências de cada etapa (prints das UIs do Airflow e do Flower e
saídas de terminal, com antes e depois) está em
[`RELATORIO_EVIDENCIAS.pdf`](RELATORIO_EVIDENCIAS.pdf). As imagens e os logs que o
compõem estão em [`evidencias/`](evidencias/).
