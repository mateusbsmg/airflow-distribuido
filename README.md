# Atividade 02 - Airflow Distribuido (CeleryExecutor + Autoscaling)

## 1. Contexto

Voce e o arquiteto de solucoes de Engenharia de Dados da **Calango Investimentos**, que
acabou de adquirir 70% de um marketplace. Na primeira Black Friday apos a aquisicao, o
volume de vendas foi 8x maior que o normal entre 20h e 23h: com 2 workers fixos, as tasks
ficaram mais de uma hora na fila e os relatorios de vendas atrasaram. Manter 5 workers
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

- **postgres**: metadados do Airflow (DAGs, execucoes, estado de cada task).
- **postgres_marketplace**: onde Users/Products/Carts capturados da FakeStore API sao
  gravados (porta `5435` no host, para inspecao com qualquer cliente SQL).
- **redis**: broker Celery — a fila `default` onde o scheduler publica as tasks.
- **airflow-webserver** (`http://localhost:8082`), **airflow-scheduler**,
  **airflow-triggerer**: nucleo central do Airflow.
- **airflow-flower** (`http://localhost:5555`): painel dos workers Celery.
- **airflow-worker**: servico **escalavel** — um unico servico no `docker-compose.yaml`,
  replicado em tempo real com `--scale`, manualmente ou pelo `scripts/autoscaler.py`.

## 3. DAG: `fakestore_ingestion_pipeline`

- `captura` (TaskGroup): `capturar_usuarios`, `capturar_produtos`, `capturar_carrinhos` —
  3 tasks **sem dependencia entre si**, publicadas juntas na fila e processadas em paralelo
  por workers diferentes. Cada uma tem retry com backoff exponencial e, apos buscar os
  dados, aguarda `FAKESTORE_PROCESSING_SECONDS` (padrao 20s) para simular processamento.
- `persistencia` (TaskGroup): `preparar_schema` -> `salvar_usuarios` + `salvar_produtos`
  (paralelo) -> `salvar_carrinhos` (depende dos dois, por causa das FKs). Todas as
  gravacoes sao **idempotentes** (`ON CONFLICT ... DO UPDATE`, ou delete+insert para os
  itens de carrinho): rodar a mesma captura de novo nunca duplica linha.
- TaskFlow API (`@dag`/`@task`/`@task_group`) em todo o pipeline; XComs automaticos via
  `return`; `catchup=False`; timezone `America/Sao_Paulo` via `pendulum`.

## 4. Como rodar

### 4.1. Pre-requisitos

- Docker Desktop rodando.
- Copiar `.env.example` para `.env` (ajustar `FAKESTORE_PROCESSING_SECONDS` se quiser
  testes mais rapidos em desenvolvimento).

```powershell
Copy-Item .env.example .env
```

### 4.2. Subir com 3 workers fixos (primeira entrega do enunciado)

```powershell
docker compose up -d --build --scale airflow-worker=3
docker compose ps
```

Acesse `http://localhost:8082` (login do `.env`, padrao `admin`/`admin`), ative e dispare a
DAG `fakestore_ingestion_pipeline`. Acesse `http://localhost:5555` e confira os 3 workers
"Online". Capture o Graph da execucao (tudo verde) e a tela do Flower.

### 4.3. Derrubar e destruir os workers

```powershell
docker compose stop airflow-worker
docker compose rm -f airflow-worker
docker compose ps
```

### 4.4. Estrutura dinamica: subir com 5, reduzir para 2 sem derrubar o resto

```powershell
docker compose up -d --scale airflow-worker=5
docker compose ps   # 5 workers, demais servicos intactos

docker compose up -d --scale airflow-worker=2
docker compose ps   # 2 workers; postgres/redis/webserver/scheduler nunca pararam
```

### 4.5. Autoscaling automatico

1. Garanta que ha pelo menos 1 worker no ar (`docker compose up -d --scale airflow-worker=1`).
2. Em um terminal **no host**, dentro da pasta do projeto, rode o autoscaler:

   ```powershell
   python scripts/autoscaler.py
   ```

3. Em outro terminal, dispare o pico (5 execucoes simultaneas, cada uma com 3 tasks de
   captura de ~20s cada — 15 tasks competindo pela fila ao mesmo tempo):

   ```powershell
   .\scripts\disparar_pico.ps1 -Quantidade 5
   ```

4. Acompanhe o terminal do autoscaler: a contagem de workers deve subir (ate o teto de 5)
   enquanto a fila estiver cheia e descer de volta (ate o piso de 1) alguns minutos depois
   do pico passar. Confira tambem no Flower e no Graph da DAG (sem tasks `failed`).

A abordagem de escala e a formula usada estao documentadas no cabecalho de
`scripts/autoscaler.py`; resumo:

- **Sinal de demanda**: tamanho da fila `default` no Redis (`LLEN default`). E o backlog
  real de tasks esperando um worker, a mesma informacao que o Redis Commander/Flower
  mostrariam.
- **Alternativas consideradas**: API REST do Flower (descartada — dependeria do Flower
  sempre no ar e do seu formato de resposta; o Redis ja e a fonte primaria dessa
  informacao) e consulta direta ao metadados do Airflow (descartada — misturaria a
  metrica de infraestrutura do broker com o estado interno do orquestrador).
- **Formula**: `desejado = clamp(ceil(fila / concorrencia_por_worker), 1, 5)`.
- **Subida**: imediata. **Descida**: só após 3 leituras seguidas indicando excesso de
  capacidade e um cooldown minimo de 60s desde a ultima reducao (evita *flapping*).
- **Sem perda de trabalho**: a reducao usa `docker compose up -d --scale N`, que remove
  so os containers excedentes; o Compose manda SIGTERM antes do SIGKILL
  (`stop_grace_period: 90s`). **Correcao de 06/12/2026**: com o padrao da imagem
  (`DUMB_INIT_SETSID=1`) o `dumb-init` repassava o SIGTERM a TODO o grupo de processos do
  container, inclusive as tasks em execucao, que morriam na hora (`up_for_retry`, tentativas
  ate 4) — o grace period so protegia o container, nao a task. O worker agora define
  `DUMB_INIT_SETSID=0`: o sinal vai so ao processo principal do Celery, que faz o *warm
  shutdown* (para de aceitar tasks novas e termina as ativas). No pico final (reducao 5->1
  com tasks em andamento) as 35 task instances ficaram `success` na tentativa 1. Retries
  automaticos + gravacoes idempotentes continuam como rede de seguranca.
- **Healthcheck do worker espacado** (`interval: 120s`): o `celery inspect ping` a cada 30s
  em 5 workers saturava os 2 nucleos do host e derrubava tudo para `unhealthy`.
- **`--no-deps` na escala**: o autoscaler passou a escalar com `--no-deps`, evitando que
  cada `up` reexecute o `airflow-init` (levava ~5 min e atrasava a subida em pleno pico).

### 4.6. Derrubar tudo

```powershell
docker compose down       # mantem os dados dos volumes
docker compose down -v    # remove tambem os volumes (reset total)
```

## 5. Limitacao conhecida (documentada, nao e bug)

Como o `airflow-worker` e um servico escalavel sem `hostname` fixo, cada copia aparece no
Flower e nos logs com o ID do container (nao com um nome fixo tipo `worker-1`). Alem disso,
a leitura de log *ao vivo* de uma task em execucao (o webserver buscando via HTTP na porta
8793 do worker que a executa) pode nao resolver corretamente quando os workers sao
efemeros; o log completo, porem, sempre fica disponivel depois que a task termina, porque
todos os workers compartilham o mesmo volume `./logs`.

O Redis desta stack (`redis:7.2-alpine`) nao tem persistencia customizada, mas isso NAO
significa que qualquer reinicio perde a fila: um `docker compose restart redis`
comum preserva a fila, porque o SIGTERM do `restart`
aciona o SAVE (RDB) padrao do Redis antes de sair, na mesma camada de disco do container.
A fila so seria perdida de fato num `kill -9` do processo ou na recriacao do container sem
volume — cenarios mais raros que um restart administrativo.

## 6. Requisitos obrigatorios atendidos

- **Fonte de dados**: FakeStore API (`/users`, `/products`, `/carts`), em
  `dags/fakestore_ingestion_pipeline.py`.
- **TaskFlow API**: a DAG usa `@dag`, `@task` e `@task_group`; as dependencias saem da
  chamada das funcoes (ex.: `salvar_carrinhos(carrinhos)`).
- **XComs automaticos via `return`**: cada task de captura retorna a lista buscada, sem
  passar conexoes ou credenciais entre tasks.
- **Agendamento**: `start_date` com `pendulum` em `America/Sao_Paulo` e `catchup=False`.

## 7. Evidencias de execucao

O relatorio com as evidencias de cada etapa (prints das UIs do Airflow e do Flower e
saidas de terminal, com antes e depois) esta em
[`RELATORIO_EVIDENCIAS.pdf`](RELATORIO_EVIDENCIAS.pdf). As imagens e os logs que o
compoem estao em [`evidencias/`](evidencias/).
