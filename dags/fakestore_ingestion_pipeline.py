from __future__ import annotations

import logging
import os
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

import pendulum
import requests
from airflow.decorators import dag, task, task_group
from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

FAKESTORE_BASE_URL = "https://fakestoreapi.com"
POSTGRES_CONN_ID = "postgres_marketplace"
SCHEMA_SQL_PATH = Path(__file__).resolve().parents[1] / "include" / "sql" / "create_tables.sql"

# Tempo de processamento simulado após cada captura. O enunciado pede que o
# pico seja simulado com tasks de ~20s; em desenvolvimento, exporte
# FAKESTORE_PROCESSING_SECONDS=2 (ou outro valor baixo) para iterar rápido.
PROCESSING_SECONDS = int(os.environ.get("FAKESTORE_PROCESSING_SECONDS", "20"))


# --------------------------------------------------------------------------- #
# Callbacks de ciclo de vida
# --------------------------------------------------------------------------- #
def alerta_falha(context: dict[str, Any]) -> None:
    ti = context["task_instance"]
    logger.error(
        "[ALERTA] Task '%s' falhou na DAG '%s' (run_id=%s).",
        ti.task_id,
        ti.dag_id,
        context["run_id"],
    )


def alerta_retry(context: dict[str, Any]) -> None:
    ti = context["task_instance"]
    logger.warning(
        "[RETRY] Task '%s' tentando novamente (tentativa %s).",
        ti.task_id,
        ti.try_number,
    )


@dag(
    dag_id="fakestore_ingestion_pipeline",
    description=(
        "Captura Users/Products/Carts da FakeStore API em paralelo e persiste "
        "no PostgreSQL, distribuindo a execucao entre workers Celery."
    ),
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    # Precisa ser > 1 para permitir disparar várias execuções simultâneas na
    # simulação de pico (o enunciado pede ao menos 5 ao mesmo tempo).
    max_active_runs=10,
    default_args={
        "owner": "time-dados-calango",
        "retries": 3,
        "retry_delay": timedelta(seconds=15),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=3),
        "on_failure_callback": alerta_falha,
        "on_retry_callback": alerta_retry,
    },
    tags=["calango", "marketplace", "fakestore", "celery", "distribuido"],
)
def fakestore_ingestion_pipeline():

    # ----------------------------------------------------------------- #
    # Captura: 3 tasks independentes -> o scheduler publica as três ao
    # mesmo tempo na fila e cada uma pode ser pega por um worker diferente.
    # ----------------------------------------------------------------- #
    @task_group(group_id="captura")
    def captura():
        @task(task_id="capturar_usuarios")
        def capturar_usuarios() -> list[dict[str, Any]]:
            try:
                resp = requests.get(f"{FAKESTORE_BASE_URL}/users", timeout=10)
                resp.raise_for_status()
            except requests.exceptions.RequestException as exc:
                raise AirflowException(f"Erro ao buscar usuarios: {exc}") from exc

            dados = resp.json()
            if not dados:
                raise AirflowException("API retornou lista de usuarios vazia.")

            logger.info("Recebidos %d usuarios da FakeStore API.", len(dados))
            time.sleep(PROCESSING_SECONDS)
            return dados

        @task(task_id="capturar_produtos")
        def capturar_produtos() -> list[dict[str, Any]]:
            try:
                resp = requests.get(f"{FAKESTORE_BASE_URL}/products", timeout=10)
                resp.raise_for_status()
            except requests.exceptions.RequestException as exc:
                raise AirflowException(f"Erro ao buscar produtos: {exc}") from exc

            dados = resp.json()
            if not dados:
                raise AirflowException("API retornou lista de produtos vazia.")

            logger.info("Recebidos %d produtos da FakeStore API.", len(dados))
            time.sleep(PROCESSING_SECONDS)
            return dados

        @task(task_id="capturar_carrinhos")
        def capturar_carrinhos() -> list[dict[str, Any]]:
            try:
                resp = requests.get(f"{FAKESTORE_BASE_URL}/carts", timeout=10)
                resp.raise_for_status()
            except requests.exceptions.RequestException as exc:
                raise AirflowException(f"Erro ao buscar carrinhos: {exc}") from exc

            dados = resp.json()
            if not dados:
                raise AirflowException("API retornou lista de carrinhos vazia.")

            logger.info("Recebidos %d carrinhos da FakeStore API.", len(dados))
            time.sleep(PROCESSING_SECONDS)
            return dados

        return capturar_usuarios(), capturar_produtos(), capturar_carrinhos()

    # ----------------------------------------------------------------- #
    # Persistência: schema -> (usuários, produtos) em paralelo -> carrinhos
    # (carrinhos depende de usuários e produtos existirem, por causa das FKs).
    # Todas as gravações são idempotentes (upsert / delete+insert).
    # ----------------------------------------------------------------- #
    @task_group(group_id="persistencia")
    def persistencia(usuarios, produtos, carrinhos):
        @task(task_id="preparar_schema")
        def preparar_schema() -> None:
            hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
            ddl = SCHEMA_SQL_PATH.read_text(encoding="utf-8")
            hook.run(ddl)

        @task(task_id="salvar_usuarios")
        def salvar_usuarios(lista: list[dict[str, Any]]) -> None:
            sql = """
                INSERT INTO usuarios (id, email, username, nome, sobrenome, telefone, atualizado_em)
                VALUES (%(id)s, %(email)s, %(username)s, %(nome)s, %(sobrenome)s, %(telefone)s, now())
                ON CONFLICT (id) DO UPDATE SET
                    email = EXCLUDED.email,
                    username = EXCLUDED.username,
                    nome = EXCLUDED.nome,
                    sobrenome = EXCLUDED.sobrenome,
                    telefone = EXCLUDED.telefone,
                    atualizado_em = EXCLUDED.atualizado_em;
            """
            registros = [
                {
                    "id": u["id"],
                    "email": u.get("email"),
                    "username": u.get("username"),
                    "nome": u.get("name", {}).get("firstname"),
                    "sobrenome": u.get("name", {}).get("lastname"),
                    "telefone": u.get("phone"),
                }
                for u in lista
            ]
            hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
            conn = hook.get_conn()
            try:
                with conn.cursor() as cursor:
                    cursor.executemany(sql, registros)
                conn.commit()
            finally:
                conn.close()
            logger.info("Upsert idempotente de %d usuarios.", len(registros))

        @task(task_id="salvar_produtos")
        def salvar_produtos(lista: list[dict[str, Any]]) -> None:
            sql = """
                INSERT INTO produtos (id, titulo, preco, descricao, categoria, imagem_url,
                                       avaliacao_media, avaliacao_quantidade, atualizado_em)
                VALUES (%(id)s, %(titulo)s, %(preco)s, %(descricao)s, %(categoria)s, %(imagem_url)s,
                        %(avaliacao_media)s, %(avaliacao_quantidade)s, now())
                ON CONFLICT (id) DO UPDATE SET
                    titulo = EXCLUDED.titulo,
                    preco = EXCLUDED.preco,
                    descricao = EXCLUDED.descricao,
                    categoria = EXCLUDED.categoria,
                    imagem_url = EXCLUDED.imagem_url,
                    avaliacao_media = EXCLUDED.avaliacao_media,
                    avaliacao_quantidade = EXCLUDED.avaliacao_quantidade,
                    atualizado_em = EXCLUDED.atualizado_em;
            """
            registros = [
                {
                    "id": p["id"],
                    "titulo": p.get("title"),
                    "preco": p.get("price"),
                    "descricao": p.get("description"),
                    "categoria": p.get("category"),
                    "imagem_url": p.get("image"),
                    "avaliacao_media": p.get("rating", {}).get("rate"),
                    "avaliacao_quantidade": p.get("rating", {}).get("count"),
                }
                for p in lista
            ]
            hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
            conn = hook.get_conn()
            try:
                with conn.cursor() as cursor:
                    cursor.executemany(sql, registros)
                conn.commit()
            finally:
                conn.close()
            logger.info("Upsert idempotente de %d produtos.", len(registros))

        @task(task_id="salvar_carrinhos")
        def salvar_carrinhos(lista: list[dict[str, Any]]) -> None:
            sql_carrinho = """
                INSERT INTO carrinhos (id, usuario_id, data_criacao, atualizado_em)
                VALUES (%(id)s, %(usuario_id)s, %(data_criacao)s, now())
                ON CONFLICT (id) DO UPDATE SET
                    usuario_id = EXCLUDED.usuario_id,
                    data_criacao = EXCLUDED.data_criacao,
                    atualizado_em = EXCLUDED.atualizado_em;
            """
            sql_delete_itens = "DELETE FROM carrinho_itens WHERE carrinho_id = %(id)s;"
            sql_insert_item = """
                INSERT INTO carrinho_itens (carrinho_id, produto_id, quantidade)
                VALUES (%(carrinho_id)s, %(produto_id)s, %(quantidade)s)
                ON CONFLICT (carrinho_id, produto_id) DO UPDATE SET
                    quantidade = EXCLUDED.quantidade;
            """
            hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
            conn = hook.get_conn()
            try:
                with conn.cursor() as cursor:
                    for carrinho in lista:
                        cursor.execute(
                            sql_carrinho,
                            {
                                "id": carrinho["id"],
                                "usuario_id": carrinho.get("userId"),
                                "data_criacao": carrinho.get("date"),
                            },
                        )
                        cursor.execute(sql_delete_itens, {"id": carrinho["id"]})
                        for item in carrinho.get("products", []):
                            cursor.execute(
                                sql_insert_item,
                                {
                                    "carrinho_id": carrinho["id"],
                                    "produto_id": item.get("productId"),
                                    "quantidade": item.get("quantity"),
                                },
                            )
                conn.commit()
            finally:
                conn.close()
            logger.info("Upsert idempotente de %d carrinhos.", len(lista))

        schema_pronto = preparar_schema()
        usuarios_salvos = salvar_usuarios(usuarios)
        produtos_salvos = salvar_produtos(produtos)
        schema_pronto >> [usuarios_salvos, produtos_salvos]

        carrinhos_salvos = salvar_carrinhos(carrinhos)
        [usuarios_salvos, produtos_salvos] >> carrinhos_salvos

    usuarios, produtos, carrinhos = captura()
    persistencia(usuarios, produtos, carrinhos)


fakestore_ingestion_pipeline()
