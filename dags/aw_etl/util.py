from decimal import Decimal, ROUND_HALF_UP

import pandas as pd
from airflow.datasets import Dataset
from airflow.providers.postgres.hooks.postgres import PostgresHook

CONN_ORIGEM = "aw_source"
CONN_STAGE = "aw_stage"
CONN_DW = "aw_dw"

DIR_KPIS = "/opt/airflow/sql/kpis"

DS_STAGE = Dataset("adventureworks://stage/lote_extraido")
DS_DW = Dataset("adventureworks://dw/carga_concluida")


def q4(value):
    return Decimal(str(value)).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)


def como_int(serie):
    return pd.to_numeric(serie).astype("Int64")


def linhas_nativas(df, colunas):
    saida = []
    for row in df[colunas].astype(object).itertuples(index=False, name=None):
        saida.append(tuple(
            None if (v is None or (not isinstance(v, (str, bytes)) and pd.isna(v))) else v
            for v in row
        ))
    return saida


def ler_stage(tabela, colunas):
    stg = PostgresHook(postgres_conn_id=CONN_STAGE)
    conn = stg.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT {', '.join(colunas)} FROM {tabela}")
            rows = cur.fetchall()
    finally:
        conn.close()
    return pd.DataFrame(rows, columns=colunas)


def transicao_estado_stage(novo_estado, estados_permitidos):
    stg = PostgresHook(postgres_conn_id=CONN_STAGE)
    conn = stg.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE stage_status SET estado = %s, dt_estado = now() "
                "WHERE id = 1 AND estado = ANY(%s)",
                (novo_estado, list(estados_permitidos)),
            )
            conn.commit()
            return cur.rowcount == 1
    finally:
        conn.close()


def estado_stage():
    stg = PostgresHook(postgres_conn_id=CONN_STAGE)
    return stg.get_first("SELECT estado FROM stage_status WHERE id = 1")[0]
