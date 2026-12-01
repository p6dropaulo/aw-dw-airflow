from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values

from aw_etl.util import CONN_DW, linhas_nativas


def carga_dim_scd2(tabela, col_nk, colunas_atributo, df, tipos=None):
    if df.empty:
        print(f"{tabela}: lote vazio, nada a fazer.")
        return

    tipos = tipos or {}
    todas = [col_nk] + colunas_atributo
    print(f"{tabela}: {len(df)} linhas lidas do stage")

    defs = ", ".join(
        f"{c} {tipos.get(c, 'INTEGER' if c == col_nk else 'TEXT')}" for c in todas
    )

    dw = PostgresHook(postgres_conn_id=CONN_DW)
    conn = dw.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE TEMPORARY TABLE tmp_dim ({defs}) ON COMMIT DROP")
            execute_values(cur, "INSERT INTO tmp_dim VALUES %s",
                           linhas_nativas(df, todas), page_size=5000)

            mudou = " OR ".join(f"d.{c} IS DISTINCT FROM t.{c}" for c in colunas_atributo)
            cur.execute(f"""
                UPDATE {tabela} d
                SET dt_fim_vigencia = now(), flag_atual = FALSE
                FROM tmp_dim t
                WHERE d.{col_nk} = t.{col_nk}
                  AND d.flag_atual = TRUE
                  AND ({mudou})
            """)
            encerradas = cur.rowcount

            cols = ", ".join(todas)
            cols_t = ", ".join(f"t.{c}" for c in todas)
            cur.execute(f"""
                INSERT INTO {tabela} ({cols}, dt_inicio_vigencia, dt_fim_vigencia, flag_atual)
                SELECT {cols_t},
                       CASE WHEN EXISTS (SELECT 1 FROM {tabela} ex WHERE ex.{col_nk} = t.{col_nk})
                            THEN now() ELSE '1900-01-01'::TIMESTAMP END,
                       '9999-12-31'::TIMESTAMP,
                       TRUE
                FROM tmp_dim t
                WHERE NOT EXISTS (
                    SELECT 1 FROM {tabela} d
                    WHERE d.{col_nk} = t.{col_nk} AND d.flag_atual = TRUE
                )
            """)
            inseridas = cur.rowcount

        conn.commit()
        print(f"{tabela}: {inseridas} versões inseridas, {encerradas} versões encerradas")
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
