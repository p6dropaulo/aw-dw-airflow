from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values

from aw_etl.util import (
    CONN_ORIGEM, CONN_STAGE, CONN_DW, DS_STAGE, DS_DW,
    linhas_nativas, ler_stage, transicao_estado_stage,
)
from aw_etl.transformacoes import (
    transformar_dim_produto, transformar_dim_cliente,
    transformar_dim_territorio, transformar_dim_vendedor,
    transformar_fato_vendas,
)
from aw_etl.scd2 import carga_dim_scd2


def _devolver_lote_em_falha(context):
    transicao_estado_stage("PRONTO", ["CARREGANDO"])


def _reservar_lote():
    if not transicao_estado_stage("CARREGANDO", ["PRONTO"]):
        raise AirflowSkipException("Nenhum lote pronto no stage")


def _carga_dim_produto():
    product = ler_stage("product",
                        ["productid", "name", "productnumber", "color",
                         "productsubcategoryid", "modifieddate"])
    if product.empty:
        print("dim_produto: lote vazio, nada a fazer.")
        return
    subcategory = ler_stage("product_subcategory",
                            ["productsubcategoryid", "productcategoryid", "name", "modifieddate"])
    category = ler_stage("product_category",
                         ["productcategoryid", "name", "modifieddate"])
    df = transformar_dim_produto(product, subcategory, category)
    carga_dim_scd2("dim_produto", "id_produto_origem",
                   ["nome_produto", "numero_produto", "cor", "subcategoria", "categoria"], df)


def _carga_dim_cliente():
    customer = ler_stage("customer", ["customerid", "personid", "storeid", "modifieddate"])
    if customer.empty:
        print("dim_cliente: lote vazio, nada a fazer.")
        return
    store = ler_stage("store", ["businessentityid", "name", "modifieddate"])
    person = ler_stage("person",
                       ["businessentityid", "firstname", "middlename", "lastname", "modifieddate"])
    df = transformar_dim_cliente(customer, store, person)
    carga_dim_scd2("dim_cliente", "id_cliente_origem",
                   ["nome_cliente", "tipo_cliente"], df)


def _carga_dim_territorio():
    territory = ler_stage("sales_territory",
                          ["territoryid", "name", "countryregioncode", "group_name", "modifieddate"])
    df = transformar_dim_territorio(territory)
    carga_dim_scd2("dim_territorio", "id_territorio_origem",
                   ["regiao", "pais", "grupo"], df)


def _carga_dim_vendedor():
    sales_person = ler_stage("sales_person", ["businessentityid", "salesquota", "modifieddate"])
    person = ler_stage("person",
                       ["businessentityid", "firstname", "middlename", "lastname", "modifieddate"])
    df = transformar_dim_vendedor(sales_person, person)
    carga_dim_scd2("dim_vendedor", "id_vendedor_origem",
                   ["nome_vendedor", "cota_vendas"], df,
                   tipos={"cota_vendas": "NUMERIC(19,4)"})


COLUNAS_FATO = [
    "sales_order_id", "sales_order_detail_id", "id_produto", "id_cliente",
    "id_territorio", "id_vendedor", "flag_online", "data_pedido", "quantidade",
    "preco_unitario", "desconto_pct", "valor_bruto", "valor_desconto",
    "valor_liquido", "frete_rateado", "dt_modificacao",
]


def _carga_fato_vendas():
    header = ler_stage("sales_order_header",
                       ["salesorderid", "orderdate", "customerid", "territoryid",
                        "salespersonid", "onlineorderflag", "subtotal", "freight", "modifieddate"])
    detail = ler_stage("sales_order_detail",
                       ["salesorderdetailid", "salesorderid", "productid",
                        "orderqty", "unitprice", "unitpricediscount", "linetotal", "modifieddate"])

    if header.empty or detail.empty:
        print("carga_fato_vendas: lote vazio, nada a fazer.")
        return

    df = transformar_fato_vendas(header, detail)
    print(f"carga_fato_vendas: {len(df)} linhas transformadas")

    dw = PostgresHook(postgres_conn_id=CONN_DW)
    conn = dw.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TEMPORARY TABLE tmp_fato (
                    sales_order_id         INTEGER,
                    sales_order_detail_id  INTEGER,
                    id_produto             INTEGER,
                    id_cliente             INTEGER,
                    id_territorio          INTEGER,
                    id_vendedor            INTEGER,
                    flag_online            BOOLEAN,
                    data_pedido            DATE,
                    quantidade             INTEGER,
                    preco_unitario         NUMERIC(19,4),
                    desconto_pct           NUMERIC(5,4),
                    valor_bruto            NUMERIC(19,4),
                    valor_desconto         NUMERIC(19,4),
                    valor_liquido          NUMERIC(19,4),
                    frete_rateado          NUMERIC(19,4),
                    dt_modificacao         TIMESTAMP
                ) ON COMMIT DROP
            """)
            execute_values(cur, "INSERT INTO tmp_fato VALUES %s",
                           linhas_nativas(df, COLUNAS_FATO), page_size=5000)

            cur.execute("""
                INSERT INTO fato_vendas
                    (sk_data, sk_produto, sk_cliente, sk_territorio, sk_vendedor, sk_canal,
                     sales_order_id, sales_order_detail_id,
                     quantidade, preco_unitario, desconto_pct,
                     valor_bruto, valor_desconto, valor_liquido, frete_rateado,
                     dt_modificacao, dt_carga)
                SELECT dd.sk_data, dp.sk_produto, dc.sk_cliente, dt.sk_territorio,
                       dv.sk_vendedor, ca.sk_canal,
                       t.sales_order_id, t.sales_order_detail_id,
                       t.quantidade, t.preco_unitario, t.desconto_pct,
                       t.valor_bruto, t.valor_desconto, t.valor_liquido, t.frete_rateado,
                       t.dt_modificacao, now()
                FROM tmp_fato t
                JOIN dim_data       dd ON dd.data = t.data_pedido
                JOIN dim_produto    dp ON dp.id_produto_origem = t.id_produto
                                      AND t.data_pedido >= dp.dt_inicio_vigencia::date
                                      AND t.data_pedido <  dp.dt_fim_vigencia::date
                JOIN dim_cliente    dc ON dc.id_cliente_origem = t.id_cliente
                                      AND t.data_pedido >= dc.dt_inicio_vigencia::date
                                      AND t.data_pedido <  dc.dt_fim_vigencia::date
                JOIN dim_territorio dt ON dt.id_territorio_origem = t.id_territorio
                                      AND t.data_pedido >= dt.dt_inicio_vigencia::date
                                      AND t.data_pedido <  dt.dt_fim_vigencia::date
                JOIN dim_vendedor   dv ON dv.id_vendedor_origem = t.id_vendedor
                                      AND t.data_pedido >= dv.dt_inicio_vigencia::date
                                      AND t.data_pedido <  dv.dt_fim_vigencia::date
                JOIN dim_canal      ca ON ca.flag_online = t.flag_online
                ON CONFLICT (sales_order_id, sales_order_detail_id) DO UPDATE SET
                    sk_data        = EXCLUDED.sk_data,
                    sk_produto     = EXCLUDED.sk_produto,
                    sk_cliente     = EXCLUDED.sk_cliente,
                    sk_territorio  = EXCLUDED.sk_territorio,
                    sk_vendedor    = EXCLUDED.sk_vendedor,
                    sk_canal       = EXCLUDED.sk_canal,
                    quantidade     = EXCLUDED.quantidade,
                    preco_unitario = EXCLUDED.preco_unitario,
                    desconto_pct   = EXCLUDED.desconto_pct,
                    valor_bruto    = EXCLUDED.valor_bruto,
                    valor_desconto = EXCLUDED.valor_desconto,
                    valor_liquido  = EXCLUDED.valor_liquido,
                    frete_rateado  = EXCLUDED.frete_rateado,
                    dt_modificacao = EXCLUDED.dt_modificacao,
                    dt_carga       = now()
            """)
            gravadas = cur.rowcount

            if gravadas != len(df):
                raise ValueError(
                    f"{len(df)} linhas na temporária, mas só {gravadas} gravadas: "
                    "há registros sem dimensão correspondente."
                )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    print(f"carga_fato_vendas: {gravadas} linhas gravadas (inseridas/atualizadas)")


def _sincronizar_exclusoes():
    keys = ler_stage("sales_order_key", ["salesorderid", "salesorderdetailid"])
    if keys.empty:
        raise ValueError("sales_order_key veio vazia: proteção contra apagar o DW inteiro.")

    dw = PostgresHook(postgres_conn_id=CONN_DW)
    conn = dw.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TEMPORARY TABLE tmp_keys (
                    salesorderid       INTEGER,
                    salesorderdetailid INTEGER
                ) ON COMMIT DROP
            """)
            execute_values(cur, "INSERT INTO tmp_keys VALUES %s",
                           linhas_nativas(keys, ["salesorderid", "salesorderdetailid"]), page_size=5000)

            cur.execute("""
                DELETE FROM fato_vendas f
                WHERE NOT EXISTS (
                    SELECT 1 FROM tmp_keys k
                    WHERE k.salesorderid = f.sales_order_id
                      AND k.salesorderdetailid = f.sales_order_detail_id
                )
            """)
            excluidas = cur.rowcount
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    print(f"sincronizar_exclusoes: {excluidas} linhas excluídas da fato_vendas")


def _atualizar_watermark():
    stg = PostgresHook(postgres_conn_id=CONN_STAGE)
    rows = stg.get_records("SELECT entidade, max_mod, linhas FROM controle_lote")

    dw = PostgresHook(postgres_conn_id=CONN_DW)
    conn = dw.get_conn()
    try:
        with conn.cursor() as cur:
            for entidade, max_mod, linhas in rows:
                if max_mod is not None:
                    cur.execute(
                        "UPDATE etl_control SET ultima_carga = %s, ultima_execucao = now(), "
                        "linhas_processadas = %s WHERE tabela_origem = %s",
                        (max_mod, linhas, entidade),
                    )
                    print(f"Watermark {entidade} atualizada para {max_mod} ({linhas} linhas)")
                else:
                    cur.execute(
                        "UPDATE etl_control SET ultima_execucao = now(), linhas_processadas = 0 "
                        "WHERE tabela_origem = %s",
                        (entidade,),
                    )
                    print(f"Sem dados novos para {entidade}. Watermark mantida.")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _validar_carga():
    src = MsSqlHook(mssql_conn_id=CONN_ORIGEM)
    dw = PostgresHook(postgres_conn_id=CONN_DW)

    n_src, soma_src = src.get_first(
        "SELECT COUNT(*), SUM(LineTotal) FROM Sales.SalesOrderDetail"
    )
    n_dw, soma_dw = dw.get_first(
        "SELECT COUNT(*), SUM(valor_liquido) FROM fato_vendas"
    )
    print(f"Origem: {n_src} itens | valor líquido {soma_src}")
    print(f"DW:     {n_dw} itens | valor líquido {soma_dw}")

    if n_src != n_dw:
        raise ValueError(f"Contagem divergente: origem={n_src}, DW={n_dw}")
    if abs(float(soma_src) - float(soma_dw)) > 1.0:
        raise ValueError("Soma do valor líquido divergente entre origem e DW")
    print("Validação OK: origem e DW reconciliados.")


def _liberar_stage():
    transicao_estado_stage("LIVRE", ["CARREGANDO"])


default_args = {
    "owner": "pedro",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="carga_dw",
    description="Carrega o stage transformado para o DW (Star Schema) com SCD2.",
    start_date=datetime(2024, 1, 1),
    schedule=[DS_STAGE],
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["carga", "dw"],
    doc_md="""### DAG carga_dw
Disparada pelo Dataset `DS_STAGE`. Reserva o lote no stage, carrega as 4 dimensões
(SCD2), a fato_vendas, sincroniza exclusões, atualiza a watermark em `etl_control`
e valida a carga. Ao final, libera o stage e emite `DS_DW` para os indicadores.""",
    on_failure_callback=_devolver_lote_em_falha,
) as dag:

    reservar_lote = PythonOperator(
        task_id="reservar_lote", python_callable=_reservar_lote)

    carga_dim_produto = PythonOperator(
        task_id="carga_dim_produto", python_callable=_carga_dim_produto)
    carga_dim_cliente = PythonOperator(
        task_id="carga_dim_cliente", python_callable=_carga_dim_cliente)
    carga_dim_territorio = PythonOperator(
        task_id="carga_dim_territorio", python_callable=_carga_dim_territorio)
    carga_dim_vendedor = PythonOperator(
        task_id="carga_dim_vendedor", python_callable=_carga_dim_vendedor)

    carga_fato_vendas = PythonOperator(
        task_id="carga_fato_vendas", python_callable=_carga_fato_vendas)
    sincronizar_exclusoes = PythonOperator(
        task_id="sincronizar_exclusoes", python_callable=_sincronizar_exclusoes)
    atualizar_watermark = PythonOperator(
        task_id="atualizar_watermark", python_callable=_atualizar_watermark)
    validar_carga = PythonOperator(
        task_id="validar_carga", python_callable=_validar_carga)
    liberar_stage = PythonOperator(
        task_id="liberar_stage",
        python_callable=_liberar_stage,
        outlets=[DS_DW],
    )

    (reservar_lote
     >> [carga_dim_produto, carga_dim_cliente, carga_dim_territorio, carga_dim_vendedor]
     >> carga_fato_vendas >> sincronizar_exclusoes >> atualizar_watermark
     >> validar_carga >> liberar_stage)
