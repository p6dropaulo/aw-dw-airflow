from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.python import PythonSensor
from psycopg2.extras import execute_values

from aw_etl.util import (
    CONN_ORIGEM, CONN_STAGE, CONN_DW, DS_STAGE,
    transicao_estado_stage,
)


def _liberar_stage_em_falha(context):
    transicao_estado_stage("LIVRE", ["EXTRAINDO"])


def _verificar_conexoes():
    src = MsSqlHook(mssql_conn_id=CONN_ORIGEM)
    stg = PostgresHook(postgres_conn_id=CONN_STAGE)
    dw = PostgresHook(postgres_conn_id=CONN_DW)

    r_src = src.get_first("SELECT 1")
    print(f"Origem (SQL Server): OK ({r_src})")

    r_stg = stg.get_first("SELECT 1")
    print(f"Stage (stage_adventureworks): OK ({r_stg})")

    r_dw = dw.get_first("SELECT 1")
    print(f"DW (PostgreSQL): OK ({r_dw})")


def _reservar_stage():
    return transicao_estado_stage("EXTRAINDO", ["LIVRE", "PRONTO"])


def _extrair_stage_referencias():
    src = MsSqlHook(mssql_conn_id=CONN_ORIGEM)
    stg = PostgresHook(postgres_conn_id=CONN_STAGE)
    conn = stg.get_conn()
    try:
        with conn.cursor() as cur:
            tabelas = [
                ("product_subcategory",
                 "SELECT ProductSubcategoryID, ProductCategoryID, Name, ModifiedDate FROM Production.ProductSubcategory"),
                ("product_category",
                 "SELECT ProductCategoryID, Name, ModifiedDate FROM Production.ProductCategory"),
                ("store",
                 "SELECT BusinessEntityID, Name, ModifiedDate FROM Sales.Store"),
                ("person",
                 "SELECT BusinessEntityID, FirstName, MiddleName, LastName, ModifiedDate FROM Person.Person"),
                ("sales_territory",
                 "SELECT TerritoryID, Name, CountryRegionCode, [Group], ModifiedDate FROM Sales.SalesTerritory"),
                ("sales_person",
                 "SELECT BusinessEntityID, SalesQuota, ModifiedDate FROM Sales.SalesPerson"),
            ]
            for tabela, query in tabelas:
                cur.execute(f"TRUNCATE TABLE {tabela}")
                rows = [tuple(r) for r in src.get_records(query)]
                if rows:
                    execute_values(cur, f"INSERT INTO {tabela} VALUES %s", rows, page_size=5000)
                print(f"{tabela}: {len(rows)} linhas")
        conn.commit()
    finally:
        conn.close()


def _extrair_stage_produto():
    src = MsSqlHook(mssql_conn_id=CONN_ORIGEM)
    stg = PostgresHook(postgres_conn_id=CONN_STAGE)
    dw = PostgresHook(postgres_conn_id=CONN_DW)

    wm = dw.get_first(
        "SELECT ultima_carga FROM etl_control WHERE tabela_origem = %s",
        parameters=("Production.Product",),
    )[0]
    print(f"Watermark produto: {wm}")

    rows = [tuple(r) for r in src.get_records("""
        SELECT p.ProductID, p.Name, p.ProductNumber, p.Color,
               p.ProductSubcategoryID, p.ModifiedDate,
               dt_mod.v AS dt_mod
        FROM Production.Product p
        LEFT JOIN Production.ProductSubcategory sc
               ON sc.ProductSubcategoryID = p.ProductSubcategoryID
        LEFT JOIN Production.ProductCategory c
               ON c.ProductCategoryID = sc.ProductCategoryID
        CROSS APPLY (
            SELECT MAX(v) AS v FROM (VALUES
                (p.ModifiedDate),
                (sc.ModifiedDate),
                (c.ModifiedDate)
            ) t(v)
        ) dt_mod
        WHERE dt_mod.v >= %s
    """, parameters=(wm,))]

    conn = stg.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE product")
            if rows:
                stage_rows = [r[:-1] for r in rows]
                execute_values(cur, "INSERT INTO product VALUES %s", stage_rows, page_size=5000)
        conn.commit()
    finally:
        conn.close()

    max_mod = max(r[-1] for r in rows).isoformat() if rows else None
    result = {"max_mod": max_mod, "linhas": len(rows)}
    print(f"extrair_stage_produto: {result}")
    return result


def _extrair_stage_cliente():
    src = MsSqlHook(mssql_conn_id=CONN_ORIGEM)
    stg = PostgresHook(postgres_conn_id=CONN_STAGE)
    dw = PostgresHook(postgres_conn_id=CONN_DW)

    wm = dw.get_first(
        "SELECT ultima_carga FROM etl_control WHERE tabela_origem = %s",
        parameters=("Sales.Customer",),
    )[0]
    print(f"Watermark cliente: {wm}")

    rows = [tuple(r) for r in src.get_records("""
        SELECT c.CustomerID, c.PersonID, c.StoreID, c.ModifiedDate,
               dt_mod.v AS dt_mod
        FROM Sales.Customer c
        LEFT JOIN Sales.Store s   ON s.BusinessEntityID = c.StoreID
        LEFT JOIN Person.Person p ON p.BusinessEntityID = c.PersonID
        CROSS APPLY (
            SELECT MAX(v) AS v FROM (VALUES
                (c.ModifiedDate),
                (s.ModifiedDate),
                (p.ModifiedDate)
            ) t(v)
        ) dt_mod
        WHERE dt_mod.v >= %s
    """, parameters=(wm,))]

    conn = stg.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE customer")
            if rows:
                stage_rows = [r[:-1] for r in rows]
                execute_values(cur, "INSERT INTO customer VALUES %s", stage_rows, page_size=5000)
        conn.commit()
    finally:
        conn.close()

    max_mod = max(r[-1] for r in rows).isoformat() if rows else None
    result = {"max_mod": max_mod, "linhas": len(rows)}
    print(f"extrair_stage_cliente: {result}")
    return result


def _extrair_stage_vendas():
    src = MsSqlHook(mssql_conn_id=CONN_ORIGEM)
    stg = PostgresHook(postgres_conn_id=CONN_STAGE)
    dw = PostgresHook(postgres_conn_id=CONN_DW)

    wm = dw.get_first(
        "SELECT ultima_carga FROM etl_control WHERE tabela_origem = %s",
        parameters=("Sales.SalesOrderDetail",),
    )[0]
    print(f"Watermark vendas: {wm}")

    filtro_pedidos = """
        SELECT h.SalesOrderID,
               dt_mod.v AS dt_mod
        FROM Sales.SalesOrderHeader h
        CROSS APPLY (
            SELECT MAX(v) AS v FROM (VALUES
                (h.ModifiedDate),
                ((SELECT MAX(d2.ModifiedDate) FROM Sales.SalesOrderDetail d2
                  WHERE d2.SalesOrderID = h.SalesOrderID))
            ) t(v)
        ) dt_mod
        WHERE dt_mod.v >= %s
    """

    header_rows = [tuple(r) for r in src.get_records(f"""
        SELECT h.SalesOrderID, h.OrderDate, h.CustomerID, h.TerritoryID,
               h.SalesPersonID,
               CAST(h.OnlineOrderFlag AS BIT) AS OnlineOrderFlag,
               h.SubTotal, h.Freight, h.ModifiedDate
        FROM Sales.SalesOrderHeader h
        WHERE h.SalesOrderID IN (SELECT fp.SalesOrderID FROM ({filtro_pedidos}) fp)
    """, parameters=(wm,))]

    detail_rows = [tuple(r) for r in src.get_records(f"""
        SELECT d.SalesOrderDetailID, d.SalesOrderID, d.ProductID,
               d.OrderQty, d.UnitPrice, d.UnitPriceDiscount,
               d.LineTotal, d.ModifiedDate
        FROM Sales.SalesOrderDetail d
        WHERE d.SalesOrderID IN (SELECT fp.SalesOrderID FROM ({filtro_pedidos}) fp)
    """, parameters=(wm,))]

    dt_mod_rows = [tuple(r) for r in src.get_records(f"""
        SELECT fp.SalesOrderID, fp.dt_mod
        FROM ({filtro_pedidos}) fp
    """, parameters=(wm,))]

    conn = stg.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE sales_order_header")
            cur.execute("TRUNCATE TABLE sales_order_detail")
            cur.execute("TRUNCATE TABLE sales_order_key")

            if header_rows:
                execute_values(cur, "INSERT INTO sales_order_header VALUES %s",
                               header_rows, page_size=5000)
            if detail_rows:
                execute_values(cur, "INSERT INTO sales_order_detail VALUES %s",
                               detail_rows, page_size=5000)

            all_keys = [tuple(r) for r in src.get_records(
                "SELECT SalesOrderID, SalesOrderDetailID FROM Sales.SalesOrderDetail"
            )]
            if all_keys:
                execute_values(cur, "INSERT INTO sales_order_key VALUES %s",
                               all_keys, page_size=5000)
        conn.commit()
    finally:
        conn.close()

    max_mod = max(r[1] for r in dt_mod_rows).isoformat() if dt_mod_rows else None
    result = {"max_mod": max_mod, "linhas": len(detail_rows)}
    print(f"extrair_stage_vendas: {result}")
    return result


def _registrar_lote(ti):
    entidades = {
        "Production.Product": ti.xcom_pull(task_ids="extrair_stage_produto"),
        "Sales.Customer": ti.xcom_pull(task_ids="extrair_stage_cliente"),
        "Sales.SalesOrderDetail": ti.xcom_pull(task_ids="extrair_stage_vendas"),
    }

    stg = PostgresHook(postgres_conn_id=CONN_STAGE)
    conn = stg.get_conn()
    try:
        with conn.cursor() as cur:
            for entidade, resultado in entidades.items():
                max_mod = resultado.get("max_mod") if resultado else None
                linhas = resultado.get("linhas", 0) if resultado else 0
                cur.execute(
                    """INSERT INTO controle_lote (entidade, max_mod, linhas, dt_extracao)
                       VALUES (%s, %s, %s, now())
                       ON CONFLICT (entidade) DO UPDATE
                       SET max_mod = EXCLUDED.max_mod,
                           linhas = EXCLUDED.linhas,
                           dt_extracao = EXCLUDED.dt_extracao""",
                    (entidade, max_mod, linhas),
                )
                print(f"controle_lote: {entidade} -> max_mod={max_mod}, linhas={linhas}")
        conn.commit()
    finally:
        conn.close()

    if not transicao_estado_stage("PRONTO", ["EXTRAINDO"]):
        raise RuntimeError("Falha ao transicionar o stage para PRONTO (estado inesperado).")


default_args = {
    "owner": "pedro",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="extracao_stage",
    description="Copia dados da origem (SQL Server) para o stage sem transformação.",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["extracao", "stage"],
    doc_md="""### DAG extracao_stage
Copia as tabelas da origem (SQL Server AdventureWorks) para o stage (PostgreSQL)
sem nenhuma transformação. Produto, cliente e vendas usam watermark incremental;
tabelas de referência são copiadas integralmente. Ao final, registra o lote em
`controle_lote` e emite o Dataset `DS_STAGE` para disparar a `carga_dw`.""",
    on_failure_callback=_liberar_stage_em_falha,
) as dag:

    verificar_conexoes = PythonOperator(
        task_id="verificar_conexoes", python_callable=_verificar_conexoes)

    reservar_stage = PythonSensor(
        task_id="reservar_stage",
        python_callable=_reservar_stage,
        mode="reschedule",
        poke_interval=30,
        timeout=1800,
    )

    extrair_stage_referencias = PythonOperator(
        task_id="extrair_stage_referencias", python_callable=_extrair_stage_referencias)
    extrair_stage_produto = PythonOperator(
        task_id="extrair_stage_produto", python_callable=_extrair_stage_produto)
    extrair_stage_cliente = PythonOperator(
        task_id="extrair_stage_cliente", python_callable=_extrair_stage_cliente)
    extrair_stage_vendas = PythonOperator(
        task_id="extrair_stage_vendas", python_callable=_extrair_stage_vendas)

    registrar_lote = PythonOperator(
        task_id="registrar_lote",
        python_callable=_registrar_lote,
        outlets=[DS_STAGE],
    )

    verificar_conexoes >> reservar_stage >> [
        extrair_stage_referencias,
        extrair_stage_produto,
        extrair_stage_cliente,
        extrair_stage_vendas,
    ] >> registrar_lote
