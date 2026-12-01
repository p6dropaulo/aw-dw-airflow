import json
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from aw_etl.util import CONN_DW, DIR_KPIS, DS_DW


NOMES_KPI = {
    1: "Faturamento bruto por ano e região",
    2: "Ticket médio por cliente",
    3: "Desconto médio por categoria",
    4: "Quantidade por categoria e subcategoria",
    5: "Receita líquida total",
    6: "Desempenho por vendedor",
    7: "Proporção por canal",
    8: "Frete médio por região",
    9: "Pedidos por mês",
    10: "Top 10 produtos",
}


def _executar_kpi(id_kpi, **context):
    nome_kpi = NOMES_KPI[id_kpi]
    run_id = context["run_id"]

    arquivo = f"{DIR_KPIS}/kpi_{id_kpi:02d}.sql"
    with open(arquivo, encoding="utf-8") as f:
        sql = f.read()

    dw = PostgresHook(postgres_conn_id=CONN_DW)
    conn = dw.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            colunas = [desc[0] for desc in cur.description]
            rows = cur.fetchall()
            resultado = [dict(zip(colunas, row)) for row in rows]

            header = " | ".join(f"{c:>20s}" for c in colunas)
            print(header)
            print("-" * len(header))
            for i, row in enumerate(resultado[:50]):
                print(" | ".join(f"{str(row[c]):>20s}" for c in colunas))
            if len(resultado) > 50:
                print(f"... e mais {len(resultado) - 50} linhas")

            cur.execute(
                """INSERT INTO kpi_resultado (id_kpi, nome_kpi, run_id, qtd_linhas, colunas, resultado)
                   VALUES (%s, %s, %s, %s, %s, %s)""",
                (id_kpi, nome_kpi, run_id, len(resultado),
                 json.dumps(colunas, default=str),
                 json.dumps(resultado, default=str)),
            )
        conn.commit()
    finally:
        conn.close()

    print(f"KPI {id_kpi} ({nome_kpi}): {len(resultado)} linhas gravadas em kpi_resultado")


def _validar_indicadores(**context):
    run_id = context["run_id"]
    dw = PostgresHook(postgres_conn_id=CONN_DW)

    rows = dw.get_records(
        "SELECT id_kpi, resultado FROM kpi_resultado WHERE run_id = %s",
        parameters=(run_id,),
    )
    kpis = {row[0]: json.loads(row[1]) if isinstance(row[1], str) else row[1] for row in rows}

    kpi5 = kpis.get(5)
    if kpi5:
        receita_kpi = float(kpi5[0]["receita_liquida"])
        soma_fato = float(dw.get_first("SELECT SUM(valor_liquido) FROM fato_vendas")[0])
        diff = abs(receita_kpi - soma_fato)
        print(f"KPI 5 receita_liquida={receita_kpi}, fato SUM={soma_fato}, diff={diff}")
        if diff > 0.01:
            raise ValueError(
                f"KPI 5: receita_liquida ({receita_kpi}) diverge de SUM(valor_liquido) ({soma_fato}), diff={diff}"
            )

    kpi7 = kpis.get(7)
    if kpi7:
        soma_pct = sum(float(r["pct_receita"]) for r in kpi7)
        print(f"KPI 7 soma pct_receita={soma_pct}")
        if not (99.9 <= soma_pct <= 100.1):
            raise ValueError(f"KPI 7: soma de pct_receita={soma_pct} fora do intervalo [99.9, 100.1]")

    kpi9 = kpis.get(9)
    if kpi9:
        soma_pedidos = sum(int(r["pedidos"]) for r in kpi9)
        total_fato = int(dw.get_first("SELECT COUNT(DISTINCT sales_order_id) FROM fato_vendas")[0])
        print(f"KPI 9 soma pedidos={soma_pedidos}, fato COUNT(DISTINCT)={total_fato}")
        if soma_pedidos != total_fato:
            raise ValueError(
                f"KPI 9: soma de pedidos ({soma_pedidos}) != COUNT(DISTINCT sales_order_id) ({total_fato})"
            )

    print("Validação dos indicadores OK.")


default_args = {
    "owner": "pedro",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="indicadores",
    description="Executa os 10 KPIs sobre o DW e grava os resultados em kpi_resultado.",
    start_date=datetime(2024, 1, 1),
    schedule=[DS_DW],
    catchup=False,
    max_active_runs=1,
    max_active_tasks=3,
    default_args=default_args,
    tags=["indicadores"],
    doc_md="""### DAG indicadores
Disparada pelo Dataset `DS_DW`. Executa os 10 KPIs em paralelo, grava cada
resultado em `kpi_resultado` e valida os KPIs 5, 7 e 9 contra a `fato_vendas`.""",
) as dag:

    kpi_tasks = []
    for i in range(1, 11):
        task = PythonOperator(
            task_id=f"kpi_{i:02d}",
            python_callable=_executar_kpi,
            op_kwargs={"id_kpi": i},
        )
        kpi_tasks.append(task)

    validar_indicadores = PythonOperator(
        task_id="validar_indicadores", python_callable=_validar_indicadores)

    kpi_tasks >> validar_indicadores
