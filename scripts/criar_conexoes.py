from airflow.models import Connection
from airflow.utils.session import create_session


def segredo(nome):
    with open(f"/run/secrets/{nome}", encoding="utf-8-sig") as f:
        return f.read().strip()


senha_dw = segredo("dw_password")

conexoes = [
    Connection(conn_id="aw_source", conn_type="mssql", host="sqlserver_oltp", port=1433,
               login="sa", password=segredo("mssql_sa_password"), schema="AdventureWorks2016"),
    Connection(conn_id="aw_stage", conn_type="postgres", host="postgres_dw", port=5432,
               login="admin_dw", password=senha_dw, schema="stage_adventureworks"),
    Connection(conn_id="aw_dw", conn_type="postgres", host="postgres_dw", port=5432,
               login="admin_dw", password=senha_dw, schema="adventureworks_dw"),
]

with create_session() as session:
    for conn in conexoes:
        session.query(Connection).filter(Connection.conn_id == conn.conn_id).delete()
        session.add(conn)
        print(f"Connection '{conn.conn_id}' registrada.")
