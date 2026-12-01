# Data Warehouse AdventureWorks com Apache Airflow

ETL incremental do AdventureWorks (SQL Server) para um Data Warehouse em Star Schema (PostgreSQL), orquestrado pelo Apache Airflow.

## Arquitetura

- **Origem (OLTP):** SQL Server 2016 (compatibilidade 130), banco AdventureWorks2016
- **Stage:** PostgreSQL 15, banco `stage_adventureworks` na mesma instância do container do DW (`postgres_dw`), contendo apenas cópia da origem (sem transformação, sem views, sem regras de negócio)
- **Destino (DW):** PostgreSQL 15
- **Orquestração:** Apache Airflow 2.10.5 (LocalExecutor)
- **Modelo:** Star Schema com 1 fato (`fato_vendas`) e 6 dimensões
- **Granularidade da fato:** 1 linha por item de pedido de venda
- **Camadas:** Origem (SQL Server) -> Stage (cópia da origem) -> Transformação em Python (Airflow) -> DW (Star Schema)
- **3 DAGs** ligadas por Datasets do Airflow: `extracao_stage` → `carga_dw` → `indicadores`
- **Credenciais:** armazenadas nas Connections do Airflow (`aw_source`, `aw_stage`, `aw_dw`), criadas automaticamente no init a partir de Docker secrets; o `.env` contém apenas `AIRFLOW_DB_PASSWORD`; a chave Fernet criptografa as connections no banco de metadados

## Estrutura

```text
dags/                       DAGs do Airflow
  dag_extracao_stage.py     Extração: origem -> stage
  dag_carga_dw.py           Carga: stage -> DW (Star Schema)
  dag_indicadores.py        Indicadores: 10 KPIs sobre o DW
  aw_etl/                   Código compartilhado entre as DAGs
    __init__.py
    util.py                 Constantes, helpers, controle do stage
    transformacoes.py       Funções puras de transformação (pandas)
    scd2.py                 Carga SCD tipo 2 das dimensões
scripts/
  criar_conexoes.py         Registra as 3 Connections do Airflow a partir dos secrets
sql/ddl/                    Scripts de criação do DW
  01_schema_dw.sql          Star Schema
  02_migracao_scd2.sql      Migração SCD2
  03_kpi_resultado.sql      Tabela de resultados dos KPIs (apoio, fora do Star Schema)
sql/stage/                  Scripts do banco stage
  00_create_database.sql    Criação do banco stage_adventureworks
  01_schema_stage.sql       Tabelas de cópia da origem + controle da ETL
sql/kpis/                   SQL dos 10 indicadores (kpi_01.sql a kpi_10.sql)
docs/                       Diagrama, dicionário de dados e resultados
secrets/                    Docker secrets (não versionado)
backup/                     Coloque aqui o AdventureWorks2016.bak (não versionado)
```

## Como executar

0. Crie um arquivo `.env` na raiz do projeto (não versionado) com a variável abaixo (sem `@`, `:` e `/`):

   ```text
   AIRFLOW_DB_PASSWORD=<SENHA_AIRFLOW_DB>
   ```

1. Crie a pasta `secrets/` e os 4 arquivos de secret (sem nova linha ao final):

   ```powershell
   New-Item -ItemType Directory -Force -Path secrets
   Set-Content -NoNewline -Encoding ascii -Path secrets\mssql_sa_password.txt -Value '<SENHA_SA>'
   Set-Content -NoNewline -Encoding ascii -Path secrets\dw_password.txt -Value '<SENHA_DW>'
   Set-Content -NoNewline -Encoding ascii -Path secrets\airflow_admin_password.txt -Value '<SENHA_ADMIN>'
   ```

   Para a chave Fernet:

   ```powershell
   docker run --rm python:3.11-slim sh -c "pip -q install cryptography && python -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode(), end=\"\")'" | Set-Content -NoNewline -Encoding ascii -Path secrets\fernet_key.txt
   ```

2. Coloque o `AdventureWorks2016.bak` na pasta `backup/`.

3. Suba o ambiente:

   ```bash
   docker compose up -d --build
   ```

4. Restaure o banco de origem (a senha é lida do secret dentro do container):

   ```bash
   docker exec -it sqlserver_oltp sh -c '/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$(cat /run/secrets/mssql_sa_password)" -C -Q "RESTORE DATABASE AdventureWorks2016 FROM DISK='\''/var/opt/mssql/backup/AdventureWorks2016.bak'\'' WITH MOVE '\''AdventureWorks2016_Data'\'' TO '\''/var/opt/mssql/data/AdventureWorks2016.mdf'\'', MOVE '\''AdventureWorks2016_Log'\'' TO '\''/var/opt/mssql/data/AdventureWorks2016_log.ldf'\''"'
   ```

5. DW: em volume já existente, execute os scripts de migração e KPI (na primeira subida rodam sozinhos):

   ```bash
   docker exec -it postgres_dw sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /docker-entrypoint-initdb.d/02_migracao_scd2.sql'
   docker exec -it postgres_dw sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /docker-entrypoint-initdb.d/03_kpi_resultado.sql'
   ```

6. Crie o banco e as tabelas do stage (necessário mesmo em volume já existente, pois os scripts de init só rodam na primeira subida):

   ```bash
   docker exec -it postgres_dw sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /scripts/stage/00_create_database.sql'
   docker exec -it postgres_dw sh -c 'psql -U "$POSTGRES_USER" -d stage_adventureworks -f /scripts/stage/01_schema_stage.sql'
   ```

7. Acesse o Airflow em [http://localhost:8081](http://localhost:8081) com o usuário `admin` e a senha gravada em `secrets/airflow_admin_password.txt`. As 3 Connections (`aw_source`, `aw_stage`, `aw_dw`) aparecem em **Admin > Connections**. Ative as 3 DAGs e dispare `extracao_stage`; `carga_dw` e `indicadores` iniciam sozinhas via Datasets.

## Pipeline

### extracao_stage (`@daily`)

```text
verificar_conexoes >> reservar_stage >> [extrair_stage_referencias, extrair_stage_produto,
                                         extrair_stage_cliente, extrair_stage_vendas]
                                     >> registrar_lote
```

### carga_dw (Dataset: `DS_STAGE`)

```text
reservar_lote >> [carga_dim_produto, carga_dim_cliente, carga_dim_territorio, carga_dim_vendedor]
              >> carga_fato_vendas >> sincronizar_exclusoes >> atualizar_watermark
              >> validar_carga >> liberar_stage
```

### indicadores (Dataset: `DS_DW`)

```text
[kpi_01, kpi_02, ..., kpi_10] >> validar_indicadores
```

As DAGs são ligadas por **Datasets do Airflow**: `extracao_stage` emite `DS_STAGE` ao concluir o lote; `carga_dw` consome `DS_STAGE` e, ao final, emite `DS_DW`; `indicadores` consome `DS_DW`.

## ETL incremental

- A extração da origem para o stage é uma cópia sem transformação, gravada em banco PostgreSQL separado (`stage_adventureworks`).
- Produto, cliente e pedidos são extraídos por watermark em `etl_control` (filtro `>=`, cargas idempotentes); tabelas de referência pequenas (subcategoria, categoria, loja, pessoa, território, vendedor) são copiadas integralmente.
- Pedidos alterados são extraídos inteiros (cabeçalho + todos os itens do pedido), pois o cálculo do frete rateado depende do SubTotal do cabeçalho.
- A transformação (junções, cálculo de valor bruto, desconto, líquido e frete rateado, regras de negócio) é feita em Python (pandas) a partir do stage.
- As dimensões produto, cliente, território e vendedor possuem histórico SCD tipo 2 (`dt_inicio_vigencia`, `dt_fim_vigencia`, `flag_atual`); a fato é ligada à versão da dimensão vigente na data do pedido.
- `sincronizar_exclusoes` remove da fato as linhas que foram apagadas na origem, comparando as chaves completas.
- A marca d'água (`etl_control.ultima_carga`) só avança depois que toda a carga termina com sucesso.
- O stage é truncado a cada extração, contendo apenas o lote da execução atual.
- `validar_carga` reconcilia contagem e soma do valor líquido entre origem e DW.
- **Controle de concorrência do stage** pela tabela `stage_status` (estados `LIVRE`, `EXTRAINDO`, `PRONTO`, `CARREGANDO`): a extração só trunca o stage quando nenhuma carga está lendo.
- `controle_lote` carrega a marca d'água entre as DAGs (XCom não atravessa DAGs); a `etl_control` só é atualizada pela `carga_dw`, após o sucesso.
- Em falha da carga, o lote volta a `PRONTO`, e a próxima extração o refaz.
- A DAG `indicadores` grava os 10 resultados em `kpi_resultado` e valida os KPIs 5, 7 e 9 contra a `fato_vendas`.

## Indicadores

Os SQLs estão em `sql/kpis/` (`kpi_01.sql` a `kpi_10.sql`):

1. Faturamento bruto por período e região
2. Ticket médio por cliente
3. Desconto médio percentual por categoria
4. Quantidade vendida por categoria e subcategoria
5. Receita líquida total
6. Desempenho de vendas por vendedor
7. Proporção de vendas por canal (Online x Presencial)
8. Frete médio por região
9. Pedidos distintos por mês
10. Top 10 produtos mais vendidos

Para executar todos (PowerShell):

```powershell
Get-ChildItem sql\kpis\kpi_*.sql | ForEach-Object {
    Get-Content $_.FullName -Raw | docker exec -i postgres_dw sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
}
```

## Operação

### Destravar o stage manualmente

Se uma execução for interrompida à força (kill do container, etc.), o stage pode ficar travado em `EXTRAINDO` ou `CARREGANDO`. Para destravar:

```bash
docker exec -it postgres_dw sh -c 'psql -U "$POSTGRES_USER" -d stage_adventureworks -c "UPDATE stage_status SET estado = '\''LIVRE'\'', dt_estado = now();"'
```

### Reprocessar uma carga que falhou

1. Na interface do Airflow, limpe a task `reservar_lote` e as tasks seguintes da DAG `carga_dw` (Clear).
2. O callback de falha já devolveu o lote para `PRONTO`, então a carga será retentada automaticamente.
3. Se necessário, dispare `extracao_stage` novamente para reextrair o lote.
