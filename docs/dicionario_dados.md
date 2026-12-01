# Dicionário de Dados: DW AdventureWorks

Versão completa. Cobre o modelo multidimensional (Star Schema), as tabelas de apoio do DW e o stage.

**Granularidade da fato:** uma linha por item de pedido de venda (`Sales.SalesOrderDetail`).

**Legenda:** **PK** chave primária · **FK** chave estrangeira · **NK** chave natural da origem · **DD** dimensão degenerada.

**Camadas e bancos**

| Camada | Banco | Conteúdo |
|---|---|---|
| Origem | SQL Server, `AdventureWorks2016` | OLTP |
| Stage | PostgreSQL, `stage_adventureworks` | Cópia da origem, sem transformação (seção 4) |
| DW | PostgreSQL, `adventureworks_dw` | Star Schema (seção 1) e tabelas de apoio (seção 3) |

---

## 1. Modelo multidimensional

### 1.1 fato_vendas

| Coluna | Tipo | Chave | Descrição | Origem |
|---|---|---|---|---|
| sk_fato | BIGSERIAL | PK | Chave substituta da linha | Gerada no DW |
| sk_data | INTEGER | FK | Data do pedido | `SalesOrderHeader.OrderDate` |
| sk_produto | INTEGER | FK | Versão do produto vigente na data do pedido | `SalesOrderDetail.ProductID` |
| sk_cliente | INTEGER | FK | Versão do cliente vigente na data do pedido | `SalesOrderHeader.CustomerID` |
| sk_territorio | INTEGER | FK | Versão do território vigente na data do pedido | `SalesOrderHeader.TerritoryID` |
| sk_vendedor | INTEGER | FK | Versão do vendedor vigente na data do pedido (id 0 = "Sem vendedor") | `SalesOrderHeader.SalesPersonID` |
| sk_canal | SMALLINT | FK | Canal (Online ou Presencial) | `SalesOrderHeader.OnlineOrderFlag` |
| sales_order_id | INTEGER | DD | Número do pedido | `SalesOrderDetail.SalesOrderID` |
| sales_order_detail_id | INTEGER | DD | Número do item no pedido | `SalesOrderDetail.SalesOrderDetailID` |
| quantidade | INTEGER | | Unidades vendidas | `OrderQty` |
| preco_unitario | NUMERIC(19,4) | | Preço unitário de venda | `UnitPrice` |
| desconto_pct | NUMERIC(5,4) | | Desconto como fração (0,10 = 10%) | `UnitPriceDiscount` |
| valor_bruto | NUMERIC(19,4) | | quantidade × preco_unitario | Calculada na transformação |
| valor_desconto | NUMERIC(19,4) | | valor_bruto × desconto_pct | Calculada na transformação |
| valor_liquido | NUMERIC(19,4) | | valor_bruto − valor_desconto | Calculada na transformação |
| frete_rateado | NUMERIC(19,4) | | Frete do pedido rateado pelo item: `Freight × LineTotal / SubTotal` (0 se `SubTotal` = 0) | Calculada na transformação |
| dt_modificacao | TIMESTAMP | | Maior `ModifiedDate` entre o cabeçalho e os itens do pedido | Calculada na transformação |
| dt_carga | TIMESTAMP | | Data e hora da última carga da linha no DW | `now()` |

- **Chave natural única:** `(sales_order_id, sales_order_detail_id)`, usada no upsert.
- Os cálculos monetários usam `Decimal` com arredondamento `ROUND_HALF_UP` em 4 casas.
- O frete é do pedido e a fato é por item, por isso é rateado. Para médias de frete por pedido (KPI 8), soma-se o frete rateado por pedido antes de calcular a média.

### 1.2 dim_data

| Coluna | Tipo | Chave | Descrição |
|---|---|---|---|
| sk_data | INTEGER | PK | Data no formato YYYYMMDD |
| data | DATE | UNIQUE | Data completa |
| ano | SMALLINT | | Ano |
| trimestre | SMALLINT | | Trimestre (1 a 4) |
| mes | SMALLINT | | Mês (1 a 12) |
| nome_mes | VARCHAR(15) | | Nome do mês |
| dia | SMALLINT | | Dia do mês |
| dia_semana | SMALLINT | | 1 = segunda ... 7 = domingo |
| nome_dia_semana | VARCHAR(15) | | Nome do dia da semana |

Carga estática no DDL (2010 a 2020, 4.018 linhas). Não passa por ETL.

### 1.3 dim_canal

| Coluna | Tipo | Chave | Descrição |
|---|---|---|---|
| sk_canal | SMALLINT | PK | 1 = Online, 2 = Presencial |
| canal | VARCHAR(20) | UNIQUE | Nome do canal |
| flag_online | BOOLEAN | UNIQUE | Derivado de `OnlineOrderFlag` |

Carga estática no DDL. Não passa por ETL.

### 1.4 Dimensões com histórico (SCD tipo 2)

As dimensões `dim_produto`, `dim_cliente`, `dim_territorio` e `dim_vendedor` guardam **uma linha por versão** do registro. Quando um atributo monitorado muda na origem, a versão atual é encerrada e uma nova é criada. A fato aponta para a versão vigente **na data do pedido**.

Colunas de controle de versão (iguais nas quatro dimensões):

| Coluna | Tipo | Descrição |
|---|---|---|
| dt_inicio_vigencia | TIMESTAMP | Início da vigência da versão. Padrão `1900-01-01` (primeira versão) |
| dt_fim_vigencia | TIMESTAMP | Fim da vigência. Padrão `9999-12-31` (versão ainda vigente) |
| flag_atual | BOOLEAN | TRUE na versão vigente, FALSE nas antigas. Padrão TRUE |

Regras:

- A chave natural (`id_*_origem`) **não é única na tabela**: pode se repetir entre versões. Ela é única apenas entre as versões atuais, por um índice único parcial (`ux_<tabela>_nk_atual`, onde `flag_atual` é TRUE).
- Uma versão nova só é criada se algum atributo monitorado mudou (comparação com `IS DISTINCT FROM`).
- A nova versão começa na data da **carga** (`now()`), e não na data real da alteração na origem.
- Como uma entidade pode ter várias linhas, os KPIs agrupam pela chave natural e exibem o nome da versão atual (`MAX(...) FILTER (WHERE flag_atual)`).

### 1.5 dim_produto

| Coluna | Tipo | Chave | Descrição | Origem |
|---|---|---|---|---|
| sk_produto | SERIAL | PK | Chave substituta (uma por versão) | Gerada no DW |
| id_produto_origem | INTEGER | NK | ID do produto | `Production.Product.ProductID` |
| nome_produto | VARCHAR(100) | | Nome do produto | `Product.Name` |
| numero_produto | VARCHAR(25) | | Código do produto | `Product.ProductNumber` |
| cor | VARCHAR(15) | | Cor | `Product.Color` |
| subcategoria | VARCHAR(50) | | Subcategoria ("Sem subcategoria" se nula) | `ProductSubcategory.Name` |
| categoria | VARCHAR(50) | | Categoria ("Sem categoria" se nula) | `ProductCategory.Name` |
| dt_inicio_vigencia, dt_fim_vigencia, flag_atual | | | Controle de versão (ver 1.4) | Gerados na carga |

Subcategoria e categoria são desnormalizadas na própria dimensão (star, e não snowflake). Atributos monitorados: nome, número, cor, subcategoria e categoria.

### 1.6 dim_cliente

| Coluna | Tipo | Chave | Descrição | Origem |
|---|---|---|---|---|
| sk_cliente | SERIAL | PK | Chave substituta (uma por versão) | Gerada no DW |
| id_cliente_origem | INTEGER | NK | ID do cliente | `Sales.Customer.CustomerID` |
| nome_cliente | VARCHAR(200) | | Nome da loja; se não houver, nome da pessoa; se não houver, "Cliente sem nome" | `Sales.Store.Name` ou `Person.Person` |
| tipo_cliente | VARCHAR(10) | | "Loja" (tem `StoreID`) ou "Pessoa" | Derivada na transformação |
| dt_inicio_vigencia, dt_fim_vigencia, flag_atual | | | Controle de versão (ver 1.4) | Gerados na carga |

O nome não é único: clientes diferentes podem ter o mesmo nome, por isso os KPIs agrupam pela chave natural.

### 1.7 dim_territorio

| Coluna | Tipo | Chave | Descrição | Origem |
|---|---|---|---|---|
| sk_territorio | SERIAL | PK | Chave substituta (uma por versão) | Gerada no DW |
| id_territorio_origem | INTEGER | NK | ID do território | `Sales.SalesTerritory.TerritoryID` |
| regiao | VARCHAR(50) | | Nome da região | `Name` |
| pais | VARCHAR(10) | | Código do país | `CountryRegionCode` |
| grupo | VARCHAR(50) | | Grupo geográfico | `Group` |
| dt_inicio_vigencia, dt_fim_vigencia, flag_atual | | | Controle de versão (ver 1.4) | Gerados na carga |

### 1.8 dim_vendedor

| Coluna | Tipo | Chave | Descrição | Origem |
|---|---|---|---|---|
| sk_vendedor | SERIAL | PK | Chave substituta (uma por versão) | Gerada no DW |
| id_vendedor_origem | INTEGER | NK | ID do vendedor. **0 = "Sem vendedor"** (pedidos online) | `Sales.SalesPerson.BusinessEntityID` |
| nome_vendedor | VARCHAR(200) | | Nome completo | `Person.Person` |
| cota_vendas | NUMERIC(19,4) | | Cota de vendas | `SalesPerson.SalesQuota` |
| dt_inicio_vigencia, dt_fim_vigencia, flag_atual | | | Controle de versão (ver 1.4) | Gerados na carga |

O registro de id 0 é inserido pelo DDL e não é alterado pela ETL.

### 1.9 Relacionamentos

| Fato | Dimensão | Cardinalidade |
|---|---|---|
| fato_vendas.sk_data | dim_data.sk_data | N:1 |
| fato_vendas.sk_produto | dim_produto.sk_produto | N:1 |
| fato_vendas.sk_cliente | dim_cliente.sk_cliente | N:1 |
| fato_vendas.sk_territorio | dim_territorio.sk_territorio | N:1 |
| fato_vendas.sk_vendedor | dim_vendedor.sk_vendedor | N:1 |
| fato_vendas.sk_canal | dim_canal.sk_canal | N:1 |

---

## 2. Quem carrega cada tabela do DW

| Tabela | Carregada por | Estratégia |
|---|---|---|
| dim_data, dim_canal | DDL (`01_schema_dw.sql`) | Carga estática |
| dim_produto, dim_cliente | DAG `carga_dw`, tasks `carga_dim_produto` e `carga_dim_cliente` | Incremental por watermark, com SCD2 |
| dim_territorio, dim_vendedor | DAG `carga_dw`, tasks `carga_dim_territorio` e `carga_dim_vendedor` | Leitura integral do stage a cada execução, com SCD2 (só gera versão se um atributo mudou) |
| fato_vendas | DAG `carga_dw`, task `carga_fato_vendas` | Incremental por watermark, upsert; `sincronizar_exclusoes` remove o que foi apagado na origem |
| etl_control | DAG `carga_dw`, task `atualizar_watermark` | UPDATE ao final da carga |
| kpi_resultado | DAG `indicadores`, tasks `kpi_01` a `kpi_10` | INSERT a cada execução |

---

## 3. Tabelas de apoio do DW (fora do Star Schema)

### 3.1 etl_control

Marca d'água da carga incremental. Três linhas, criadas pelo DDL (nenhum código da DAG faz INSERT).

| Coluna | Tipo | Chave | Descrição |
|---|---|---|---|
| tabela_origem | VARCHAR(100) | PK | Entidade controlada |
| ultima_carga | TIMESTAMP | | **Marca d'água:** maior `ModifiedDate` já visto na origem. Padrão `1900-01-01` |
| ultima_execucao | TIMESTAMP | | Data e hora da última execução (informativa) |
| linhas_processadas | INTEGER | | Linhas do último lote (informativa) |

| tabela_origem | O que controla |
|---|---|
| `Sales.SalesOrderDetail` | Pedidos inteiros (cabeçalho e itens) |
| `Production.Product` | Produtos (inclui subcategoria e categoria) |
| `Sales.Customer` | Clientes (inclui loja e pessoa) |

### 3.2 kpi_resultado

Resultado dos 10 indicadores a cada execução da DAG `indicadores`.

| Coluna | Tipo | Chave | Descrição |
|---|---|---|---|
| id_resultado | BIGSERIAL | PK | Identificador |
| id_kpi | SMALLINT | | Número do indicador (1 a 10) |
| nome_kpi | VARCHAR(100) | | Nome do indicador |
| run_id | VARCHAR(250) | | Execução do Airflow que gerou o resultado |
| dt_execucao | TIMESTAMP | | Data e hora da gravação. Padrão `now()` |
| qtd_linhas | INTEGER | | Quantidade de linhas do resultado |
| colunas | JSONB | | Nomes das colunas do resultado |
| resultado | JSONB | | Linhas do resultado (lista de objetos) |

Índice em `(id_kpi, run_id)`.

---

## 4. Stage (banco `stage_adventureworks`)

O stage é uma **cópia da origem, sem transformação**: sem views, funções, colunas calculadas nem regras de negócio. É truncado a cada extração e guarda só o lote da execução atual. Os nomes das colunas ficam em minúsculas, os valores são iguais aos da origem, e a única renomeação é `Group` → `group_name` (palavra reservada). Todas as tabelas de cópia têm também `dt_extracao TIMESTAMP DEFAULT now()`.

### 4.1 Tabelas de cópia

| Tabela | Colunas (tipo) | Origem | Extração |
|---|---|---|---|
| product | productid (INT), name (VARCHAR 100), productnumber (VARCHAR 25), color (VARCHAR 15), productsubcategoryid (INT), modifieddate (TIMESTAMP) | `Production.Product` | Incremental |
| product_subcategory | productsubcategoryid (INT), productcategoryid (INT), name (VARCHAR 50), modifieddate (TIMESTAMP) | `Production.ProductSubcategory` | Integral |
| product_category | productcategoryid (INT), name (VARCHAR 50), modifieddate (TIMESTAMP) | `Production.ProductCategory` | Integral |
| customer | customerid (INT), personid (INT), storeid (INT), modifieddate (TIMESTAMP) | `Sales.Customer` | Incremental |
| store | businessentityid (INT), name (VARCHAR 100), modifieddate (TIMESTAMP) | `Sales.Store` | Integral |
| person | businessentityid (INT), firstname, middlename, lastname (VARCHAR 50), modifieddate (TIMESTAMP) | `Person.Person` | Integral |
| sales_territory | territoryid (INT), name (VARCHAR 50), countryregioncode (VARCHAR 10), group_name (VARCHAR 50), modifieddate (TIMESTAMP) | `Sales.SalesTerritory` | Integral |
| sales_person | businessentityid (INT), salesquota (NUMERIC 19,4), modifieddate (TIMESTAMP) | `Sales.SalesPerson` | Integral |
| sales_order_header | salesorderid (INT), orderdate (TIMESTAMP), customerid (INT), territoryid (INT), salespersonid (INT, nulo), onlineorderflag (BOOLEAN), subtotal (NUMERIC 19,4), freight (NUMERIC 19,4), modifieddate (TIMESTAMP) | `Sales.SalesOrderHeader` | Incremental (pedidos alterados) |
| sales_order_detail | salesorderdetailid (INT), salesorderid (INT), productid (INT), orderqty (INT), unitprice (NUMERIC 19,4), unitpricediscount (NUMERIC 19,4), linetotal (NUMERIC 38,6), modifieddate (TIMESTAMP) | `Sales.SalesOrderDetail` | Incremental (todos os itens dos pedidos alterados) |
| sales_order_key | salesorderid (INT), salesorderdetailid (INT) | `Sales.SalesOrderDetail` | Integral (todas as chaves, para detectar exclusões) |

Extração **incremental** significa: só registros cujo maior `ModifiedDate` relevante é maior ou igual à marca d'água em `etl_control`. Para produto, considera-se Product, ProductSubcategory e ProductCategory. Para cliente, Customer, Store e Person. Para pedidos, o cabeçalho e o item mais recente do pedido. Esse maior valor é usado só como filtro e para calcular a nova marca, e **não é gravado no stage**.

### 4.2 Tabelas de controle do pipeline

**stage_status** (uma linha, `id = 1`). Controla a concorrência entre a extração e a carga.

| Coluna | Tipo | Descrição |
|---|---|---|
| id | SMALLINT, PK | Sempre 1 (restrição `CHECK`) |
| estado | VARCHAR(20) | `LIVRE`, `EXTRAINDO`, `PRONTO` ou `CARREGANDO` |
| dt_estado | TIMESTAMP | Quando o estado mudou |

| Estado | Significado |
|---|---|
| LIVRE | Stage vazio ou já carregado; a extração pode começar |
| EXTRAINDO | Extração em andamento; a carga não pode ler |
| PRONTO | Lote extraído, aguardando a carga |
| CARREGANDO | Carga lendo o stage; a extração não pode truncar |

**controle_lote**. Leva a marca d'água de uma DAG para a outra (o XCom do Airflow não atravessa DAGs).

| Coluna | Tipo | Descrição |
|---|---|---|
| entidade | VARCHAR(100), PK | `Production.Product`, `Sales.Customer` ou `Sales.SalesOrderDetail` |
| max_mod | TIMESTAMP | Maior `ModifiedDate` do lote extraído (nulo se o lote veio vazio) |
| linhas | INTEGER | Linhas do lote |
| dt_extracao | TIMESTAMP | Quando o lote foi registrado |

A tabela `etl_control` do DW só é atualizada pela DAG `carga_dw`, depois que a carga termina com sucesso.
