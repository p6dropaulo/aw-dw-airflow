# Dicionário de dados do modelo multidimensional (versão compacta para o artigo)

Granularidade da fato: um item de pedido de venda. PK: chave primária; FK: chave estrangeira; NK: chave natural da origem; DD: dimensão degenerada.

| Tabela | Coluna | Tipo | Descrição |
|---|---|---|---|
| **fato_vendas** | sk_fato (PK) | BIGSERIAL | Chave substituta da linha |
| | sk_data (FK) | INTEGER | Data do pedido |
| | sk_produto (FK) | INTEGER | Produto vigente na data do pedido |
| | sk_cliente (FK) | INTEGER | Cliente vigente na data do pedido |
| | sk_territorio (FK) | INTEGER | Território vigente na data do pedido |
| | sk_vendedor (FK) | INTEGER | Vendedor vigente na data do pedido (0 = sem vendedor) |
| | sk_canal (FK) | SMALLINT | Canal de venda |
| | sales_order_id (DD) | INTEGER | Número do pedido |
| | sales_order_detail_id (DD) | INTEGER | Número do item no pedido |
| | quantidade | INTEGER | Unidades vendidas |
| | preco_unitario | NUMERIC(19,4) | Preço unitário |
| | desconto_pct | NUMERIC(5,4) | Desconto (fração; 0,10 = 10%) |
| | valor_bruto | NUMERIC(19,4) | Quantidade × preço unitário |
| | valor_desconto | NUMERIC(19,4) | Valor bruto × desconto |
| | valor_liquido | NUMERIC(19,4) | Valor bruto − valor do desconto |
| | frete_rateado | NUMERIC(19,4) | Frete do pedido rateado pelo item |
| | dt_modificacao, dt_carga | TIMESTAMP | Última modificação na origem; data da carga |
| **dim_data** | sk_data (PK) | INTEGER | Data no formato AAAAMMDD |
| | data | DATE | Data completa |
| | ano, trimestre, mes, dia | SMALLINT | Componentes da data |
| | nome_mes, nome_dia_semana | VARCHAR(15) | Nomes do mês e do dia da semana |
| | dia_semana | SMALLINT | 1 (segunda) a 7 (domingo) |
| **dim_canal** | sk_canal (PK) | SMALLINT | 1 = Online, 2 = Presencial |
| | canal | VARCHAR(20) | Nome do canal |
| | flag_online | BOOLEAN | Indicador de venda online |
| **dim_produto** | sk_produto (PK) | SERIAL | Chave substituta (uma por versão) |
| | id_produto_origem (NK) | INTEGER | ID do produto na origem |
| | nome_produto | VARCHAR(100) | Nome do produto |
| | numero_produto | VARCHAR(25) | Código do produto |
| | cor | VARCHAR(15) | Cor |
| | subcategoria, categoria | VARCHAR(50) | Subcategoria e categoria (desnormalizadas) |
| **dim_cliente** | sk_cliente (PK) | SERIAL | Chave substituta (uma por versão) |
| | id_cliente_origem (NK) | INTEGER | ID do cliente na origem |
| | nome_cliente | VARCHAR(200) | Nome da loja ou da pessoa |
| | tipo_cliente | VARCHAR(10) | Loja ou Pessoa |
| **dim_territorio** | sk_territorio (PK) | SERIAL | Chave substituta (uma por versão) |
| | id_territorio_origem (NK) | INTEGER | ID do território na origem |
| | regiao, grupo | VARCHAR(50) | Região e grupo geográfico |
| | pais | VARCHAR(10) | Código do país |
| **dim_vendedor** | sk_vendedor (PK) | SERIAL | Chave substituta (uma por versão) |
| | id_vendedor_origem (NK) | INTEGER | ID do vendedor na origem (0 = sem vendedor) |
| | nome_vendedor | VARCHAR(200) | Nome completo |
| | cota_vendas | NUMERIC(19,4) | Cota de vendas |
| **Produto, cliente, território e vendedor** | dt_inicio_vigencia, dt_fim_vigencia | TIMESTAMP | Início e fim da vigência da versão (9999-12-31 = vigente) |
| | flag_atual | BOOLEAN | Indica a versão vigente |

Observações: as dimensões de produto, cliente, território e vendedor usam SCD tipo 2 (uma linha por versão, com as três últimas colunas), e a chave natural só é única entre as versões vigentes. As tabelas de apoio (`etl_control`, `kpi_resultado`) e as do stage constam na versão completa do dicionário, no repositório.
