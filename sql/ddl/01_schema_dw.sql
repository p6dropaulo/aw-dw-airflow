CREATE TABLE IF NOT EXISTS etl_control (
    tabela_origem      VARCHAR(100) PRIMARY KEY,
    ultima_carga       TIMESTAMP NOT NULL DEFAULT '1900-01-01',
    ultima_execucao    TIMESTAMP,
    linhas_processadas INTEGER
);

INSERT INTO etl_control (tabela_origem)
VALUES ('Sales.SalesOrderDetail')
ON CONFLICT DO NOTHING;

INSERT INTO etl_control (tabela_origem)
VALUES ('Production.Product')
ON CONFLICT DO NOTHING;

INSERT INTO etl_control (tabela_origem)
VALUES ('Sales.Customer')
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS dim_data (
    sk_data          INTEGER PRIMARY KEY,
    data             DATE NOT NULL UNIQUE,
    ano              SMALLINT NOT NULL,
    trimestre        SMALLINT NOT NULL,
    mes              SMALLINT NOT NULL,
    nome_mes         VARCHAR(15) NOT NULL,
    dia              SMALLINT NOT NULL,
    dia_semana       SMALLINT NOT NULL,
    nome_dia_semana  VARCHAR(15) NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_produto (
    sk_produto             SERIAL PRIMARY KEY,
    id_produto_origem      INTEGER NOT NULL,
    nome_produto           VARCHAR(100) NOT NULL,
    numero_produto         VARCHAR(25),
    cor                    VARCHAR(15),
    subcategoria           VARCHAR(50) NOT NULL,
    categoria              VARCHAR(50) NOT NULL,
    dt_inicio_vigencia     TIMESTAMP NOT NULL DEFAULT '1900-01-01',
    dt_fim_vigencia        TIMESTAMP NOT NULL DEFAULT '9999-12-31',
    flag_atual             BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_produto_nk_atual
    ON dim_produto (id_produto_origem) WHERE flag_atual;

CREATE TABLE IF NOT EXISTS dim_cliente (
    sk_cliente             SERIAL PRIMARY KEY,
    id_cliente_origem      INTEGER NOT NULL,
    nome_cliente           VARCHAR(200) NOT NULL,
    tipo_cliente           VARCHAR(10) NOT NULL,
    dt_inicio_vigencia     TIMESTAMP NOT NULL DEFAULT '1900-01-01',
    dt_fim_vigencia        TIMESTAMP NOT NULL DEFAULT '9999-12-31',
    flag_atual             BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_cliente_nk_atual
    ON dim_cliente (id_cliente_origem) WHERE flag_atual;

CREATE TABLE IF NOT EXISTS dim_territorio (
    sk_territorio             SERIAL PRIMARY KEY,
    id_territorio_origem      INTEGER NOT NULL,
    regiao                    VARCHAR(50) NOT NULL,
    pais                      VARCHAR(10) NOT NULL,
    grupo                     VARCHAR(50) NOT NULL,
    dt_inicio_vigencia        TIMESTAMP NOT NULL DEFAULT '1900-01-01',
    dt_fim_vigencia           TIMESTAMP NOT NULL DEFAULT '9999-12-31',
    flag_atual                BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_territorio_nk_atual
    ON dim_territorio (id_territorio_origem) WHERE flag_atual;

CREATE TABLE IF NOT EXISTS dim_vendedor (
    sk_vendedor             SERIAL PRIMARY KEY,
    id_vendedor_origem      INTEGER NOT NULL,
    nome_vendedor           VARCHAR(200) NOT NULL,
    cota_vendas             NUMERIC(19,4),
    dt_inicio_vigencia      TIMESTAMP NOT NULL DEFAULT '1900-01-01',
    dt_fim_vigencia         TIMESTAMP NOT NULL DEFAULT '9999-12-31',
    flag_atual              BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_vendedor_nk_atual
    ON dim_vendedor (id_vendedor_origem) WHERE flag_atual;

CREATE TABLE IF NOT EXISTS dim_canal (
    sk_canal      SMALLINT PRIMARY KEY,
    canal         VARCHAR(20) NOT NULL UNIQUE,
    flag_online   BOOLEAN NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS fato_vendas (
    sk_fato                BIGSERIAL PRIMARY KEY,

    sk_data                INTEGER  NOT NULL REFERENCES dim_data(sk_data),
    sk_produto             INTEGER  NOT NULL REFERENCES dim_produto(sk_produto),
    sk_cliente             INTEGER  NOT NULL REFERENCES dim_cliente(sk_cliente),
    sk_territorio          INTEGER  NOT NULL REFERENCES dim_territorio(sk_territorio),
    sk_vendedor            INTEGER  NOT NULL REFERENCES dim_vendedor(sk_vendedor),
    sk_canal               SMALLINT NOT NULL REFERENCES dim_canal(sk_canal),

    sales_order_id         INTEGER NOT NULL,
    sales_order_detail_id  INTEGER NOT NULL,

    quantidade             INTEGER       NOT NULL,
    preco_unitario         NUMERIC(19,4) NOT NULL,
    desconto_pct           NUMERIC(5,4)  NOT NULL,
    valor_bruto            NUMERIC(19,4) NOT NULL,
    valor_desconto         NUMERIC(19,4) NOT NULL,
    valor_liquido          NUMERIC(19,4) NOT NULL,
    frete_rateado          NUMERIC(19,4) NOT NULL,

    dt_modificacao         TIMESTAMP NOT NULL,
    dt_carga               TIMESTAMP NOT NULL DEFAULT now(),

    CONSTRAINT uq_fato_vendas_nk UNIQUE (sales_order_id, sales_order_detail_id)
);

CREATE INDEX IF NOT EXISTS ix_fato_data      ON fato_vendas (sk_data);
CREATE INDEX IF NOT EXISTS ix_fato_produto   ON fato_vendas (sk_produto);
CREATE INDEX IF NOT EXISTS ix_fato_cliente   ON fato_vendas (sk_cliente);
CREATE INDEX IF NOT EXISTS ix_fato_territorio ON fato_vendas (sk_territorio);
CREATE INDEX IF NOT EXISTS ix_fato_vendedor  ON fato_vendas (sk_vendedor);
CREATE INDEX IF NOT EXISTS ix_fato_canal     ON fato_vendas (sk_canal);

INSERT INTO dim_canal (sk_canal, canal, flag_online) VALUES
    (1, 'Online', TRUE),
    (2, 'Presencial', FALSE)
ON CONFLICT DO NOTHING;

INSERT INTO dim_vendedor (id_vendedor_origem, nome_vendedor, cota_vendas)
VALUES (0, 'Sem vendedor', NULL)
ON CONFLICT DO NOTHING;

INSERT INTO dim_data
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INT,
    d::DATE,
    EXTRACT(YEAR    FROM d)::SMALLINT,
    EXTRACT(QUARTER FROM d)::SMALLINT,
    EXTRACT(MONTH   FROM d)::SMALLINT,
    (ARRAY['Janeiro','Fevereiro','Março','Abril','Maio','Junho','Julho',
           'Agosto','Setembro','Outubro','Novembro','Dezembro'])[EXTRACT(MONTH FROM d)::INT],
    EXTRACT(DAY     FROM d)::SMALLINT,
    EXTRACT(ISODOW  FROM d)::SMALLINT,
    (ARRAY['Segunda','Terça','Quarta','Quinta','Sexta','Sábado','Domingo'])[EXTRACT(ISODOW FROM d)::INT]
FROM generate_series('2010-01-01'::DATE, '2020-12-31'::DATE, '1 day') AS d
ON CONFLICT DO NOTHING;
