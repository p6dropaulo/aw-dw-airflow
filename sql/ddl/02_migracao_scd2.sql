ALTER TABLE dim_produto ADD COLUMN IF NOT EXISTS dt_inicio_vigencia TIMESTAMP NOT NULL DEFAULT '1900-01-01';
ALTER TABLE dim_produto ADD COLUMN IF NOT EXISTS dt_fim_vigencia TIMESTAMP NOT NULL DEFAULT '9999-12-31';
ALTER TABLE dim_produto ADD COLUMN IF NOT EXISTS flag_atual BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE dim_produto DROP CONSTRAINT IF EXISTS dim_produto_id_produto_origem_key;
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_produto_nk_atual
    ON dim_produto (id_produto_origem) WHERE flag_atual;

ALTER TABLE dim_cliente ADD COLUMN IF NOT EXISTS dt_inicio_vigencia TIMESTAMP NOT NULL DEFAULT '1900-01-01';
ALTER TABLE dim_cliente ADD COLUMN IF NOT EXISTS dt_fim_vigencia TIMESTAMP NOT NULL DEFAULT '9999-12-31';
ALTER TABLE dim_cliente ADD COLUMN IF NOT EXISTS flag_atual BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE dim_cliente DROP CONSTRAINT IF EXISTS dim_cliente_id_cliente_origem_key;
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_cliente_nk_atual
    ON dim_cliente (id_cliente_origem) WHERE flag_atual;

ALTER TABLE dim_territorio ADD COLUMN IF NOT EXISTS dt_inicio_vigencia TIMESTAMP NOT NULL DEFAULT '1900-01-01';
ALTER TABLE dim_territorio ADD COLUMN IF NOT EXISTS dt_fim_vigencia TIMESTAMP NOT NULL DEFAULT '9999-12-31';
ALTER TABLE dim_territorio ADD COLUMN IF NOT EXISTS flag_atual BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE dim_territorio DROP CONSTRAINT IF EXISTS dim_territorio_id_territorio_origem_key;
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_territorio_nk_atual
    ON dim_territorio (id_territorio_origem) WHERE flag_atual;

ALTER TABLE dim_vendedor ADD COLUMN IF NOT EXISTS dt_inicio_vigencia TIMESTAMP NOT NULL DEFAULT '1900-01-01';
ALTER TABLE dim_vendedor ADD COLUMN IF NOT EXISTS dt_fim_vigencia TIMESTAMP NOT NULL DEFAULT '9999-12-31';
ALTER TABLE dim_vendedor ADD COLUMN IF NOT EXISTS flag_atual BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE dim_vendedor DROP CONSTRAINT IF EXISTS dim_vendedor_id_vendedor_origem_key;
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_vendedor_nk_atual
    ON dim_vendedor (id_vendedor_origem) WHERE flag_atual;

INSERT INTO etl_control (tabela_origem)
VALUES ('Production.Product')
ON CONFLICT DO NOTHING;

INSERT INTO etl_control (tabela_origem)
VALUES ('Sales.Customer')
ON CONFLICT DO NOTHING;

DROP TABLE IF EXISTS public.stg_vendas;
