CREATE TABLE IF NOT EXISTS kpi_resultado (
    id_resultado BIGSERIAL PRIMARY KEY,
    id_kpi       SMALLINT NOT NULL,
    nome_kpi     VARCHAR(100) NOT NULL,
    run_id       VARCHAR(250) NOT NULL,
    dt_execucao  TIMESTAMP NOT NULL DEFAULT now(),
    qtd_linhas   INTEGER NOT NULL,
    colunas      JSONB NOT NULL,
    resultado    JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_kpi_resultado_kpi_run
    ON kpi_resultado (id_kpi, run_id);
