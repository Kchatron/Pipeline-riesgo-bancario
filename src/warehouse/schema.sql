-- Esquema estrella financiero — Sistema Bancario Peruano (SBS + BCRP)
-- Base de datos dedicada (riesgo_bancario), aislada de los metadatos de Airflow.
-- Idempotente: puede ejecutarse repetidamente sin alterar datos existentes.

CREATE TABLE IF NOT EXISTS dim_banco (
    banco_id TEXT PRIMARY KEY,
    nombre_banco TEXT NOT NULL UNIQUE,
    es_agregado_sistema BOOLEAN NOT NULL DEFAULT FALSE,
    es_macro BOOLEAN NOT NULL DEFAULT FALSE,
    CHECK (NOT (es_agregado_sistema AND es_macro))
);

COMMENT ON TABLE dim_banco IS
    'Entidades bancarias del MVP, agregado Total Banca Múltiple y miembro explícito Macro para series BCRP.';

CREATE TABLE IF NOT EXISTS dim_fecha (
    fecha_id CHAR(7) PRIMARY KEY CHECK (fecha_id ~ '^[0-9]{4}-(0[1-9]|1[0-2])$'),
    fecha DATE NOT NULL UNIQUE,
    anio SMALLINT NOT NULL CHECK (anio BETWEEN 2000 AND 2100),
    trimestre SMALLINT NOT NULL CHECK (trimestre BETWEEN 1 AND 4),
    mes SMALLINT NOT NULL CHECK (mes BETWEEN 1 AND 12),
    CHECK (EXTRACT(YEAR FROM fecha) = anio AND EXTRACT(MONTH FROM fecha) = mes)
);

COMMENT ON TABLE dim_fecha IS
    'Dimensión calendario mensual (fecha representa el primer día del mes YYYY-MM-01).';

CREATE TABLE IF NOT EXISTS dim_indicador (
    indicador_id TEXT PRIMARY KEY,
    nombre_indicador TEXT NOT NULL,
    unidad TEXT NOT NULL,
    fuente TEXT NOT NULL CHECK (fuente IN ('SBS', 'BCRP'))
);

COMMENT ON TABLE dim_indicador IS
    'Catálogo de indicadores financieros SBS y macroeconómicos BCRP.';

CREATE TABLE IF NOT EXISTS dim_tipo_credito (
    tipo_credito_id TEXT PRIMARY KEY,
    nombre_tipo_credito TEXT NOT NULL UNIQUE,
    es_macro BOOLEAN NOT NULL DEFAULT FALSE
);

COMMENT ON TABLE dim_tipo_credito IS
    'Segmentos crediticios (Consumo, Hipotecario) y miembro explícito Macro para indicadores nacionales.';

CREATE TABLE IF NOT EXISTS etl_carga_version (
    carga_id BIGSERIAL PRIMARY KEY,
    version_id TEXT NOT NULL UNIQUE CHECK (version_id ~ '^v-[0-9a-f]{64}$'),
    manifest_sha256 CHAR(64) NOT NULL CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'),
    filas_sbs INTEGER NOT NULL CHECK (filas_sbs >= 0),
    filas_bcrp INTEGER NOT NULL CHECK (filas_bcrp >= 0),
    filas_totales INTEGER NOT NULL CHECK (filas_totales = filas_sbs + filas_bcrp),
    cargado_en TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE etl_carga_version IS
    'Registro auditable de versiones inmutables publicadas (v-HASH) cargadas al Data Warehouse.';

CREATE TABLE IF NOT EXISTS fact_indicador_financiero (
    fact_id BIGSERIAL PRIMARY KEY,
    banco_id TEXT NOT NULL REFERENCES dim_banco(banco_id) ON UPDATE RESTRICT ON DELETE RESTRICT,
    fecha_id CHAR(7) NOT NULL REFERENCES dim_fecha(fecha_id) ON UPDATE RESTRICT ON DELETE RESTRICT,
    indicador_id TEXT NOT NULL REFERENCES dim_indicador(indicador_id) ON UPDATE RESTRICT ON DELETE RESTRICT,
    tipo_credito_id TEXT NOT NULL REFERENCES dim_tipo_credito(tipo_credito_id) ON UPDATE RESTRICT ON DELETE RESTRICT,
    valor NUMERIC(18, 6) NOT NULL,
    version_id TEXT NOT NULL REFERENCES etl_carga_version(version_id) ON UPDATE RESTRICT ON DELETE RESTRICT,
    actualizado_en TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_fact_indicador_grano UNIQUE (banco_id, fecha_id, indicador_id, tipo_credito_id)
);

COMMENT ON TABLE fact_indicador_financiero IS
    'Tabla de hechos al grano (banco_id, fecha_id, indicador_id, tipo_credito_id) con unicidad garantizada.';

CREATE INDEX IF NOT EXISTS idx_fact_fecha_indicador
    ON fact_indicador_financiero (fecha_id, indicador_id);

CREATE INDEX IF NOT EXISTS idx_fact_banco_tipo_fecha
    ON fact_indicador_financiero (banco_id, tipo_credito_id, fecha_id);

CREATE INDEX IF NOT EXISTS idx_fact_version_id
    ON fact_indicador_financiero (version_id);
