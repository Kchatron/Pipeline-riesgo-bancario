-- Esquema estrella financiero — Sistema Bancario Peruano (SBS + BCRP)
-- Base de datos dedicada (riesgo_bancario), aislada de los metadatos de Airflow.
-- Idempotente y con migración aditiva en línea (sin DROP TABLE ni recreación).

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
    previous_warehouse_version_id TEXT NULL REFERENCES etl_carga_version(version_id) ON UPDATE RESTRICT ON DELETE RESTRICT,
    publication_base_version_id TEXT NULL CHECK (publication_base_version_id IS NULL OR publication_base_version_id ~ '^v-[0-9a-f]{64}$'),
    publication_base_manifest_sha256 CHAR(64) NULL CHECK (publication_base_manifest_sha256 IS NULL OR publication_base_manifest_sha256 ~ '^[0-9a-f]{64}$'),
    filas_sbs INTEGER NOT NULL CHECK (filas_sbs >= 0),
    filas_bcrp INTEGER NOT NULL CHECK (filas_bcrp >= 0),
    filas_totales INTEGER NOT NULL CHECK (filas_totales = filas_sbs + filas_bcrp),
    filas_insertadas INTEGER NOT NULL DEFAULT 0 CHECK (filas_insertadas >= 0),
    filas_actualizadas INTEGER NOT NULL DEFAULT 0 CHECK (filas_actualizadas >= 0),
    filas_sin_cambio INTEGER NOT NULL DEFAULT 0 CHECK (filas_sin_cambio >= 0),
    cargado_en TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_etl_carga_pub_base_par CHECK (
        (publication_base_version_id IS NULL) = (publication_base_manifest_sha256 IS NULL)
    ),
    CONSTRAINT chk_etl_carga_desglose CHECK (
        filas_insertadas + filas_actualizadas + filas_sin_cambio = filas_totales
    )
);

COMMENT ON TABLE etl_carga_version IS
    'Registro auditable de versiones inmutables (v-HASH): separa versión previa del warehouse y publication_base del paquete.';

-- Migración aditiva en línea para instalaciones creadas con el esquema inicial (sin recrear tablas).
ALTER TABLE etl_carga_version
    ADD COLUMN IF NOT EXISTS previous_warehouse_version_id TEXT NULL,
    ADD COLUMN IF NOT EXISTS publication_base_version_id TEXT NULL,
    ADD COLUMN IF NOT EXISTS publication_base_manifest_sha256 CHAR(64) NULL,
    ADD COLUMN IF NOT EXISTS filas_insertadas INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS filas_actualizadas INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS filas_sin_cambio INTEGER NOT NULL DEFAULT 0;

DO $$
BEGIN
    UPDATE etl_carga_version
    SET filas_insertadas = filas_totales
    WHERE filas_insertadas = 0
      AND filas_actualizadas = 0
      AND filas_sin_cambio = 0
      AND filas_totales > 0;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'public.etl_carga_version'::regclass
          AND conname = 'etl_carga_version_previous_warehouse_version_id_fkey'
    ) AND NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'public.etl_carga_version'::regclass
          AND conname = 'fk_etl_carga_prev_wh'
    ) THEN
        ALTER TABLE etl_carga_version
            ADD CONSTRAINT fk_etl_carga_prev_wh
            FOREIGN KEY (previous_warehouse_version_id)
            REFERENCES etl_carga_version(version_id)
            ON UPDATE RESTRICT ON DELETE RESTRICT;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'public.etl_carga_version'::regclass
          AND conname = 'chk_etl_carga_pub_base_ver'
    ) THEN
        ALTER TABLE etl_carga_version
            ADD CONSTRAINT chk_etl_carga_pub_base_ver
            CHECK (publication_base_version_id IS NULL OR publication_base_version_id ~ '^v-[0-9a-f]{64}$');
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'public.etl_carga_version'::regclass
          AND conname = 'chk_etl_carga_pub_base_sha'
    ) THEN
        ALTER TABLE etl_carga_version
            ADD CONSTRAINT chk_etl_carga_pub_base_sha
            CHECK (publication_base_manifest_sha256 IS NULL OR publication_base_manifest_sha256 ~ '^[0-9a-f]{64}$');
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'public.etl_carga_version'::regclass
          AND conname = 'chk_etl_carga_pub_base_par'
    ) THEN
        ALTER TABLE etl_carga_version
            ADD CONSTRAINT chk_etl_carga_pub_base_par
            CHECK ((publication_base_version_id IS NULL) = (publication_base_manifest_sha256 IS NULL));
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'public.etl_carga_version'::regclass
          AND conname = 'chk_etl_carga_desglose'
    ) THEN
        ALTER TABLE etl_carga_version
            ADD CONSTRAINT chk_etl_carga_desglose
            CHECK (
                filas_insertadas >= 0
                AND filas_actualizadas >= 0
                AND filas_sin_cambio >= 0
                AND filas_insertadas + filas_actualizadas + filas_sin_cambio = filas_totales
            );
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS etl_warehouse_estado (
    id BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
    current_version_id TEXT NOT NULL REFERENCES etl_carga_version(version_id) ON UPDATE RESTRICT ON DELETE RESTRICT,
    current_manifest_sha256 CHAR(64) NOT NULL CHECK (current_manifest_sha256 ~ '^[0-9a-f]{64}$'),
    actualizado_en TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE etl_warehouse_estado IS
    'Puntero único en SQL a la versión activa actual del Data Warehouse (homólogo a LATEST en disco).';

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM etl_warehouse_estado WHERE id = TRUE)
       AND EXISTS (SELECT 1 FROM etl_carga_version) THEN
        INSERT INTO etl_warehouse_estado (id, current_version_id, current_manifest_sha256, actualizado_en)
        SELECT TRUE, version_id, manifest_sha256, cargado_en
        FROM etl_carga_version
        ORDER BY carga_id DESC
        LIMIT 1;
    END IF;
END $$;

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
    'Tabla de hechos al grano (banco_id, fecha_id, indicador_id, tipo_credito_id); version_id identifica la versión que insertó o modificó valor.';

CREATE INDEX IF NOT EXISTS idx_fact_fecha_indicador
    ON fact_indicador_financiero (fecha_id, indicador_id);

CREATE INDEX IF NOT EXISTS idx_fact_banco_tipo_fecha
    ON fact_indicador_financiero (banco_id, tipo_credito_id, fecha_id);

CREATE INDEX IF NOT EXISTS idx_fact_version_id
    ON fact_indicador_financiero (version_id);
