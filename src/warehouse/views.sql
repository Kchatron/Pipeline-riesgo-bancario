-- Vistas analíticas de Nivel 1 y Nivel 2 sobre el esquema estrella financiero.
-- Solo CREATE OR REPLACE VIEW (sin DROP VIEW).
-- Garantía anti-fan-out: vw_macro_mensual tiene exactamente 1 fila por fecha_id,
-- por lo que el JOIN por fecha_id con los paneles bancarios es estrictamente N:1.

CREATE OR REPLACE VIEW vw_macro_mensual AS
WITH base_macro AS (
    SELECT
        f.fecha_id,
        d.fecha,
        d.anio,
        d.trimestre,
        d.mes,
        MAX(f.valor) FILTER (WHERE f.indicador_id = 'tasa_referencia') AS tasa_referencia,
        MAX(f.valor) FILTER (WHERE f.indicador_id = 'tipo_cambio') AS tipo_cambio,
        MAX(f.valor) FILTER (WHERE f.indicador_id = 'inflacion') AS inflacion
    FROM fact_indicador_financiero f
    JOIN dim_fecha d ON d.fecha_id = f.fecha_id
    JOIN dim_banco b ON b.banco_id = f.banco_id
    JOIN dim_tipo_credito tc ON tc.tipo_credito_id = f.tipo_credito_id
    JOIN dim_indicador i ON i.indicador_id = f.indicador_id
    WHERE b.es_macro = TRUE
      AND tc.es_macro = TRUE
      AND i.fuente = 'BCRP'
    GROUP BY f.fecha_id, d.fecha, d.anio, d.trimestre, d.mes
)
SELECT
    curr.fecha_id,
    curr.fecha,
    curr.anio,
    curr.trimestre,
    curr.mes,
    curr.tasa_referencia,
    curr.tipo_cambio,
    curr.inflacion,
    prev.tasa_referencia AS tasa_referencia_lag1,
    prev.tipo_cambio AS tipo_cambio_lag1,
    prev.inflacion AS inflacion_lag1,
    (curr.tasa_referencia - prev.tasa_referencia) AS delta_tasa_referencia,
    (curr.tipo_cambio - prev.tipo_cambio) AS delta_tipo_cambio,
    (curr.inflacion - prev.inflacion) AS delta_inflacion,
    (prev.tasa_referencia - prev2.tasa_referencia) AS delta_tasa_referencia_lag1,
    (prev.tipo_cambio - prev2.tipo_cambio) AS delta_tipo_cambio_lag1,
    (prev.inflacion - prev2.inflacion) AS delta_inflacion_lag1
FROM base_macro curr
LEFT JOIN base_macro prev
    ON prev.fecha = (curr.fecha - INTERVAL '1 month')::date
LEFT JOIN base_macro prev2
    ON prev2.fecha = (curr.fecha - INTERVAL '2 months')::date;

COMMENT ON VIEW vw_macro_mensual IS
    'Series macroeconómicas BCRP pivoteadas al grano único fecha_id (36 meses en ventana 2023-2025). Rezagos y primeras diferencias calculados por calendario exacto (fecha - 1 month).';

CREATE OR REPLACE VIEW vw_panel_bancario_mensual AS
WITH base_bancaria AS (
    SELECT
        f.fecha_id,
        d.fecha,
        d.anio,
        d.trimestre,
        d.mes,
        f.banco_id,
        b.nombre_banco,
        b.es_agregado_sistema,
        f.tipo_credito_id,
        MAX(f.valor) FILTER (WHERE f.indicador_id = 'Morosidad') AS morosidad,
        MAX(f.valor) FILTER (WHERE f.indicador_id = 'Créditos Directos Totales') AS creditos_directos,
        MAX(f.valor) FILTER (WHERE f.indicador_id = 'Tasa Activa MN') AS tasa_activa_mn
    FROM fact_indicador_financiero f
    JOIN dim_fecha d ON d.fecha_id = f.fecha_id
    JOIN dim_banco b ON b.banco_id = f.banco_id
    JOIN dim_tipo_credito tc ON tc.tipo_credito_id = f.tipo_credito_id
    JOIN dim_indicador i ON i.indicador_id = f.indicador_id
    WHERE b.es_macro = FALSE
      AND tc.es_macro = FALSE
      AND i.fuente = 'SBS'
    GROUP BY
        f.fecha_id,
        d.fecha,
        d.anio,
        d.trimestre,
        d.mes,
        f.banco_id,
        b.nombre_banco,
        b.es_agregado_sistema,
        f.tipo_credito_id
)
SELECT
    curr.fecha_id,
    curr.fecha,
    curr.anio,
    curr.trimestre,
    curr.mes,
    curr.banco_id,
    curr.nombre_banco,
    curr.es_agregado_sistema,
    curr.tipo_credito_id,
    curr.morosidad,
    curr.creditos_directos,
    curr.tasa_activa_mn,
    (curr.morosidad - prev.morosidad) AS delta_morosidad
FROM base_bancaria curr
LEFT JOIN base_bancaria prev
    ON prev.banco_id = curr.banco_id
   AND prev.tipo_credito_id = curr.tipo_credito_id
   AND prev.fecha = (curr.fecha - INTERVAL '1 month')::date;

COMMENT ON VIEW vw_panel_bancario_mensual IS
    'Panel mensual SBS al grano (fecha_id, banco_id, tipo_credito_id) con los 5 bancos MVP y Total Banca Múltiple (432 filas en 2023-2025). Nota metodológica: tasa_activa_mn proviene de una ventana móvil de 30 días de la SBS (asimetría temporal respecto a cierres de fin de mes de Morosidad y Créditos Directos).';

CREATE OR REPLACE VIEW vw_panel_5_bancos_mensual AS
SELECT
    fecha_id,
    fecha,
    anio,
    trimestre,
    mes,
    banco_id,
    nombre_banco,
    tipo_credito_id,
    morosidad,
    creditos_directos,
    tasa_activa_mn,
    delta_morosidad
FROM vw_panel_bancario_mensual
WHERE es_agregado_sistema = FALSE;

COMMENT ON VIEW vw_panel_5_bancos_mensual IS
    'Subconjunto exclusivo de los 5 bancos individuales MVP (BCP, BBVA, Interbank, Scotiabank, Mibanco), excluyendo Total Banca Múltiple y Macro (360 filas en 2023-2025).';

CREATE OR REPLACE VIEW vw_panel_bancario_macro_mensual AS
SELECT
    p.fecha_id,
    p.fecha,
    p.anio,
    p.trimestre,
    p.mes,
    p.banco_id,
    p.nombre_banco,
    p.es_agregado_sistema,
    p.tipo_credito_id,
    p.morosidad,
    p.creditos_directos,
    p.tasa_activa_mn,
    p.delta_morosidad,
    m.tasa_referencia,
    m.tipo_cambio,
    m.inflacion,
    m.tasa_referencia_lag1,
    m.tipo_cambio_lag1,
    m.inflacion_lag1,
    m.delta_tasa_referencia,
    m.delta_tipo_cambio,
    m.delta_inflacion,
    m.delta_tasa_referencia_lag1,
    m.delta_tipo_cambio_lag1,
    m.delta_inflacion_lag1
FROM vw_panel_bancario_mensual p
JOIN vw_macro_mensual m ON m.fecha_id = p.fecha_id;

COMMENT ON VIEW vw_panel_bancario_macro_mensual IS
    'Cruce N:1 entre vw_panel_bancario_mensual y vw_macro_mensual por fecha_id sin multiplicación de filas (432 filas). Uso exploratorio de asociación estadística (no causalidad); tasa_activa_mn mantiene asimetría temporal de ventana móvil de 30 días.';

CREATE OR REPLACE VIEW vw_panel_5_bancos_macro_mensual AS
SELECT
    p.fecha_id,
    p.fecha,
    p.anio,
    p.trimestre,
    p.mes,
    p.banco_id,
    p.nombre_banco,
    p.tipo_credito_id,
    p.morosidad,
    p.creditos_directos,
    p.tasa_activa_mn,
    p.delta_morosidad,
    m.tasa_referencia,
    m.tipo_cambio,
    m.inflacion,
    m.tasa_referencia_lag1,
    m.tipo_cambio_lag1,
    m.inflacion_lag1,
    m.delta_tasa_referencia,
    m.delta_tipo_cambio,
    m.delta_inflacion,
    m.delta_tasa_referencia_lag1,
    m.delta_tipo_cambio_lag1,
    m.delta_inflacion_lag1
FROM vw_panel_5_bancos_mensual p
JOIN vw_macro_mensual m ON m.fecha_id = p.fecha_id;

COMMENT ON VIEW vw_panel_5_bancos_macro_mensual IS
    'Cruce N:1 exclusivo de los 5 bancos MVP con series macro BCRP por fecha_id (360 filas, sin Total Banca Múltiple ni Macro). Análisis exploratorio de relación estadística sobre muestra completa (no inferencia causal ni selección de features/modelos).';
