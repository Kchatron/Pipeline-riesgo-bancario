"""Pruebas de vistas SQL, anti-fan-out, solo lectura y consultas Q1-Q4 recalculadas con pandas."""

from decimal import Decimal
import json
import os
from pathlib import Path
import subprocess
import sys

import numpy as np
import pandas as pd
from psycopg import errors as pg_errors
import pytest

from src.pipeline import historico, publicacion
from src.warehouse.db import (
    VISTAS_ESQUEMA,
    conectar,
    inicializar_esquema,
    leer_views_sql,
)
from src.warehouse.loader import cargar_version
from src.warehouse.queries import (
    NOTAS_METODOLOGICAS,
    VARIABLES_MACRO_Q4,
    consultar_q1_anclas_sistema,
    consultar_q2_resumen_bancos_cartera,
    consultar_q3_brecha_vs_sistema,
    consultar_q4_relacion_morosidad_macro,
    transaccion_solo_lectura,
)


RAIZ = Path(__file__).resolve().parents[1]
RUTA_SBS_REF = RAIZ / "data/processed/sbs_consolidado_2023_2025.csv"
RUTA_BCRP_REF = RAIZ / "data/raw/BCRP/bcrp_macro_2023_2025.csv"
BANCOS_MVP = {"BCP", "BBVA", "Interbank", "Scotiabank", "Mibanco"}


@pytest.fixture
def warehouse_cargado(tmp_path):
    """Carga una versión publicada real en PostgreSQL 16 cuando TEST_WAREHOUSE_DSN está definido."""
    dsn = os.environ.get("TEST_WAREHOUSE_DSN", "").strip()
    if not dsn:
        if os.environ.get("REQUIRE_WAREHOUSE_DB") == "1":
            pytest.fail("REQUIRE_WAREHOUSE_DB=1 exige definir TEST_WAREHOUSE_DSN.")
        pytest.skip("TEST_WAREHOUSE_DSN no definido; pruebas contra PostgreSQL omitidas.")

    store = tmp_path / "store"
    historico.inicializar(store)
    reconstruido = historico.reconstruir(store)
    publicado = publicacion.publicar(store, candidato=reconstruido.name)

    with conectar(dsn) as conn:
        inicializar_esquema(conn)
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    TRUNCATE TABLE
                        fact_indicador_financiero,
                        etl_warehouse_estado,
                        etl_carga_version,
                        dim_banco,
                        dim_fecha,
                        dim_indicador,
                        dim_tipo_credito
                    RESTART IDENTITY CASCADE
                    """
                )
        cargar_version(
            conn,
            store,
            version_id=publicado["version_id"],
            expected_manifest_sha256=publicado["manifest_sha256"],
        )
        yield conn


def _cargar_referencias_pandas():
    """Recalcula desde los CSV aprobados usando la misma cuantización NUMERIC(18, 6)."""
    sbs = pd.read_csv(RUTA_SBS_REF)
    bcrp = pd.read_csv(RUTA_BCRP_REF)
    sbs["valor"] = sbs["valor"].map(lambda v: float(Decimal(str(v)).quantize(Decimal("0.000001"))))
    bcrp["valor"] = bcrp["valor"].map(lambda v: float(Decimal(str(v)).quantize(Decimal("0.000001"))))

    p_sbs = sbs.pivot(
        index=["fecha_id", "banco_id", "tipo_credito_id"],
        columns="indicador_id",
        values="valor",
    ).reset_index()
    p_bcrp = bcrp.pivot(
        index="fecha_id",
        columns="indicador_id",
        values="valor",
    ).reset_index().sort_values("fecha_id")
    return p_sbs, p_bcrp


def test_views_sql_sin_drop_view_y_con_notas_metodologicas():
    """Garantiza ausencia de DROP VIEW, rezagos por calendario y lenguaje no causal."""
    sql = leer_views_sql()
    sin_comentarios = "\n".join(
        linea for linea in sql.splitlines() if not linea.lstrip().startswith("--")
    )
    assert "DROP VIEW" not in sin_comentarios.upper()
    assert "LAG(" not in sin_comentarios.upper()
    assert "INTERVAL '1 month'" in sin_comentarios
    for vista in VISTAS_ESQUEMA:
        assert f"CREATE OR REPLACE VIEW {vista}" in sin_comentarios

    texto_notas = " ".join(NOTAS_METODOLOGICAS.values()).lower()
    assert "ventana móvil de 30 días" in texto_notas
    assert "no causalidad" in texto_notas
    assert "exploratorio" in texto_notas
    assert "no se utiliza para seleccionar features" in texto_notas


def test_pg_precision_valor_calendario_consecutivo_y_reconciliacion_celdas(warehouse_cargado):
    """Verifica NUMERIC(18, 6), 36 meses consecutivos por calendario y celdas no nulas 1296 / 108."""
    conn = warehouse_cargado
    with transaccion_solo_lectura(conn) as cur:
        # 1. Precisión exacta de la columna valor en PostgreSQL.
        cur.execute(
            """
            SELECT data_type, numeric_precision, numeric_scale
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = 'fact_indicador_financiero'
              AND column_name = 'valor'
            """
        )
        assert cur.fetchone() == ("numeric", 18, 6)

        # 2. Los 36 meses de vw_macro_mensual son consecutivos sin huecos entre 2023-01 y 2025-12.
        cur.execute(
            """
            WITH esperado AS (
                SELECT gs::date AS fecha
                FROM generate_series(DATE '2023-01-01', DATE '2025-12-01', INTERVAL '1 month') AS gs
            )
            SELECT
                (SELECT COUNT(*) FROM vw_macro_mensual),
                (SELECT COUNT(*) FROM (
                    (SELECT fecha FROM vw_macro_mensual EXCEPT SELECT fecha FROM esperado)
                    UNION ALL
                    (SELECT fecha FROM esperado EXCEPT SELECT fecha FROM vw_macro_mensual)
                ) AS diff_cal),
                (SELECT COUNT(*) FROM vw_macro_mensual WHERE tasa_referencia_lag1 IS NULL),
                (SELECT fecha_id FROM vw_macro_mensual WHERE tasa_referencia_lag1 IS NULL)
            """
        )
        total_meses, diff_calendario, nulos_lag1, mes_nulo_lag1 = cur.fetchone()
        assert total_meses == 36
        assert diff_calendario == 0
        assert nulos_lag1 == 1
        assert mes_nulo_lag1 == "2023-01"

        # 3. Reconciliación de celdas no nulas pivoteadas: panel SBS = 1,296 y macro BCRP = 108.
        cur.execute(
            """
            SELECT
                COUNT(morosidad) + COUNT(creditos_directos) + COUNT(tasa_activa_mn)
            FROM vw_panel_bancario_mensual
            """
        )
        celdas_panel = cur.fetchone()[0]
        cur.execute(
            """
            SELECT
                COUNT(tasa_referencia) + COUNT(tipo_cambio) + COUNT(inflacion)
            FROM vw_macro_mensual
            """
        )
        celdas_macro = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM fact_indicador_financiero")
        total_hechos = cur.fetchone()[0]

    assert celdas_panel == 1296
    assert celdas_macro == 108
    assert celdas_panel + celdas_macro == total_hechos == 1404


def test_pg_sin_fanout_en_join_macro_y_exclusion_agregado_en_vistas_5_bancos(warehouse_cargado):
    """Comprueba cero multiplicación de filas en el JOIN con Macro y exclusión en vistas de 5 bancos."""
    conn = warehouse_cargado
    with transaccion_solo_lectura(conn) as cur:
        cur.execute("SELECT COUNT(*), COUNT(DISTINCT fecha_id) FROM vw_macro_mensual")
        assert cur.fetchone() == (36, 36)

        cur.execute("SELECT COUNT(*) FROM vw_panel_bancario_mensual")
        n_panel = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM vw_panel_bancario_macro_mensual")
        n_panel_macro = cur.fetchone()[0]
        assert n_panel == 432
        assert n_panel_macro == 432

        cur.execute(
            """
            SELECT COUNT(*), COUNT(DISTINCT (fecha_id, banco_id, tipo_credito_id))
            FROM vw_panel_5_bancos_mensual
            """
        )
        assert cur.fetchone() == (360, 360)

        cur.execute(
            """
            SELECT COUNT(*), COUNT(DISTINCT (fecha_id, banco_id, tipo_credito_id))
            FROM vw_panel_5_bancos_macro_mensual
            """
        )
        assert cur.fetchone() == (360, 360)

        cur.execute("SELECT DISTINCT banco_id FROM vw_panel_5_bancos_macro_mensual")
        bancos = {fila[0] for fila in cur.fetchall()}
        assert bancos == BANCOS_MVP
        assert "Total Banca Múltiple" not in bancos
        assert "Macro" not in bancos


def test_pg_transaccion_solo_lectura_rechaza_escritura(warehouse_cargado):
    """Cualquier intento de escritura dentro de transaccion_solo_lectura falla con 25006."""
    with pytest.raises(pg_errors.ReadOnlySqlTransaction):
        with transaccion_solo_lectura(warehouse_cargado) as cur:
            cur.execute(
                "INSERT INTO dim_banco VALUES ('TEST_RO', 'Solo Lectura', FALSE, FALSE)"
            )


def test_pg_q1_q2_q3_recalculados_desde_csv_con_pandas(warehouse_cargado):
    """Coteja Q1 (3 anclas Tasa Activa + CSV aprobado) y Q2/Q3 (360 filas, sin agregado) contra pandas."""
    conn = warehouse_cargado
    p_sbs, _ = _cargar_referencias_pandas()

    # --- Q1: 3 anclas verificadas de Tasa Activa + valores del CSV aprobado ---
    q1 = consultar_q1_anclas_sistema(conn)
    assert [f["fecha_id"] for f in q1] == ["2023-01", "2024-01", "2025-01"]
    anclas_esperadas = {"2023-01": 49.82, "2024-01": 57.45, "2025-01": 60.43}
    for fila in q1:
        fid = fila["fecha_id"]
        ref_row = p_sbs[
            (p_sbs["banco_id"] == "Total Banca Múltiple")
            & (p_sbs["tipo_credito_id"] == "Consumo")
            & (p_sbs["fecha_id"] == fid)
        ].iloc[0]
        assert np.isclose(float(fila["tasa_activa_mn_ancla_verificada"]), anclas_esperadas[fid], atol=1e-6)
        assert np.isclose(float(fila["morosidad_valor_csv_aprobado"]), ref_row["Morosidad"], atol=1e-6)
        assert np.isclose(
            float(fila["creditos_directos_valor_csv_aprobado"]),
            ref_row["Créditos Directos Totales"],
            atol=1e-6,
        )

    # --- Q2: 10 series de los 5 bancos MVP (excluye Total Banca Múltiple) ---
    q2 = consultar_q2_resumen_bancos_cartera(conn)
    assert len(q2) == 10
    assert {f["banco_id"] for f in q2} == BANCOS_MVP

    p_ind = p_sbs[p_sbs["banco_id"].isin(BANCOS_MVP)]
    ref_q2 = p_ind.groupby(["banco_id", "tipo_credito_id"]).agg(
        meses=("fecha_id", "count"),
        morosidad_promedio=("Morosidad", "mean"),
        morosidad_min=("Morosidad", "min"),
        morosidad_max=("Morosidad", "max"),
        tasa_activa_promedio=("Tasa Activa MN", "mean"),
        creditos_directos_promedio=("Créditos Directos Totales", "mean"),
    )
    for fila in q2:
        clave = (fila["banco_id"], fila["tipo_credito_id"])
        esp = ref_q2.loc[clave]
        assert fila["meses"] == int(esp["meses"]) == 36
        for campo in (
            "morosidad_promedio",
            "morosidad_min",
            "morosidad_max",
            "tasa_activa_promedio",
            "creditos_directos_promedio",
        ):
            assert np.isclose(float(fila[campo]), float(esp[campo]), atol=1e-5)

    # --- Q3: 360 filas mensuales (5 bancos x 2 carteras x 36 meses), brecha vs Total Banca Múltiple ---
    q3 = consultar_q3_brecha_vs_sistema(conn)
    assert len(q3) == 360
    assert {f["banco_id"] for f in q3} == BANCOS_MVP

    ref_sist = p_sbs[p_sbs["banco_id"] == "Total Banca Múltiple"][
        ["fecha_id", "tipo_credito_id", "Morosidad"]
    ].rename(columns={"Morosidad": "morosidad_sistema"})
    ref_q3 = p_ind.merge(ref_sist, on=["fecha_id", "tipo_credito_id"], how="inner")
    ref_q3["brecha_pp"] = ref_q3["Morosidad"] - ref_q3["morosidad_sistema"]
    ref_q3_idx = ref_q3.set_index(["fecha_id", "banco_id", "tipo_credito_id"])

    for fila in q3:
        esp = ref_q3_idx.loc[(fila["fecha_id"], fila["banco_id"], fila["tipo_credito_id"])]
        assert np.isclose(float(fila["morosidad_banco"]), float(esp["Morosidad"]), atol=1e-6)
        assert np.isclose(float(fila["morosidad_sistema"]), float(esp["morosidad_sistema"]), atol=1e-6)
        assert np.isclose(float(fila["brecha_pp"]), float(esp["brecha_pp"]), atol=1e-6)


def test_pg_q4_relacion_macro_intra_banco_y_primeras_diferencias_con_pandas(warehouse_cargado):
    """Recalcula Q4 en pandas (agregado por cartera, intra-banco y primeras diferencias, con N, sin p-valores)."""
    conn = warehouse_cargado
    p_sbs, p_bcrp = _cargar_referencias_pandas()

    # Rezagos y primeras diferencias macro sobre calendario ordenado (36 meses consecutivos).
    for var in VARIABLES_MACRO_Q4:
        p_bcrp[f"{var}_lag1"] = p_bcrp[var].shift(1)
        p_bcrp[f"delta_{var}"] = p_bcrp[var] - p_bcrp[var].shift(1)
        p_bcrp[f"delta_{var}_lag1"] = p_bcrp[var].shift(1) - p_bcrp[var].shift(2)

    p_ind = p_sbs[p_sbs["banco_id"].isin(BANCOS_MVP)].sort_values(
        ["banco_id", "tipo_credito_id", "fecha_id"]
    ).copy()
    p_ind["delta_morosidad"] = p_ind.groupby(["banco_id", "tipo_credito_id"])["Morosidad"].diff(1)
    panel = p_ind.merge(p_bcrp, on="fecha_id", how="inner", validate="many_to_one")
    assert len(panel) == 360

    q4 = consultar_q4_relacion_morosidad_macro(conn)
    assert q4["excluye_total_banca_multiple"] is True
    assert q4["incluye_p_valores"] is False
    assert len(q4["por_cartera"]) == 6    # 2 carteras x 3 variables macro
    assert len(q4["intra_banco"]) == 30   # 5 bancos x 2 carteras x 3 variables macro
    assert {f["banco_id"] for f in q4["intra_banco"]} == BANCOS_MVP

    for fila in q4["por_cartera"]:
        assert not any("p_val" in k for k in fila)
        var = fila["variable_macro"]
        sub = panel[panel["tipo_credito_id"] == fila["tipo_credito_id"]]
        assert fila["n_nivel_t"] == 180
        assert fila["n_nivel_lag1"] == 175
        assert fila["n_diff_t"] == 175
        assert fila["n_diff_lag1"] == 170
        assert np.isclose(fila["corr_nivel_t"], sub["Morosidad"].corr(sub[var]), atol=1e-9)
        assert np.isclose(fila["corr_nivel_lag1"], sub["Morosidad"].corr(sub[f"{var}_lag1"]), atol=1e-9)
        assert np.isclose(fila["corr_diff_t"], sub["delta_morosidad"].corr(sub[f"delta_{var}"]), atol=1e-9)
        assert np.isclose(
            fila["corr_diff_lag1"],
            sub["delta_morosidad"].corr(sub[f"delta_{var}_lag1"]),
            atol=1e-9,
        )

    for fila in q4["intra_banco"]:
        assert not any("p_val" in k for k in fila)
        var = fila["variable_macro"]
        sub = panel[
            (panel["banco_id"] == fila["banco_id"])
            & (panel["tipo_credito_id"] == fila["tipo_credito_id"])
        ]
        assert fila["n_nivel_t"] == 36
        assert fila["n_nivel_lag1"] == 35
        assert fila["n_diff_t"] == 35
        assert fila["n_diff_lag1"] == 34
        assert np.isclose(fila["corr_nivel_t"], sub["Morosidad"].corr(sub[var]), atol=1e-9)
        assert np.isclose(fila["corr_nivel_lag1"], sub["Morosidad"].corr(sub[f"{var}_lag1"]), atol=1e-9)
        assert np.isclose(fila["corr_diff_t"], sub["delta_morosidad"].corr(sub[f"delta_{var}"]), atol=1e-9)
        assert np.isclose(
            fila["corr_diff_lag1"],
            sub["delta_morosidad"].corr(sub[f"delta_{var}_lag1"]),
            atol=1e-9,
        )


def test_pg_cli_queries_json_end_to_end(warehouse_cargado):
    """Ejecuta python -m src.warehouse.queries --query all --json contra PostgreSQL 16 real."""
    dsn = os.environ["TEST_WAREHOUSE_DSN"]
    env = {**os.environ, "WAREHOUSE_DSN": dsn, "PYTHONDONTWRITEBYTECODE": "1"}
    proc = subprocess.run(
        [sys.executable, "-m", "src.warehouse.queries", "--query", "all", "--json"],
        cwd=str(RAIZ),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    datos = json.loads(proc.stdout)
    assert datos["schema_version"] == 1
    assert datos["status"] == "ok"
    assert len(datos["q1_anclas_sistema"]) == 3
    assert len(datos["q2_resumen_bancos_cartera"]) == 10
    assert len(datos["q3_brecha_vs_sistema_2025_12"]) == 10
    assert datos["q4_relacion_morosidad_macro"]["incluye_p_valores"] is False
    assert "asimetria_temporal_tasa_activa" in datos["notas_metodologicas"]
