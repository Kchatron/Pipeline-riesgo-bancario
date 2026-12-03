"""Consultas analíticas de Nivel 1 y Nivel 2 en transacciones de solo lectura."""

import argparse
from contextlib import contextmanager
from decimal import Decimal
import json
import os
import sys

import psycopg

from src.warehouse.db import (
    ENV_WAREHOUSE_DSN,
    EXIT_PERMANENTE,
    clasificar_error_postgres,
    conectar,
    extraer_secretos_dsn,
    sanitizar_secreto,
)


NOTAS_METODOLOGICAS = {
    "asimetria_temporal_tasa_activa": (
        "El indicador Tasa Activa MN de la SBS corresponde a una ventana móvil de 30 días "
        "con corte a inicio de mes, a diferencia de Morosidad (B-2362), Créditos Directos "
        "(B-2334) y las series macroeconómicas BCRP, que corresponden al cierre/promedio mensual calendario."
    ),
    "naturaleza_no_causal": (
        "Las correlaciones reportadas en Q4 expresan únicamente asociación lineal observada "
        "(relación estadística), no causalidad ni inferencia con p-valores."
    ),
    "uso_exploratorio_q4": (
        "Q4 es un análisis exploratorio sobre la muestra completa 2023-2025; no se utiliza "
        "para seleccionar features, fijar umbrales P75 ni entrenar modelos ML."
    ),
    "ventana_conteos": (
        "Los conteos de referencia (432 filas panel completo, 360 filas de los 5 bancos MVP "
        "y 36 filas macro) corresponden a la ventana histórica cerrada 2023-01..2025-12."
    ),
}

VARIABLES_MACRO_Q4 = ("tasa_referencia", "tipo_cambio", "inflacion")


@contextmanager
def transaccion_solo_lectura(conn: psycopg.Connection):
    """Abre una transacción PostgreSQL estrictamente READ ONLY."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            yield cur


def _serializar(valor):
    if isinstance(valor, Decimal):
        return str(valor)
    if isinstance(valor, float):
        return round(valor, 12)
    return valor


def consultar_q1_anclas_sistema(conn: psycopg.Connection) -> list[dict]:
    """Q1 (Nivel 1): Anclas verificadas de Tasa Activa MN y valores del CSV aprobado en Consumo."""
    with transaccion_solo_lectura(conn) as cur:
        cur.execute(
            """
            SELECT
                fecha_id,
                tasa_activa_mn,
                morosidad,
                creditos_directos
            FROM vw_panel_bancario_mensual
            WHERE banco_id = 'Total Banca Múltiple'
              AND tipo_credito_id = 'Consumo'
              AND fecha_id IN ('2023-01', '2024-01', '2025-01')
            ORDER BY fecha_id
            """
        )
        filas = cur.fetchall()
    return [
        {
            "fecha_id": fecha_id,
            "tasa_activa_mn_ancla_verificada": str(tasa),
            "morosidad_valor_csv_aprobado": str(morosidad),
            "creditos_directos_valor_csv_aprobado": str(creditos),
        }
        for fecha_id, tasa, morosidad, creditos in filas
    ]


def consultar_q2_resumen_bancos_cartera(conn: psycopg.Connection) -> list[dict]:
    """Q2 (Nivel 1): Evolución resumida de los 5 bancos MVP (excluye Total Banca Múltiple y Macro)."""
    with transaccion_solo_lectura(conn) as cur:
        cur.execute(
            """
            SELECT
                banco_id,
                tipo_credito_id,
                COUNT(*) AS meses,
                ROUND(AVG(morosidad), 6) AS morosidad_promedio,
                MIN(morosidad) AS morosidad_min,
                MAX(morosidad) AS morosidad_max,
                ROUND(AVG(tasa_activa_mn), 6) AS tasa_activa_promedio,
                ROUND(AVG(creditos_directos), 6) AS creditos_directos_promedio
            FROM vw_panel_5_bancos_mensual
            GROUP BY banco_id, tipo_credito_id
            ORDER BY banco_id, tipo_credito_id
            """
        )
        filas = cur.fetchall()
    return [
        {
            "banco_id": banco_id,
            "tipo_credito_id": tipo_credito_id,
            "meses": int(meses),
            "morosidad_promedio": str(m_prom),
            "morosidad_min": str(m_min),
            "morosidad_max": str(m_max),
            "tasa_activa_promedio": str(t_prom),
            "creditos_directos_promedio": str(c_prom),
        }
        for banco_id, tipo_credito_id, meses, m_prom, m_min, m_max, t_prom, c_prom in filas
    ]


def consultar_q3_brecha_vs_sistema(
    conn: psycopg.Connection,
    *,
    fecha_id: str | None = None,
) -> list[dict]:
    """Q3 (Nivel 1): Brecha mensual de morosidad de los 5 bancos MVP frente a Total Banca Múltiple."""
    filtro = "WHERE b.fecha_id = %s" if fecha_id is not None else ""
    parametros = (fecha_id,) if fecha_id is not None else ()
    with transaccion_solo_lectura(conn) as cur:
        cur.execute(
            f"""
            SELECT
                b.fecha_id,
                b.banco_id,
                b.tipo_credito_id,
                b.morosidad AS morosidad_banco,
                s.morosidad AS morosidad_sistema,
                (b.morosidad - s.morosidad) AS brecha_pp
            FROM vw_panel_5_bancos_mensual b
            JOIN vw_panel_bancario_mensual s
              ON s.fecha_id = b.fecha_id
             AND s.tipo_credito_id = b.tipo_credito_id
             AND s.banco_id = 'Total Banca Múltiple'
            {filtro}
            ORDER BY b.fecha_id, b.banco_id, b.tipo_credito_id
            """,
            parametros,
        )
        filas = cur.fetchall()
    return [
        {
            "fecha_id": fid,
            "banco_id": banco_id,
            "tipo_credito_id": tipo_credito_id,
            "morosidad_banco": str(m_b),
            "morosidad_sistema": str(m_s),
            "brecha_pp": str(brecha),
        }
        for fid, banco_id, tipo_credito_id, m_b, m_s, brecha in filas
    ]


def consultar_q4_relacion_morosidad_macro(conn: psycopg.Connection) -> dict:
    """Q4 (Nivel 2 — exploratorio muestra completa): Correlaciones por cartera, intra-banco y primeras diferencias."""
    por_cartera = []
    intra_banco = []

    with transaccion_solo_lectura(conn) as cur:
        for var in VARIABLES_MACRO_Q4:
            # Agregado por cartera (niveles y primeras diferencias, contemporáneo y rezago calendario t-1).
            cur.execute(
                f"""
                SELECT
                    tipo_credito_id,
                    COUNT(*) FILTER (WHERE morosidad IS NOT NULL AND {var} IS NOT NULL) AS n_nivel_t,
                    CORR(morosidad::double precision, {var}::double precision) AS corr_nivel_t,
                    COUNT(*) FILTER (WHERE morosidad IS NOT NULL AND {var}_lag1 IS NOT NULL) AS n_nivel_lag1,
                    CORR(morosidad::double precision, {var}_lag1::double precision) AS corr_nivel_lag1,
                    COUNT(*) FILTER (WHERE delta_morosidad IS NOT NULL AND delta_{var} IS NOT NULL) AS n_diff_t,
                    CORR(delta_morosidad::double precision, delta_{var}::double precision) AS corr_diff_t,
                    COUNT(*) FILTER (WHERE delta_morosidad IS NOT NULL AND delta_{var}_lag1 IS NOT NULL) AS n_diff_lag1,
                    CORR(delta_morosidad::double precision, delta_{var}_lag1::double precision) AS corr_diff_lag1
                FROM vw_panel_5_bancos_macro_mensual
                GROUP BY tipo_credito_id
                ORDER BY tipo_credito_id
                """
            )
            for (
                cartera,
                n_nt,
                r_nt,
                n_nl1,
                r_nl1,
                n_dt,
                r_dt,
                n_dl1,
                r_dl1,
            ) in cur.fetchall():
                por_cartera.append({
                    "tipo_credito_id": cartera,
                    "variable_macro": var,
                    "n_nivel_t": int(n_nt),
                    "corr_nivel_t": _serializar(r_nt),
                    "n_nivel_lag1": int(n_nl1),
                    "corr_nivel_lag1": _serializar(r_nl1),
                    "n_diff_t": int(n_dt),
                    "corr_diff_t": _serializar(r_dt),
                    "n_diff_lag1": int(n_dl1),
                    "corr_diff_lag1": _serializar(r_dl1),
                })

            # Intra-banco por (banco_id, tipo_credito_id): elimina variación fija entre bancos.
            cur.execute(
                f"""
                SELECT
                    banco_id,
                    tipo_credito_id,
                    COUNT(*) FILTER (WHERE morosidad IS NOT NULL AND {var} IS NOT NULL) AS n_nivel_t,
                    CORR(morosidad::double precision, {var}::double precision) AS corr_nivel_t,
                    COUNT(*) FILTER (WHERE morosidad IS NOT NULL AND {var}_lag1 IS NOT NULL) AS n_nivel_lag1,
                    CORR(morosidad::double precision, {var}_lag1::double precision) AS corr_nivel_lag1,
                    COUNT(*) FILTER (WHERE delta_morosidad IS NOT NULL AND delta_{var} IS NOT NULL) AS n_diff_t,
                    CORR(delta_morosidad::double precision, delta_{var}::double precision) AS corr_diff_t,
                    COUNT(*) FILTER (WHERE delta_morosidad IS NOT NULL AND delta_{var}_lag1 IS NOT NULL) AS n_diff_lag1,
                    CORR(delta_morosidad::double precision, delta_{var}_lag1::double precision) AS corr_diff_lag1
                FROM vw_panel_5_bancos_macro_mensual
                GROUP BY banco_id, tipo_credito_id
                ORDER BY banco_id, tipo_credito_id
                """
            )
            for (
                banco,
                cartera,
                n_nt,
                r_nt,
                n_nl1,
                r_nl1,
                n_dt,
                r_dt,
                n_dl1,
                r_dl1,
            ) in cur.fetchall():
                intra_banco.append({
                    "banco_id": banco,
                    "tipo_credito_id": cartera,
                    "variable_macro": var,
                    "n_nivel_t": int(n_nt),
                    "corr_nivel_t": _serializar(r_nt),
                    "n_nivel_lag1": int(n_nl1),
                    "corr_nivel_lag1": _serializar(r_nl1),
                    "n_diff_t": int(n_dt),
                    "corr_diff_t": _serializar(r_dt),
                    "n_diff_lag1": int(n_dl1),
                    "corr_diff_lag1": _serializar(r_dl1),
                })

    return {
        "alcance": "exploratorio_muestra_completa_2023_2025",
        "excluye_total_banca_multiple": True,
        "incluye_p_valores": False,
        "por_cartera": por_cartera,
        "intra_banco": intra_banco,
    }


def ejecutar_todas_las_consultas(conn: psycopg.Connection) -> dict:
    """Ejecuta Q1-Q4 en transacciones READ ONLY e incluye notas metodológicas obligatorias."""
    return {
        "schema_version": 1,
        "operation": "queries",
        "status": "ok",
        "notas_metodologicas": NOTAS_METODOLOGICAS,
        "q1_anclas_sistema": consultar_q1_anclas_sistema(conn),
        "q2_resumen_bancos_cartera": consultar_q2_resumen_bancos_cartera(conn),
        "q3_brecha_vs_sistema_2025_12": consultar_q3_brecha_vs_sistema(conn, fecha_id="2025-12"),
        "q4_relacion_morosidad_macro": consultar_q4_relacion_morosidad_macro(conn),
    }


def _construir_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m src.warehouse.queries",
        description="Consultas analíticas de solo lectura (Nivel 1 y Nivel 2) sobre PostgreSQL.",
    )
    parser.add_argument(
        "--query",
        choices=("all", "q1", "q2", "q3", "q4"),
        default="all",
        help="Consulta a ejecutar (por defecto: all).",
    )
    parser.add_argument(
        "--fecha-id",
        default=None,
        help="Filtro YYYY-MM opcional para q3 (brecha vs sistema).",
    )
    parser.add_argument("--dsn", default=None, help="DSN PostgreSQL (por defecto WAREHOUSE_DSN).")
    parser.add_argument("--json", action="store_true", dest="como_json", help="Emitir JSON compacto en stdout.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _construir_parser().parse_args(argv)
    dsn_usado = args.dsn if args.dsn is not None else os.environ.get(ENV_WAREHOUSE_DSN)
    secretos = (
        *extraer_secretos_dsn(dsn_usado),
        *extraer_secretos_dsn(os.environ.get(ENV_WAREHOUSE_DSN)),
        os.environ.get("PGPASSWORD"),
    )

    try:
        with conectar(args.dsn) as conn:
            if args.query == "all":
                payload = ejecutar_todas_las_consultas(conn)
            elif args.query == "q1":
                payload = {
                    "schema_version": 1,
                    "operation": "q1",
                    "status": "ok",
                    "notas_metodologicas": NOTAS_METODOLOGICAS,
                    "resultados": consultar_q1_anclas_sistema(conn),
                }
            elif args.query == "q2":
                payload = {
                    "schema_version": 1,
                    "operation": "q2",
                    "status": "ok",
                    "notas_metodologicas": NOTAS_METODOLOGICAS,
                    "resultados": consultar_q2_resumen_bancos_cartera(conn),
                }
            elif args.query == "q3":
                payload = {
                    "schema_version": 1,
                    "operation": "q3",
                    "status": "ok",
                    "notas_metodologicas": NOTAS_METODOLOGICAS,
                    "resultados": consultar_q3_brecha_vs_sistema(conn, fecha_id=args.fecha_id),
                }
            else:
                payload = {
                    "schema_version": 1,
                    "operation": "q4",
                    "status": "ok",
                    "notas_metodologicas": NOTAS_METODOLOGICAS,
                    "resultados": consultar_q4_relacion_morosidad_macro(conn),
                }
    except psycopg.Error as error:
        _, codigo, mensaje = clasificar_error_postgres(error, dsn=dsn_usado)
        print(f"Error: {mensaje}", file=sys.stderr)
        return codigo
    except Exception as error:
        mensaje = sanitizar_secreto(str(error), *secretos)
        print(f"Error: {mensaje}", file=sys.stderr)
        return EXIT_PERMANENTE

    salida = (
        json.dumps(payload, ensure_ascii=False, allow_nan=False)
        if args.como_json
        else json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False)
    )
    print(sanitizar_secreto(salida, *secretos))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
