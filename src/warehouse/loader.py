"""Cargador transaccional e idempotente del esquema estrella desde versiones publicadas."""

import argparse
import csv
from datetime import date
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
import sys

import psycopg

from src.pipeline import historico as h, publicacion, versiones
from src.pipeline.validacion import COLUMNAS_HECHOS
from src.warehouse.db import conectar, inicializar_esquema


ESCALA_VALOR = Decimal("0.000001")
FILAS_SBS_ESPERADAS = 1296
FILAS_BCRP_ESPERADAS = 108
FILAS_TOTALES_ESPERADAS = FILAS_SBS_ESPERADAS + FILAS_BCRP_ESPERADAS

ANCLAS_HISTORICAS = (
    ("2023-01", Decimal("49.82")),
    ("2024-01", Decimal("57.45")),
    ("2025-01", Decimal("60.43")),
)
TOLERANCIA_ANCLA = Decimal("0.05")

CATALOGO_BANCOS = {
    "BCP": ("Banco de Crédito del Perú", False, False),
    "BBVA": ("Banco BBVA Perú", False, False),
    "Interbank": ("Interbank", False, False),
    "Scotiabank": ("Scotiabank Perú", False, False),
    "Mibanco": ("Mibanco", False, False),
    "Total Banca Múltiple": ("Total Banca Múltiple", True, False),
    "Macro": ("Indicador Macroeconómico Nacional", False, True),
}

CATALOGO_INDICADORES = {
    "Morosidad": ("Índice de Morosidad", "%", "SBS"),
    "Créditos Directos Totales": ("Créditos Directos Totales", "Miles de soles", "SBS"),
    "Tasa Activa MN": ("Tasa Activa Promedio MN", "%", "SBS"),
    "tasa_referencia": ("Tasa de Interés de Referencia BCRP", "%", "BCRP"),
    "tipo_cambio": ("Tipo de Cambio Interbancario PEN/USD", "PEN/USD", "BCRP"),
    "inflacion": ("Inflación IPC Lima Metropolitana (Var. % 12 meses)", "%", "BCRP"),
}

CATALOGO_TIPOS_CREDITO = {
    "Consumo": ("Créditos de Consumo", False),
    "Hipotecario": ("Créditos Hipotecarios para Vivienda", False),
    "Macro": ("No aplica (Macro)", True),
}


def construir_fila_fecha(fecha_id: str) -> tuple[str, date, int, int, int]:
    """Valida YYYY-MM y devuelve la tupla canónica para dim_fecha."""
    if not isinstance(fecha_id, str) or len(fecha_id) != 7 or fecha_id[4] != "-":
        raise ValueError(f"fecha_id inválida para dim_fecha: {fecha_id!r}.")
    try:
        anio = int(fecha_id[:4])
        mes = int(fecha_id[5:7])
        fecha = date(anio, mes, 1)
    except ValueError as error:
        raise ValueError(f"fecha_id fuera de calendario: {fecha_id!r}.") from error
    trimestre = (mes - 1) // 3 + 1
    return (fecha_id, fecha, anio, trimestre, mes)


def _parsear_valor(texto: str, contexto: str) -> Decimal:
    if texto is None or not str(texto).strip():
        raise ValueError(f"Valor nulo o vacío en {contexto}.")
    try:
        valor = Decimal(str(texto).strip())
    except InvalidOperation as error:
        raise ValueError(f"Valor no numérico en {contexto}: {texto!r}.") from error
    if not valor.is_finite():
        raise ValueError(f"Valor no finito en {contexto}: {texto!r}.")
    return valor.quantize(ESCALA_VALOR)


def _leer_hechos_csv(ruta: Path, fuente_esperada: str) -> list[tuple[str, str, str, str, Decimal]]:
    with ruta.open("r", encoding="utf-8", newline="") as archivo:
        lector = csv.reader(archivo)
        encabezado = tuple(next(lector, ()))
        if encabezado != COLUMNAS_HECHOS:
            raise ValueError(f"Esquema de hechos inesperado en {ruta.name}: {encabezado}.")
        filas = []
        for idx, cruda in enumerate(lector, start=2):
            if len(cruda) != len(COLUMNAS_HECHOS):
                raise ValueError(f"Número de columnas inválido en {ruta.name}:{idx}.")
            fecha_id, banco_id, tipo_credito_id, indicador_id, valor_txt = cruda
            construir_fila_fecha(fecha_id)
            if banco_id not in CATALOGO_BANCOS:
                raise ValueError(f"banco_id no reconocido en {ruta.name}:{idx}: {banco_id!r}.")
            if tipo_credito_id not in CATALOGO_TIPOS_CREDITO:
                raise ValueError(
                    f"tipo_credito_id no reconocido en {ruta.name}:{idx}: {tipo_credito_id!r}."
                )
            if indicador_id not in CATALOGO_INDICADORES:
                raise ValueError(
                    f"indicador_id no reconocido en {ruta.name}:{idx}: {indicador_id!r}."
                )
            fuente_indicador = CATALOGO_INDICADORES[indicador_id][2]
            if fuente_indicador != fuente_esperada:
                raise ValueError(
                    f"Indicador {indicador_id!r} de fuente {fuente_indicador} en archivo {fuente_esperada}."
                )
            valor = _parsear_valor(valor_txt, f"{ruta.name}:{idx}")
            filas.append((banco_id, fecha_id, indicador_id, tipo_credito_id, valor))
    return filas


def resolver_fuente_version(
    store: str | Path,
    version_id: str | None = None,
    ancla: Path = h.RAIZ_REPOSITORIO / h.MANIFIESTO_REFERENCIAS,
) -> publicacion.VersionResuelta:
    """Resuelve y verifica criptográficamente una versión publicada inmutable."""
    store_path = Path(store).resolve()
    if version_id is None:
        resuelta = publicacion.resolver_latest(store_path, ancla)
        versiones.verificar_version(store_path, resuelta.version_id, ancla)
        return resuelta

    versiones.verificar_version(store_path, version_id, ancla)
    raiz = versiones.ruta_version(store_path, version_id)
    manifiesto_sha = h.sha256((raiz / "manifest.json").read_bytes())
    payload = raiz / versiones.PAYLOAD
    return publicacion.VersionResuelta(
        version_id,
        manifiesto_sha,
        raiz,
        payload / h.RECOMPUESTOS[h.SBS],
        payload / h.RECOMPUESTOS[h.BCRP],
        payload / h.RECOMPUESTOS[h.MACRO],
        payload / h.FEATURES_RECONSTRUIDAS,
    )


def preparar_lote_desde_version(resuelta: publicacion.VersionResuelta) -> dict:
    """Lee, valida y prepara dimensiones y hechos desde una VersionResuelta verificada."""
    hechos_sbs = _leer_hechos_csv(resuelta.sbs, "SBS")
    hechos_bcrp = _leer_hechos_csv(resuelta.bcrp_largo, "BCRP")

    if len(hechos_sbs) != FILAS_SBS_ESPERADAS:
        raise ValueError(
            f"Conteo SBS inesperado: {len(hechos_sbs)} (esperado {FILAS_SBS_ESPERADAS})."
        )
    if len(hechos_bcrp) != FILAS_BCRP_ESPERADAS:
        raise ValueError(
            f"Conteo BCRP inesperado: {len(hechos_bcrp)} (esperado {FILAS_BCRP_ESPERADAS})."
        )

    hechos = hechos_sbs + hechos_bcrp
    claves = set()
    for banco_id, fecha_id, indicador_id, tipo_credito_id, _ in hechos:
        clave = (banco_id, fecha_id, indicador_id, tipo_credito_id)
        if clave in claves:
            raise ValueError(f"Clave de hecho duplicada en versión {resuelta.version_id}: {clave}.")
        claves.add(clave)

    bancos = [
        (banco_id, *CATALOGO_BANCOS[banco_id])
        for banco_id in sorted({fila[0] for fila in hechos})
    ]
    fechas = [
        construir_fila_fecha(fecha_id)
        for fecha_id in sorted({fila[1] for fila in hechos})
    ]
    indicadores = [
        (indicador_id, *CATALOGO_INDICADORES[indicador_id])
        for indicador_id in sorted({fila[2] for fila in hechos})
    ]
    tipos_credito = [
        (tipo_id, *CATALOGO_TIPOS_CREDITO[tipo_id])
        for tipo_id in sorted({fila[3] for fila in hechos})
    ]
    hechos_con_version = [
        (banco_id, fecha_id, indicador_id, tipo_credito_id, valor, resuelta.version_id)
        for banco_id, fecha_id, indicador_id, tipo_credito_id, valor in hechos
    ]

    return {
        "version_id": resuelta.version_id,
        "manifest_sha256": resuelta.manifest_sha256,
        "bancos": bancos,
        "fechas": fechas,
        "indicadores": indicadores,
        "tipos_credito": tipos_credito,
        "hechos": hechos_con_version,
        "filas_sbs": len(hechos_sbs),
        "filas_bcrp": len(hechos_bcrp),
        "filas_totales": len(hechos),
    }


def verificar_carga_sql(conn: psycopg.Connection) -> dict:
    """Verifica en PostgreSQL conteos por fuente, ausencia de nulos y anclas SBS."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT i.fuente, COUNT(*)
            FROM fact_indicador_financiero f
            JOIN dim_indicador i ON i.indicador_id = f.indicador_id
            GROUP BY i.fuente
            """
        )
        por_fuente = dict(cur.fetchall())

        cur.execute("SELECT COUNT(*) FROM fact_indicador_financiero WHERE valor IS NULL")
        nulos = cur.fetchone()[0]

        cur.execute(
            """
            SELECT fecha_id, valor
            FROM fact_indicador_financiero
            WHERE banco_id = 'Total Banca Múltiple'
              AND tipo_credito_id = 'Consumo'
              AND indicador_id = 'Tasa Activa MN'
              AND fecha_id IN ('2023-01', '2024-01', '2025-01')
            ORDER BY fecha_id
            """
        )
        anclas_sql = dict(cur.fetchall())

        cur.execute(
            """
            SELECT version_id, manifest_sha256
            FROM etl_carga_version
            ORDER BY carga_id DESC
            LIMIT 1
            """
        )
        ultima_version = cur.fetchone()

    filas_sbs = int(por_fuente.get("SBS", 0))
    filas_bcrp = int(por_fuente.get("BCRP", 0))
    filas_totales = filas_sbs + filas_bcrp

    if filas_sbs != FILAS_SBS_ESPERADAS or filas_bcrp != FILAS_BCRP_ESPERADAS:
        raise ValueError(
            f"Conteos inválidos en warehouse: SBS={filas_sbs} (esperado {FILAS_SBS_ESPERADAS}), "
            f"BCRP={filas_bcrp} (esperado {FILAS_BCRP_ESPERADAS})."
        )
    if nulos != 0:
        raise ValueError(f"Se detectaron {nulos} valores nulos en fact_indicador_financiero.")

    anclas_reporte = {}
    for periodo, esperado in ANCLAS_HISTORICAS:
        if periodo not in anclas_sql:
            raise ValueError(f"Ancla histórica ausente en warehouse para {periodo}.")
        observado = anclas_sql[periodo]
        if abs(observado - esperado) > TOLERANCIA_ANCLA:
            raise ValueError(
                f"Ancla histórica desviada en {periodo}: observado={observado}, esperado={esperado}."
            )
        anclas_reporte[periodo] = str(observado)

    return {
        "filas_sbs": filas_sbs,
        "filas_bcrp": filas_bcrp,
        "filas_totales": filas_totales,
        "nulos": int(nulos),
        "anclas_verificadas": anclas_reporte,
        "ultima_version_id": ultima_version[0] if ultima_version else None,
        "ultimo_manifest_sha256": ultima_version[1] if ultima_version else None,
    }


def _cargar_lote_en_transaccion(conn: psycopg.Connection, lote: dict) -> dict:
    version_id = lote["version_id"]
    manifest_sha = lote["manifest_sha256"]

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT manifest_sha256, filas_sbs, filas_bcrp, filas_totales
                FROM etl_carga_version
                WHERE version_id = %s
                """,
                (version_id,),
            )
            existente = cur.fetchone()
            if existente is not None:
                sha_db, sbs_db, bcrp_db, tot_db = existente
                if (
                    sha_db != manifest_sha
                    or sbs_db != lote["filas_sbs"]
                    or bcrp_db != lote["filas_bcrp"]
                    or tot_db != lote["filas_totales"]
                ):
                    raise ValueError(
                        f"Conflicto de integridad para {version_id}: metadatos almacenados difieren del paquete."
                    )
                cur.execute(
                    "SELECT COUNT(*) FROM fact_indicador_financiero WHERE version_id = %s",
                    (version_id,),
                )
                hechos_en_version = cur.fetchone()[0]
                if hechos_en_version == lote["filas_totales"]:
                    verificacion = verificar_carga_sql(conn)
                    return {
                        "version_id": version_id,
                        "manifest_sha256": manifest_sha,
                        "already_loaded": True,
                        **verificacion,
                    }

            cur.executemany(
                """
                INSERT INTO dim_banco (banco_id, nombre_banco, es_agregado_sistema, es_macro)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (banco_id) DO UPDATE SET
                    nombre_banco = EXCLUDED.nombre_banco,
                    es_agregado_sistema = EXCLUDED.es_agregado_sistema,
                    es_macro = EXCLUDED.es_macro
                """,
                lote["bancos"],
            )
            cur.executemany(
                """
                INSERT INTO dim_fecha (fecha_id, fecha, anio, trimestre, mes)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (fecha_id) DO UPDATE SET
                    fecha = EXCLUDED.fecha,
                    anio = EXCLUDED.anio,
                    trimestre = EXCLUDED.trimestre,
                    mes = EXCLUDED.mes
                """,
                lote["fechas"],
            )
            cur.executemany(
                """
                INSERT INTO dim_indicador (indicador_id, nombre_indicador, unidad, fuente)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (indicador_id) DO UPDATE SET
                    nombre_indicador = EXCLUDED.nombre_indicador,
                    unidad = EXCLUDED.unidad,
                    fuente = EXCLUDED.fuente
                """,
                lote["indicadores"],
            )
            cur.executemany(
                """
                INSERT INTO dim_tipo_credito (tipo_credito_id, nombre_tipo_credito, es_macro)
                VALUES (%s, %s, %s)
                ON CONFLICT (tipo_credito_id) DO UPDATE SET
                    nombre_tipo_credito = EXCLUDED.nombre_tipo_credito,
                    es_macro = EXCLUDED.es_macro
                """,
                lote["tipos_credito"],
            )
            cur.execute(
                """
                INSERT INTO etl_carga_version
                    (version_id, manifest_sha256, filas_sbs, filas_bcrp, filas_totales)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (version_id) DO NOTHING
                """,
                (
                    version_id,
                    manifest_sha,
                    lote["filas_sbs"],
                    lote["filas_bcrp"],
                    lote["filas_totales"],
                ),
            )
            cur.executemany(
                """
                INSERT INTO fact_indicador_financiero
                    (banco_id, fecha_id, indicador_id, tipo_credito_id, valor, version_id)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (banco_id, fecha_id, indicador_id, tipo_credito_id) DO UPDATE SET
                    valor = EXCLUDED.valor,
                    version_id = EXCLUDED.version_id,
                    actualizado_en = NOW()
                """,
                lote["hechos"],
            )

        verificacion = verificar_carga_sql(conn)
        return {
            "version_id": version_id,
            "manifest_sha256": manifest_sha,
            "already_loaded": False,
            **verificacion,
        }


def cargar_version(
    conn: psycopg.Connection,
    store: str | Path,
    version_id: str | None = None,
    ancla: Path = h.RAIZ_REPOSITORIO / h.MANIFIESTO_REFERENCIAS,
) -> dict:
    """Inicializa esquema si falta, prepara el lote y carga atómicamente en PostgreSQL."""
    inicializar_esquema(conn)
    resuelta = resolver_fuente_version(store, version_id=version_id, ancla=ancla)
    lote = preparar_lote_desde_version(resuelta)
    return _cargar_lote_en_transaccion(conn, lote)


def _construir_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m src.warehouse.loader",
        description="Carga y verificación del Data Warehouse PostgreSQL desde versiones publicadas.",
    )
    sub = parser.add_subparsers(dest="comando", required=True)

    p_load = sub.add_parser("load", help="Carga atómica e idempotente desde LATEST o --version.")
    p_load.add_argument("--store", required=True, help="Ruta raíz del almacén histórico publicado.")
    p_load.add_argument("--version", default=None, help="Identificador explícito v-HASH (opcional; por defecto LATEST).")
    p_load.add_argument("--dsn", default=None, help="DSN PostgreSQL (por defecto variable de entorno WAREHOUSE_DSN).")
    p_load.add_argument("--json", action="store_true", dest="como_json", help="Emitir resultado JSON esquema 1 en stdout.")

    p_verify = sub.add_parser("verify", help="Verifica conteos, nulos y anclas históricas en PostgreSQL.")
    p_verify.add_argument("--dsn", default=None, help="DSN PostgreSQL (por defecto variable de entorno WAREHOUSE_DSN).")
    p_verify.add_argument("--json", action="store_true", dest="como_json", help="Emitir resultado JSON esquema 1 en stdout.")

    return parser


def main(argv: list[str] | None = None) -> int:
    args = _construir_parser().parse_args(argv)
    try:
        with conectar(args.dsn) as conn:
            if args.comando == "load":
                resultado = cargar_version(conn, args.store, version_id=args.version)
                estado = "already-loaded" if resultado["already_loaded"] else "loaded"
                payload = {"schema_version": 1, "operation": "load", "status": estado, **resultado}
            else:
                with conn.transaction():
                    verificacion = verificar_carga_sql(conn)
                payload = {"schema_version": 1, "operation": "verify", "status": "verified", **verificacion}
    except Exception as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1

    if args.como_json:
        print(json.dumps(payload, ensure_ascii=False, allow_nan=False))
    else:
        print(json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
