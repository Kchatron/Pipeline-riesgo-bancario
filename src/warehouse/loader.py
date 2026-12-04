"""Cargador transaccional, linaje causal y reconciliación post-carga en PostgreSQL."""

import argparse
from contextlib import contextmanager
import csv
from datetime import date
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import re
import signal
import sys
import threading

import psycopg

from src.pipeline import historico as h, publicacion, versiones
from src.pipeline.contexto_publicacion import leer_json
from src.pipeline.validacion import COLUMNAS_HECHOS
from src.warehouse.db import (
    ENV_WAREHOUSE_DSN,
    EXIT_PERMANENTE,
    aplicar_timeouts_transaccion,
    clasificar_error_postgres,
    conectar,
    extraer_secretos_dsn,
    extraer_sqlstate_postgres,
    inicializar_esquema,
    resolver_timeouts_ms,
    sanitizar_secreto,
)


ESCALA_VALOR = Decimal("0.000001")
PATRON_SHA256 = re.compile(r"^[0-9a-f]{64}$")
CLAVE_ADVISORY_LOCK = "riesgo_bancario.warehouse.load"

# Invariantes de volumen sujetos a la ventana histórica cerrada 2023-01..2025-12 (36 meses):
#   SBS  = 36 meses × 6 entidades × 2 carteras × 3 indicadores = 1,296 hechos
#   BCRP = 36 meses × 3 series macroeconómicas                 =   108 hechos
# Si en una versión futura se habilitan periodos >= 2026-01, estos conteos deberán
# derivarse dinámicamente del calendario declarado en el manifiesto publicado.
VENTANA_CERRADA_DESCRIPCION = "2023-01..2025-12 (36 meses)"
FILAS_SBS_ESPERADAS = 1296
FILAS_BCRP_ESPERADAS = 108
FILAS_TOTALES_ESPERADAS = FILAS_SBS_ESPERADAS + FILAS_BCRP_ESPERADAS

EXIT_OBSOLETA = 3
EXIT_SIGTERM = 128 + int(signal.SIGTERM)
CLIENT_CONNECTION_CHECK_INTERVAL = "5s"


class _CancelacionSigterm(BaseException):
    """Interrupción controlada por SIGTERM tras enviar CancelRequest a PostgreSQL."""


@contextmanager
def _sesion_cancelable(conn: psycopg.Connection):
    """Fija client_connection_check_interval en la sesión e instala handler mínimo de SIGTERM."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                "SELECT set_config('client_connection_check_interval', %s, false)",
                (CLIENT_CONNECTION_CHECK_INTERVAL,),
            )

    estado = {"sigterm": False}
    en_hilo_principal = threading.current_thread() is threading.main_thread()
    anterior = None
    if en_hilo_principal:
        def _manejar_sigterm(_signum, _frame):
            estado["sigterm"] = True
            try:
                conn.cancel()
            except Exception:
                pass
            if conn.pgconn.transaction_status != psycopg.pq.TransactionStatus.ACTIVE:
                raise _CancelacionSigterm(
                    "Carga cancelada por SIGTERM tras enviar CancelRequest a PostgreSQL."
                )

        anterior = signal.signal(signal.SIGTERM, _manejar_sigterm)
    try:
        try:
            yield
        except psycopg.errors.QueryCanceled as error:
            if estado["sigterm"]:
                raise _CancelacionSigterm(
                    "Carga cancelada por SIGTERM tras enviar CancelRequest a PostgreSQL."
                ) from error
            raise
    finally:
        if en_hilo_principal and anterior is not None:
            signal.signal(signal.SIGTERM, anterior)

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


class VersionWarehouseObsoleta(ValueError):
    """Se intentó cargar una versión más antigua o divergente respecto al estado del warehouse."""

    exit_code = EXIT_OBSOLETA


def validar_sha256(valor: str, nombre: str = "expected_manifest_sha256") -> str:
    if not isinstance(valor, str) or PATRON_SHA256.fullmatch(valor) is None:
        raise ValueError(f"{nombre} debe ser un hash SHA-256 hexadecimal de 64 caracteres en minúsculas.")
    return valor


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
    *,
    expected_manifest_sha256: str | None = None,
    ancla: Path = h.RAIZ_REPOSITORIO / h.MANIFIESTO_REFERENCIAS,
) -> publicacion.VersionResuelta:
    """Resuelve, verifica y comprueba opcionalmente el hash esperado antes de iniciar carga."""
    if expected_manifest_sha256 is not None:
        validar_sha256(expected_manifest_sha256)

    store_path = Path(store).resolve()
    if version_id is None:
        resuelta = publicacion.resolver_latest(store_path, ancla)
        versiones.verificar_version(store_path, resuelta.version_id, ancla)
    else:
        versiones.verificar_version(store_path, version_id, ancla)
        raiz = versiones.ruta_version(store_path, version_id)
        manifiesto_sha = h.sha256((raiz / "manifest.json").read_bytes())
        payload = raiz / versiones.PAYLOAD
        resuelta = publicacion.VersionResuelta(
            version_id,
            manifiesto_sha,
            raiz,
            payload / h.RECOMPUESTOS[h.SBS],
            payload / h.RECOMPUESTOS[h.BCRP],
            payload / h.RECOMPUESTOS[h.MACRO],
            payload / h.FEATURES_RECONSTRUIDAS,
        )

    if expected_manifest_sha256 is not None and resuelta.manifest_sha256 != expected_manifest_sha256:
        raise ValueError(
            f"Hash de manifiesto no coincide para {resuelta.version_id}: "
            f"esperado={expected_manifest_sha256}, observado={resuelta.manifest_sha256}. "
            "No se inicia la carga."
        )
    return resuelta


def verificar_cadena_ancestros(
    store: str | Path,
    version_id: str,
    ancla: Path = h.RAIZ_REPOSITORIO / h.MANIFIESTO_REFERENCIAS,
) -> tuple[dict | None, list[tuple[str, str]]]:
    """Recorre publication_base verificando cada ancestro en disco; falla cerrado si falta alguno."""
    store_path = Path(store).resolve()
    visitados = {version_id}
    raiz = versiones.ruta_version(store_path, version_id)
    if not (raiz / "manifest.json").is_file():
        raise ValueError(f"Falta el manifiesto de la versión {version_id}; fallo cerrado.")
    datos_raiz = versiones.verificar_version(store_path, version_id, ancla)
    publication_base_directa = datos_raiz.get("publication_base")

    ancestros: list[tuple[str, str]] = []
    base = publication_base_directa
    while base is not None:
        anc_id = base["version_id"]
        anc_sha_esperado = base["manifest_sha256"]
        if anc_id in visitados:
            raise ValueError(f"Ciclo detectado en cadena publication_base en {anc_id}; fallo cerrado.")
        visitados.add(anc_id)

        ruta_anc = versiones.ruta_version(store_path, anc_id)
        ruta_man = ruta_anc / "manifest.json"
        if not ruta_anc.is_dir() or not ruta_man.is_file():
            raise ValueError(
                f"Falta el manifiesto del ancestro {anc_id} requerido por la cadena de {version_id}; fallo cerrado."
            )
        man_bytes = ruta_man.read_bytes()
        anc_sha_real = h.sha256(man_bytes)
        if anc_sha_real != anc_sha_esperado:
            raise ValueError(
                f"Hash del ancestro {anc_id} no coincide con publication_base "
                f"(esperado={anc_sha_esperado}, real={anc_sha_real}); fallo cerrado."
            )
        datos_anc = versiones.verificar_version(store_path, anc_id, ancla)
        man_json = leer_json(man_bytes)
        if man_json.get("version_id") != anc_id:
            raise ValueError(f"Identidad interna corrupta en manifiesto del ancestro {anc_id}.")
        ancestros.append((anc_id, anc_sha_real))
        base = datos_anc.get("publication_base")

    return publication_base_directa, ancestros


def preparar_lote_desde_version(
    resuelta: publicacion.VersionResuelta,
    *,
    store: str | Path | None = None,
    ancla: Path = h.RAIZ_REPOSITORIO / h.MANIFIESTO_REFERENCIAS,
) -> dict:
    """Lee, valida catálogos/conteos y verifica la cadena publication_base en disco."""
    store_path = Path(store).resolve() if store is not None else resuelta.root.parents[1]
    pub_base, ancestros = verificar_cadena_ancestros(store_path, resuelta.version_id, ancla)

    hechos_sbs = _leer_hechos_csv(resuelta.sbs, "SBS")
    hechos_bcrp = _leer_hechos_csv(resuelta.bcrp_largo, "BCRP")

    if len(hechos_sbs) != FILAS_SBS_ESPERADAS:
        raise ValueError(
            f"Conteo SBS inesperado para ventana {VENTANA_CERRADA_DESCRIPCION}: "
            f"{len(hechos_sbs)} (esperado {FILAS_SBS_ESPERADAS})."
        )
    if len(hechos_bcrp) != FILAS_BCRP_ESPERADAS:
        raise ValueError(
            f"Conteo BCRP inesperado para ventana {VENTANA_CERRADA_DESCRIPCION}: "
            f"{len(hechos_bcrp)} (esperado {FILAS_BCRP_ESPERADAS})."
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

    return {
        "store": store_path,
        "ancla": ancla,
        "version_id": resuelta.version_id,
        "manifest_sha256": resuelta.manifest_sha256,
        "publication_base": pub_base,
        "ancestros": ancestros,
        "bancos": bancos,
        "fechas": fechas,
        "indicadores": indicadores,
        "tipos_credito": tipos_credito,
        "hechos_base": hechos,
        "filas_sbs": len(hechos_sbs),
        "filas_bcrp": len(hechos_bcrp),
        "filas_totales": len(hechos),
    }


def verificar_carga_sql(conn: psycopg.Connection) -> dict:
    """Verifica en PostgreSQL invariantes globales: conteos 2023-2025, 0 nulos, puntero y anclas."""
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
            SELECT current_version_id, current_manifest_sha256
            FROM etl_warehouse_estado
            WHERE id = TRUE
            """
        )
        puntero = cur.fetchone()

    filas_sbs = int(por_fuente.get("SBS", 0))
    filas_bcrp = int(por_fuente.get("BCRP", 0))
    filas_totales = filas_sbs + filas_bcrp

    if filas_sbs != FILAS_SBS_ESPERADAS or filas_bcrp != FILAS_BCRP_ESPERADAS:
        raise ValueError(
            f"Conteos inválidos en warehouse ({VENTANA_CERRADA_DESCRIPCION}): "
            f"SBS={filas_sbs} (esperado {FILAS_SBS_ESPERADAS}), "
            f"BCRP={filas_bcrp} (esperado {FILAS_BCRP_ESPERADAS})."
        )
    if nulos != 0:
        raise ValueError(f"Se detectaron {nulos} valores nulos en fact_indicador_financiero.")
    if puntero is None:
        raise ValueError("etl_warehouse_estado no contiene una versión activa registrada.")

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
        "current_version_id": puntero[0],
        "current_manifest_sha256": puntero[1],
    }


def verificar_reconciliacion_sql(conn: psycopg.Connection, lote: dict) -> dict:
    """Reconcilia igualdad exacta del conjunto de claves y diferencia simétrica (clave, valor) = 0."""
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TEMP TABLE IF NOT EXISTS _staging_reconciliacion_lote (
                banco_id TEXT NOT NULL,
                fecha_id CHAR(7) NOT NULL,
                indicador_id TEXT NOT NULL,
                tipo_credito_id TEXT NOT NULL,
                valor NUMERIC(18, 6) NOT NULL
            ) ON COMMIT DROP
            """
        )
        cur.execute("TRUNCATE TABLE _staging_reconciliacion_lote")
        cur.executemany(
            """
            INSERT INTO _staging_reconciliacion_lote
                (banco_id, fecha_id, indicador_id, tipo_credito_id, valor)
            VALUES (%s, %s, %s, %s, %s)
            """,
            lote["hechos_base"],
        )

        # 1. Igualdad exacta de conjunto de claves (detecta filas extra que UPSERT no borra y filas faltantes).
        cur.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM (
                    SELECT banco_id, fecha_id, indicador_id, tipo_credito_id
                    FROM fact_indicador_financiero
                    EXCEPT
                    SELECT banco_id, fecha_id, indicador_id, tipo_credito_id
                    FROM _staging_reconciliacion_lote
                ) AS extra_wh),
                (SELECT COUNT(*) FROM (
                    SELECT banco_id, fecha_id, indicador_id, tipo_credito_id
                    FROM _staging_reconciliacion_lote
                    EXCEPT
                    SELECT banco_id, fecha_id, indicador_id, tipo_credito_id
                    FROM fact_indicador_financiero
                ) AS faltantes_wh)
            """
        )
        claves_extra_wh, claves_faltantes_wh = cur.fetchone()
        if claves_extra_wh != 0 or claves_faltantes_wh != 0:
            raise ValueError(
                f"Conjunto de claves desalineado entre versión {lote['version_id']} y warehouse: "
                f"claves_extra_en_warehouse={claves_extra_wh}, claves_faltantes_en_warehouse={claves_faltantes_wh}."
            )

        # 2. Diferencia simétrica de (clave, valor) entre la versión y el warehouse.
        cur.execute(
            """
            SELECT COUNT(*) FROM (
                (SELECT banco_id, fecha_id, indicador_id, tipo_credito_id, valor
                 FROM fact_indicador_financiero
                 EXCEPT
                 SELECT banco_id, fecha_id, indicador_id, tipo_credito_id, valor
                 FROM _staging_reconciliacion_lote)
                UNION ALL
                (SELECT banco_id, fecha_id, indicador_id, tipo_credito_id, valor
                 FROM _staging_reconciliacion_lote
                 EXCEPT
                 SELECT banco_id, fecha_id, indicador_id, tipo_credito_id, valor
                 FROM fact_indicador_financiero)
            ) AS diff_simetrica
            """
        )
        diff_contenido = int(cur.fetchone()[0])
        if diff_contenido != 0:
            raise ValueError(
                f"Reconciliación de contenido fallida para {lote['version_id']}: "
                f"diferencia_simetrica_clave_valor={diff_contenido}."
            )

    invariantes = verificar_carga_sql(conn)
    return {
        **invariantes,
        "claves_extra_warehouse": 0,
        "claves_faltantes_warehouse": 0,
        "diferencia_simetrica_contenido": 0,
    }


def _validar_transicion_causal(
    store: Path,
    ancla: Path,
    current_version_id: str | None,
    current_manifest_sha: str | None,
    lote: dict,
) -> None:
    if current_version_id is None:
        return

    ancestros_dict = dict(lote["ancestros"])
    if current_version_id in ancestros_dict:
        if ancestros_dict[current_version_id] != current_manifest_sha:
            raise ValueError(
                f"Inconsistencia de hash para la versión previa del warehouse {current_version_id}: "
                f"en_db={current_manifest_sha}, en_cadena={ancestros_dict[current_version_id]}."
            )
        return

    # current_version_id no es ancestro de la versión solicitada: verificamos la cadena
    # de current_version_id (fallando cerrado si falta algún manifiesto) antes de clasificar
    # como versión más antigua o rama divergente.
    _, ancestros_actual = verificar_cadena_ancestros(store, current_version_id, ancla)
    ancestros_actual_ids = {vid for vid, _ in ancestros_actual}
    if lote["version_id"] in ancestros_actual_ids:
        raise VersionWarehouseObsoleta(
            f"Versión obsoleta rechazada: {lote['version_id']} es más antigua que la versión activa "
            f"del warehouse ({current_version_id}). No se retrocede el estado."
        )
    raise VersionWarehouseObsoleta(
        f"Versión divergente rechazada: {lote['version_id']} no desciende de la versión activa "
        f"del warehouse ({current_version_id})."
    )


def _cargar_lote_en_transaccion(conn: psycopg.Connection, lote: dict) -> dict:
    version_id = lote["version_id"]
    manifest_sha = lote["manifest_sha256"]
    pub_base = lote["publication_base"]
    pub_base_ver = pub_base["version_id"] if pub_base is not None else None
    pub_base_sha = pub_base["manifest_sha256"] if pub_base is not None else None

    with conn.transaction():
        with conn.cursor() as cur:
            # 0. Fijar timeouts transaccionales (SET LOCAL vía set_config) antes del advisory lock.
            aplicar_timeouts_transaccion(cur)

            # 1. Serializar todos los escritores al warehouse antes de leer el puntero activo.
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (CLAVE_ADVISORY_LOCK,))

            # 2. Leer el puntero activo del warehouse DESPUÉS de adquirir el advisory lock.
            cur.execute(
                """
                SELECT current_version_id, current_manifest_sha256
                FROM etl_warehouse_estado
                WHERE id = TRUE
                FOR UPDATE
                """
            )
            puntero = cur.fetchone()
            current_version_id = puntero[0] if puntero is not None else None
            current_manifest_sha = puntero[1] if puntero is not None else None

            # 3. Si la versión solicitada ya es la cabeza activa, verificar reconciliación e idempotencia.
            if current_version_id == version_id:
                if current_manifest_sha != manifest_sha:
                    raise ValueError(
                        f"Conflicto de integridad para {version_id}: el hash activo en "
                        f"etl_warehouse_estado ({current_manifest_sha}) difiere del paquete ({manifest_sha})."
                    )
                cur.execute(
                    """
                    SELECT previous_warehouse_version_id, publication_base_version_id
                    FROM etl_carga_version
                    WHERE version_id = %s
                    """,
                    (version_id,),
                )
                fila_hist = cur.fetchone()
                reconciliacion = verificar_reconciliacion_sql(conn, lote)
                return {
                    "version_id": version_id,
                    "manifest_sha256": manifest_sha,
                    "already_loaded": True,
                    "previous_warehouse_version_id": fila_hist[0] if fila_hist else None,
                    "publication_base_version_id": fila_hist[1] if fila_hist else pub_base_ver,
                    "filas_insertadas": 0,
                    "filas_actualizadas": 0,
                    "filas_sin_cambio": lote["filas_totales"],
                    **reconciliacion,
                }

            # 4. Validar transición causal hacia adelante (rechaza versiones antiguas o divergentes).
            _validar_transicion_causal(
                lote["store"], lote["ancla"], current_version_id, current_manifest_sha, lote
            )

            # Si una versión ya figurara en etl_carga_version sin ser la cabeza activa, sería una regresión.
            cur.execute("SELECT 1 FROM etl_carga_version WHERE version_id = %s", (version_id,))
            if cur.fetchone() is not None:
                raise VersionWarehouseObsoleta(
                    f"La versión {version_id} ya fue cargada anteriormente y superada por {current_version_id}."
                )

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

            # Insertar registro de versión antes de hechos para satisfacer FK de fact_indicador_financiero;
            # los contadores exactos se actualizan inmediatamente tras el UPSERT condicional.
            cur.execute(
                """
                INSERT INTO etl_carga_version (
                    version_id,
                    manifest_sha256,
                    previous_warehouse_version_id,
                    publication_base_version_id,
                    publication_base_manifest_sha256,
                    filas_sbs,
                    filas_bcrp,
                    filas_totales,
                    filas_insertadas,
                    filas_actualizadas,
                    filas_sin_cambio
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 0, 0, %s)
                """,
                (
                    version_id,
                    manifest_sha,
                    current_version_id,
                    pub_base_ver,
                    pub_base_sha,
                    lote["filas_sbs"],
                    lote["filas_bcrp"],
                    lote["filas_totales"],
                    lote["filas_totales"],
                ),
            )

            # UPSERT condicional: solo muta valor, version_id y actualizado_en si valor realmente cambió.
            cur.execute(
                """
                CREATE TEMP TABLE IF NOT EXISTS _staging_upsert_lote (
                    banco_id TEXT NOT NULL,
                    fecha_id CHAR(7) NOT NULL,
                    indicador_id TEXT NOT NULL,
                    tipo_credito_id TEXT NOT NULL,
                    valor NUMERIC(18, 6) NOT NULL
                ) ON COMMIT DROP
                """
            )
            cur.execute("TRUNCATE TABLE _staging_upsert_lote")
            cur.executemany(
                """
                INSERT INTO _staging_upsert_lote
                    (banco_id, fecha_id, indicador_id, tipo_credito_id, valor)
                VALUES (%s, %s, %s, %s, %s)
                """,
                lote["hechos_base"],
            )
            cur.execute(
                """
                WITH afectadas AS (
                    INSERT INTO fact_indicador_financiero
                        (banco_id, fecha_id, indicador_id, tipo_credito_id, valor, version_id)
                    SELECT banco_id, fecha_id, indicador_id, tipo_credito_id, valor, %s
                    FROM _staging_upsert_lote
                    ON CONFLICT (banco_id, fecha_id, indicador_id, tipo_credito_id) DO UPDATE SET
                        valor = EXCLUDED.valor,
                        version_id = EXCLUDED.version_id,
                        actualizado_en = NOW()
                    WHERE fact_indicador_financiero.valor IS DISTINCT FROM EXCLUDED.valor
                    RETURNING (xmax = 0) AS es_insercion
                )
                SELECT
                    COALESCE(SUM(CASE WHEN es_insercion THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN NOT es_insercion THEN 1 ELSE 0 END), 0)
                FROM afectadas
                """,
                (version_id,),
            )
            filas_insertadas, filas_actualizadas = (int(x) for x in cur.fetchone())
            filas_sin_cambio = lote["filas_totales"] - filas_insertadas - filas_actualizadas

            cur.execute(
                """
                UPDATE etl_carga_version
                SET filas_insertadas = %s,
                    filas_actualizadas = %s,
                    filas_sin_cambio = %s
                WHERE version_id = %s
                """,
                (filas_insertadas, filas_actualizadas, filas_sin_cambio, version_id),
            )

            cur.execute(
                """
                INSERT INTO etl_warehouse_estado
                    (id, current_version_id, current_manifest_sha256, actualizado_en)
                VALUES (TRUE, %s, %s, NOW())
                ON CONFLICT (id) DO UPDATE SET
                    current_version_id = EXCLUDED.current_version_id,
                    current_manifest_sha256 = EXCLUDED.current_manifest_sha256,
                    actualizado_en = NOW()
                """,
                (version_id, manifest_sha),
            )

            # 5. Compuerta post-carga obligatoria antes de confirmar (COMMIT).
            reconciliacion = verificar_reconciliacion_sql(conn, lote)

    return {
        "version_id": version_id,
        "manifest_sha256": manifest_sha,
        "already_loaded": False,
        "previous_warehouse_version_id": current_version_id,
        "publication_base_version_id": pub_base_ver,
        "filas_insertadas": filas_insertadas,
        "filas_actualizadas": filas_actualizadas,
        "filas_sin_cambio": filas_sin_cambio,
        **reconciliacion,
    }


def cargar_version(
    conn: psycopg.Connection,
    store: str | Path,
    version_id: str | None = None,
    *,
    expected_manifest_sha256: str | None = None,
    ancla: Path = h.RAIZ_REPOSITORIO / h.MANIFIESTO_REFERENCIAS,
) -> dict:
    """Valida hash esperado y lote antes de escribir; inicializa esquema y carga atómicamente."""
    resuelta = resolver_fuente_version(
        store,
        version_id=version_id,
        expected_manifest_sha256=expected_manifest_sha256,
        ancla=ancla,
    )
    lote = preparar_lote_desde_version(resuelta, store=store, ancla=ancla)
    inicializar_esquema(conn)
    return _cargar_lote_en_transaccion(conn, lote)


def _construir_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m src.warehouse.loader",
        description="Carga transaccional, linaje causal y reconciliación del Data Warehouse PostgreSQL.",
    )
    sub = parser.add_subparsers(dest="comando", required=True)

    p_load = sub.add_parser("load", help="Carga atómica e idempotente desde LATEST o --version.")
    p_load.add_argument("--store", required=True, help="Ruta raíz del almacén histórico publicado.")
    p_load.add_argument("--version", default=None, help="Identificador explícito v-HASH (opcional; por defecto LATEST).")
    p_load.add_argument(
        "--expected-manifest-sha256",
        default=None,
        help="SHA-256 esperado del manifest.json del paquete; aborta antes de tocar PostgreSQL si no coincide.",
    )
    p_load.add_argument("--dsn", default=None, help="DSN PostgreSQL (por defecto variable de entorno WAREHOUSE_DSN).")
    p_load.add_argument("--json", action="store_true", dest="como_json", help="Emitir resultado JSON esquema 1 en stdout.")

    p_verify = sub.add_parser("verify", help="Verifica invariantes o reconcilia contra una versión publicada.")
    p_verify.add_argument("--store", default=None, help="Almacén histórico opcional para reconciliar contenido exacto.")
    p_verify.add_argument("--version", default=None, help="Versión v-HASH opcional cuando se indica --store.")
    p_verify.add_argument("--dsn", default=None, help="DSN PostgreSQL (por defecto variable de entorno WAREHOUSE_DSN).")
    p_verify.add_argument("--json", action="store_true", dest="como_json", help="Emitir resultado JSON esquema 1 en stdout.")

    return parser


def _emitir_error_cli(
    *,
    como_json: bool,
    operacion: str,
    codigo: int,
    es_transitorio: bool,
    sqlstate: str | None,
    mensaje: str,
    secretos: tuple[str | None, ...],
) -> None:
    mensaje_limpio = sanitizar_secreto(mensaje, *secretos)
    if como_json:
        payload_error = {
            "schema_version": 1,
            "operation": operacion,
            "status": "error",
            "exit_code": codigo,
            "transient": es_transitorio,
            "sqlstate": sqlstate,
            "error": mensaje_limpio,
        }
        salida_err = json.dumps(payload_error, ensure_ascii=False, allow_nan=False)
        print(sanitizar_secreto(salida_err, *secretos), file=sys.stderr)
    else:
        print(f"Error: {mensaje_limpio}", file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    args = _construir_parser().parse_args(argv)
    dsn_usado = args.dsn if args.dsn is not None else os.environ.get(ENV_WAREHOUSE_DSN)
    secretos = (
        *extraer_secretos_dsn(dsn_usado),
        *extraer_secretos_dsn(os.environ.get(ENV_WAREHOUSE_DSN)),
        os.environ.get("PGPASSWORD"),
    )

    try:
        # Validar variables de timeout antes de abrir conexión a PostgreSQL (1 solo intento por CLI).
        resolver_timeouts_ms()
        if args.comando == "load":
            # Validar manifiesto esperado, cadena de ancestros y lote ANTES de conectar a PostgreSQL.
            resuelta = resolver_fuente_version(
                args.store,
                version_id=args.version,
                expected_manifest_sha256=args.expected_manifest_sha256,
            )
            lote = preparar_lote_desde_version(resuelta, store=args.store)
            with conectar(args.dsn) as conn:
                with _sesion_cancelable(conn):
                    inicializar_esquema(conn)
                    resultado = _cargar_lote_en_transaccion(conn, lote)
            estado = "already-loaded" if resultado["already_loaded"] else "loaded"
            payload = {"schema_version": 1, "operation": "load", "status": estado, **resultado}
        else:
            if args.version is not None and args.store is None:
                raise ValueError("--version en verify requiere especificar --store.")
            lote = None
            if args.store is not None:
                resuelta = resolver_fuente_version(args.store, version_id=args.version)
                lote = preparar_lote_desde_version(resuelta, store=args.store)
            with conectar(args.dsn) as conn:
                with _sesion_cancelable(conn):
                    with conn.transaction():
                        with conn.cursor() as cur:
                            aplicar_timeouts_transaccion(cur)
                        if lote is not None:
                            verificacion = verificar_reconciliacion_sql(conn, lote)
                        else:
                            verificacion = verificar_carga_sql(conn)
            payload = {"schema_version": 1, "operation": "verify", "status": "verified", **verificacion}
    except _CancelacionSigterm as error:
        _emitir_error_cli(
            como_json=args.como_json,
            operacion=args.comando,
            codigo=EXIT_SIGTERM,
            es_transitorio=False,
            sqlstate="57014",
            mensaje=str(error),
            secretos=secretos,
        )
        return EXIT_SIGTERM
    except VersionWarehouseObsoleta as error:
        _emitir_error_cli(
            como_json=args.como_json,
            operacion=args.comando,
            codigo=EXIT_OBSOLETA,
            es_transitorio=False,
            sqlstate=None,
            mensaje=str(error),
            secretos=secretos,
        )
        return EXIT_OBSOLETA
    except psycopg.Error as error:
        es_transitorio, codigo, mensaje = clasificar_error_postgres(error, dsn=dsn_usado)
        sqlstate = extraer_sqlstate_postgres(error, dsn=dsn_usado)
        _emitir_error_cli(
            como_json=args.como_json,
            operacion=args.comando,
            codigo=codigo,
            es_transitorio=es_transitorio,
            sqlstate=sqlstate,
            mensaje=mensaje,
            secretos=secretos,
        )
        return codigo
    except Exception as error:
        _emitir_error_cli(
            como_json=args.como_json,
            operacion=args.comando,
            codigo=EXIT_PERMANENTE,
            es_transitorio=False,
            sqlstate=None,
            mensaje=str(error),
            secretos=secretos,
        )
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
