"""Conexión segura, clasificación SQLSTATE, sanitización de secretos y esquema PostgreSQL."""

import json
import os
from pathlib import Path
import re
import sys
import time
from urllib.parse import unquote, urlsplit

import psycopg


ENV_WAREHOUSE_DSN = "WAREHOUSE_DSN"
RUTA_SCHEMA = Path(__file__).resolve().with_name("schema.sql")
RUTA_VIEWS = Path(__file__).resolve().with_name("views.sql")
TABLAS_ESQUEMA = (
    "dim_banco",
    "dim_fecha",
    "dim_indicador",
    "dim_tipo_credito",
    "etl_carga_version",
    "etl_warehouse_estado",
    "fact_indicador_financiero",
)
VISTAS_ESQUEMA = (
    "vw_macro_mensual",
    "vw_panel_5_bancos_macro_mensual",
    "vw_panel_5_bancos_mensual",
    "vw_panel_bancario_macro_mensual",
    "vw_panel_bancario_mensual",
)
CONSTRAINT_UNICIDAD_FACT = "uq_fact_indicador_grano"

EXIT_PERMANENTE = 1
EXIT_TRANSITORIO = 5

# Códigos SQLSTATE oficiales de PostgreSQL para fallos transitorios de conexión/arranque/bloqueo.
SQLSTATES_TRANSITORIOS = frozenset({
    "08000",  # connection_exception
    "08001",  # sqlclient_unable_to_establish_sqlconnection
    "08003",  # connection_does_not_exist
    "08004",  # sqlserver_rejected_establishment_of_sqlconnection
    "08006",  # connection_failure
    "08007",  # transaction_resolution_unknown
    "40001",  # serialization_failure
    "40P01",  # deadlock_detected
    "53300",  # too_many_connections
    "55P03",  # lock_not_available
    "57P01",  # admin_shutdown
    "57P02",  # crash_shutdown
    "57P03",  # cannot_connect_now (server starting up)
})

# Pistas en errores cliente libpq cuando aún no existe sqlstate del servidor.
_PATRONES_LIBPQ_PERMANENTES = (
    "password authentication failed",
    "authentication failed",
    "no password supplied",
    "fe_sendauth",
    "does not exist",
    "invalid connection option",
    "invalid dsn",
    "invalid uri",
    'missing "="',
)
_PATRONES_LIBPQ_TRANSITORIOS = (
    "connection refused",
    "could not connect",
    "timeout expired",
    "server closed the connection unexpectedly",
    "network is unreachable",
    "no route to host",
    "connection reset",
    "connection is closed",
    "terminating connection",
    "temporary failure in name resolution",
    "could not translate host name",
)

_RE_URI_CREDENCIAL = re.compile(r"(postgres(?:ql)?://[^:/@\s]+:)([^@\s]+)(@)", re.IGNORECASE)
_RE_KV_PASSWORD = re.compile(r"(\b(?:password|PGPASSWORD)\s*=\s*)(?:'[^']*'|\"[^\"]*\"|\S+)", re.IGNORECASE)
_RE_KV_PASSWORD_CAPTURA = re.compile(r"\bpassword\s*=\s*(?:'([^']*)'|\"([^\"]*)\"|(\S+))", re.IGNORECASE)


class ErrorWarehousePermanente(RuntimeError):
    """Fallo permanente de configuración, autenticación, base inexistente o integridad (código 1)."""

    exit_code = EXIT_PERMANENTE


class ErrorWarehouseTransitorio(RuntimeError):
    """Fallo transitorio de red o disponibilidad de PostgreSQL apto para reintento (código 5)."""

    exit_code = EXIT_TRANSITORIO


def extraer_secretos_dsn(dsn: str | None) -> tuple[str, ...]:
    """Extrae posibles contraseñas presentes en un DSN URI o key=value para redacción posterior."""
    if not isinstance(dsn, str) or not dsn:
        return ()
    hallados = []
    try:
        partes = urlsplit(dsn.strip())
        if partes.password:
            hallados.append(partes.password)
            decodificada = unquote(partes.password)
            if decodificada != partes.password:
                hallados.append(decodificada)
    except ValueError:
        pass
    for coincidencia in _RE_URI_CREDENCIAL.finditer(dsn):
        cruda = coincidencia.group(2)
        hallados.append(cruda)
        decodificada = unquote(cruda)
        if decodificada != cruda:
            hallados.append(decodificada)
    for coincidencia in _RE_KV_PASSWORD_CAPTURA.finditer(dsn):
        valor = next((g for g in coincidencia.groups() if g), None)
        if valor:
            hallados.append(valor)
    # Ordenar de mayor a menor longitud evita reemplazos parciales si hay subcadenas.
    unicos = sorted({s for s in hallados if s}, key=len, reverse=True)
    return tuple(unicos)


def sanitizar_secreto(texto: str, *secretos: str | None) -> str:
    """Elimina cualquier contraseña en URIs, pares password= o valores literales conocidos."""
    limpio = str(texto)
    limpio = _RE_URI_CREDENCIAL.sub(r"\1***\3", limpio)
    limpio = _RE_KV_PASSWORD.sub(r"\1***", limpio)
    for secreto in secretos:
        if isinstance(secreto, str) and secreto:
            limpio = limpio.replace(secreto, "***")
    return limpio


def _inferir_sqlstate_handshake_libpq(mensaje_inferior: str) -> str | None:
    """Normaliza errores de handshake libpq (donde PGresult es nulo) a su SQLSTATE oficial."""
    if "password authentication failed" in mensaje_inferior:
        return "28P01"
    if any(p in mensaje_inferior for p in ("authentication failed", "no password supplied", "fe_sendauth")):
        return "28000"
    if "does not exist" in mensaje_inferior and "database" in mensaje_inferior:
        return "3D000"
    if "the database system is starting up" in mensaje_inferior:
        return "57P03"
    if "too many clients already" in mensaje_inferior:
        return "53300"
    if any(
        p in mensaje_inferior
        for p in (
            "connection refused",
            "could not connect",
            "timeout expired",
            "network is unreachable",
            "no route to host",
            "temporary failure in name resolution",
            "could not translate host name",
        )
    ):
        return "08001"
    if any(
        p in mensaje_inferior
        for p in (
            "server closed the connection unexpectedly",
            "connection reset",
            "connection is closed",
            "terminating connection",
        )
    ):
        return "08006"
    return None


def clasificar_error_postgres(
    exc: BaseException,
    dsn: str | None = None,
) -> tuple[bool, int, str]:
    """Clasifica un error PostgreSQL por SQLSTATE y devuelve (es_transitorio, exit_code, mensaje_seguro)."""
    secretos_env = extraer_secretos_dsn(os.environ.get(ENV_WAREHOUSE_DSN))
    secretos = (*extraer_secretos_dsn(dsn), *secretos_env, os.environ.get("PGPASSWORD"))
    mensaje_seguro = sanitizar_secreto(str(exc), *secretos)
    sqlstate = getattr(exc, "sqlstate", None)

    if not sqlstate and isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError)):
        sqlstate = _inferir_sqlstate_handshake_libpq(mensaje_seguro.lower())

    if isinstance(sqlstate, str) and sqlstate:
        # 28xxx = Invalid Authorization Specification (p. ej. 28P01 auth fallida)
        # 3D000 = Invalid Catalog Name (base de datos inexistente)
        if sqlstate.startswith("28") or sqlstate == "3D000":
            return False, EXIT_PERMANENTE, f"[SQLSTATE {sqlstate}] {mensaje_seguro}"
        if sqlstate in SQLSTATES_TRANSITORIOS:
            return True, EXIT_TRANSITORIO, f"[SQLSTATE {sqlstate}] {mensaje_seguro}"
        return False, EXIT_PERMANENTE, f"[SQLSTATE {sqlstate}] {mensaje_seguro}"

    if isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError)):
        inferior = mensaje_seguro.lower()
        if any(patron in inferior for patron in _PATRONES_LIBPQ_PERMANENTES):
            return False, EXIT_PERMANENTE, mensaje_seguro
        if any(patron in inferior for patron in _PATRONES_LIBPQ_TRANSITORIOS):
            return True, EXIT_TRANSITORIO, mensaje_seguro

    return False, EXIT_PERMANENTE, mensaje_seguro


def ejecutar_con_reintentos(
    operacion,
    *,
    max_intentos: int = 3,
    espera_segundos: float = 0.0,
    dsn: str | None = None,
):
    """Reintenta exclusivamente ante fallos transitorios de PostgreSQL; aborta en permanentes."""
    if max_intentos < 1:
        raise ValueError("max_intentos debe ser >= 1.")
    intento = 0
    while True:
        intento += 1
        try:
            return operacion()
        except psycopg.Error as exc:
            es_transitorio, _, mensaje_seguro = clasificar_error_postgres(exc, dsn=dsn)
            if not es_transitorio:
                raise ErrorWarehousePermanente(mensaje_seguro) from None
            if intento >= max_intentos:
                raise ErrorWarehouseTransitorio(mensaje_seguro) from None
            if espera_segundos > 0:
                time.sleep(espera_segundos)


def leer_schema_sql() -> str:
    """Lee el DDL versionado del esquema estrella desde el paquete."""
    contenido = RUTA_SCHEMA.read_text(encoding="utf-8")
    if not contenido.strip():
        raise ValueError(f"El archivo DDL está vacío: {RUTA_SCHEMA}")
    return contenido


def leer_views_sql() -> str:
    """Lee el DDL de vistas analíticas (solo CREATE OR REPLACE VIEW) desde el paquete."""
    contenido = RUTA_VIEWS.read_text(encoding="utf-8")
    if not contenido.strip():
        raise ValueError(f"El archivo de vistas está vacío: {RUTA_VIEWS}")
    return contenido


def resolver_dsn(dsn: str | None = None) -> str:
    """Obtiene el DSN del warehouse desde argumento explícito o WAREHOUSE_DSN."""
    valor = dsn if dsn is not None else os.environ.get(ENV_WAREHOUSE_DSN)
    if not isinstance(valor, str) or not valor.strip():
        raise ValueError(
            f"Falta el DSN del Data Warehouse: pase --dsn o defina la variable de entorno {ENV_WAREHOUSE_DSN}."
        )
    return valor.strip()


def conectar(dsn: str | None = None, *, connect_timeout: int = 10) -> psycopg.Connection:
    """Abre una conexión PostgreSQL con transacciones explícitas (autocommit=False)."""
    dsn_resuelto = resolver_dsn(dsn)
    return psycopg.connect(dsn_resuelto, connect_timeout=connect_timeout, autocommit=False)


def inicializar_esquema(conn: psycopg.Connection) -> tuple[str, ...]:
    """Aplica schema.sql (migración en línea) y views.sql de forma atómica e idempotente."""
    ddl = leer_schema_sql()
    vistas = leer_views_sql()
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(ddl)
            cur.execute(vistas)
        estado = verificar_esquema(conn)
        if not estado["completo"]:
            raise ValueError(f"Esquema incompleto tras inicialización: {estado}")
    return TABLAS_ESQUEMA


def verificar_esquema(conn: psycopg.Connection) -> dict:
    """Comprueba tablas, vistas, columnas migradas, UNIQUE del grano y FKs reales en PostgreSQL."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'public'
              AND table_type = 'BASE TABLE'
            ORDER BY table_name
            """
        )
        tablas_presentes = {fila[0] for fila in cur.fetchall()}

        cur.execute(
            """
            SELECT table_name
            FROM information_schema.views
            WHERE table_schema = 'public'
            ORDER BY table_name
            """
        )
        vistas_presentes = {fila[0] for fila in cur.fetchall()}

        cur.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = 'etl_carga_version'
            """
        )
        columnas_carga = {fila[0] for fila in cur.fetchall()}

        cur.execute(
            """
            SELECT conname, contype
            FROM pg_constraint
            WHERE conrelid = to_regclass('public.fact_indicador_financiero')
            ORDER BY conname
            """
        )
        restricciones_fact = cur.fetchall()

    columnas_migracion_requeridas = {
        "previous_warehouse_version_id",
        "publication_base_version_id",
        "publication_base_manifest_sha256",
        "filas_insertadas",
        "filas_actualizadas",
        "filas_sin_cambio",
    }
    faltantes = sorted(set(TABLAS_ESQUEMA) - tablas_presentes)
    vistas_faltantes = sorted(set(VISTAS_ESQUEMA) - vistas_presentes)
    columnas_faltantes = sorted(columnas_migracion_requeridas - columnas_carga)
    tiene_unicidad = any(
        nombre == CONSTRAINT_UNICIDAD_FACT and tipo == "u"
        for nombre, tipo in restricciones_fact
    )
    claves_foraneas = sorted(
        nombre for nombre, tipo in restricciones_fact if tipo == "f"
    )
    completo = (
        not faltantes
        and not vistas_faltantes
        and not columnas_faltantes
        and tiene_unicidad
        and len(claves_foraneas) == 5
    )
    return {
        "completo": completo,
        "tablas_presentes": sorted(tablas_presentes & set(TABLAS_ESQUEMA)),
        "tablas_faltantes": faltantes,
        "vistas_presentes": sorted(vistas_presentes & set(VISTAS_ESQUEMA)),
        "vistas_faltantes": vistas_faltantes,
        "columnas_migracion_faltantes": columnas_faltantes,
        "tiene_unicidad_grano": tiene_unicidad,
        "claves_foraneas_fact": claves_foraneas,
    }


def main() -> int:
    """Inicializa y verifica el esquema estrella usando WAREHOUSE_DSN."""
    dsn = os.environ.get(ENV_WAREHOUSE_DSN)
    try:
        with conectar(dsn) as conn:
            inicializar_esquema(conn)
            with conn.transaction():
                estado = verificar_esquema(conn)
    except psycopg.Error as exc:
        _, codigo, mensaje = clasificar_error_postgres(exc, dsn=dsn)
        print(f"Error: {mensaje}", file=sys.stderr)
        return codigo
    except Exception as exc:
        mensaje = sanitizar_secreto(str(exc), *extraer_secretos_dsn(dsn), os.environ.get("PGPASSWORD"))
        print(f"Error: {mensaje}", file=sys.stderr)
        return EXIT_PERMANENTE

    print(json.dumps({"status": "initialized", **estado}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
