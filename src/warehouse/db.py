"""Conexión segura e inicialización idempotente del Data Warehouse PostgreSQL."""

import json
import os
from pathlib import Path

import psycopg


ENV_WAREHOUSE_DSN = "WAREHOUSE_DSN"
RUTA_SCHEMA = Path(__file__).resolve().with_name("schema.sql")
TABLAS_ESQUEMA = (
    "dim_banco",
    "dim_fecha",
    "dim_indicador",
    "dim_tipo_credito",
    "etl_carga_version",
    "fact_indicador_financiero",
)
CONSTRAINT_UNICIDAD_FACT = "uq_fact_indicador_grano"


def leer_schema_sql() -> str:
    """Lee el DDL versionado del esquema estrella desde el paquete."""
    contenido = RUTA_SCHEMA.read_text(encoding="utf-8")
    if not contenido.strip():
        raise ValueError(f"El archivo DDL está vacío: {RUTA_SCHEMA}")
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
    """Aplica el DDL del esquema estrella de forma atómica e idempotente."""
    ddl = leer_schema_sql()
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(ddl)
        estado = verificar_esquema(conn)
        if not estado["completo"]:
            raise ValueError(f"Esquema incompleto tras inicialización: {estado}")
    return TABLAS_ESQUEMA


def verificar_esquema(conn: psycopg.Connection) -> dict:
    """Comprueba tablas, restricción UNIQUE del grano y FKs reales en PostgreSQL."""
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
            SELECT conname, contype
            FROM pg_constraint
            WHERE conrelid = to_regclass('public.fact_indicador_financiero')
            ORDER BY conname
            """
        )
        restricciones_fact = cur.fetchall()

    faltantes = sorted(set(TABLAS_ESQUEMA) - tablas_presentes)
    tiene_unicidad = any(
        nombre == CONSTRAINT_UNICIDAD_FACT and tipo == "u"
        for nombre, tipo in restricciones_fact
    )
    claves_foraneas = sorted(
        nombre for nombre, tipo in restricciones_fact if tipo == "f"
    )
    completo = (
        not faltantes
        and tiene_unicidad
        and len(claves_foraneas) == 5
    )
    return {
        "completo": completo,
        "tablas_presentes": sorted(tablas_presentes & set(TABLAS_ESQUEMA)),
        "tablas_faltantes": faltantes,
        "tiene_unicidad_grano": tiene_unicidad,
        "claves_foraneas_fact": claves_foraneas,
    }


def main() -> None:
    """Inicializa y verifica el esquema estrella usando WAREHOUSE_DSN."""
    with conectar() as conn:
        inicializar_esquema(conn)
        estado = verificar_esquema(conn)
    print(json.dumps({"status": "initialized", **estado}, ensure_ascii=False))


if __name__ == "__main__":
    main()
