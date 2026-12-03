"""Pruebas de esquema estrella, conexión segura y restricciones reales en PostgreSQL."""

from decimal import Decimal
import os

import psycopg
from psycopg import errors as pg_errors
import pytest

from src.warehouse.db import (
    TABLAS_ESQUEMA,
    conectar,
    inicializar_esquema,
    leer_schema_sql,
    resolver_dsn,
    verificar_esquema,
)


HASH_EJEMPLO = "a" * 64
VERSION_EJEMPLO = f"v-{HASH_EJEMPLO}"


@pytest.fixture
def warehouse_conn():
    """Conexión a PostgreSQL real cuando TEST_WAREHOUSE_DSN está definido."""
    dsn = os.environ.get("TEST_WAREHOUSE_DSN", "").strip()
    if not dsn:
        if os.environ.get("REQUIRE_WAREHOUSE_DB") == "1":
            pytest.fail("REQUIRE_WAREHOUSE_DB=1 exige definir TEST_WAREHOUSE_DSN.")
        pytest.skip("TEST_WAREHOUSE_DSN no definido; pruebas contra PostgreSQL omitidas.")

    with conectar(dsn) as conn:
        inicializar_esquema(conn)
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    TRUNCATE TABLE
                        fact_indicador_financiero,
                        etl_carga_version,
                        dim_banco,
                        dim_fecha,
                        dim_indicador,
                        dim_tipo_credito
                    RESTART IDENTITY CASCADE
                    """
                )
        yield conn


def _sembrar_dimensiones_minimas(conn):
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO dim_banco (banco_id, nombre_banco, es_agregado_sistema, es_macro)
                VALUES
                    ('BCP', 'Banco de Crédito del Perú', FALSE, FALSE),
                    ('Macro', 'Indicador Macroeconómico Nacional', FALSE, TRUE)
                """
            )
            cur.execute(
                """
                INSERT INTO dim_fecha (fecha_id, fecha, anio, trimestre, mes)
                VALUES ('2023-04', DATE '2023-04-01', 2023, 2, 4)
                """
            )
            cur.execute(
                """
                INSERT INTO dim_indicador (indicador_id, nombre_indicador, unidad, fuente)
                VALUES
                    ('Morosidad', 'Índice de Morosidad', '%', 'SBS'),
                    ('Créditos Directos Totales', 'Créditos Directos Totales', 'Miles de soles', 'SBS')
                """
            )
            cur.execute(
                """
                INSERT INTO dim_tipo_credito (tipo_credito_id, nombre_tipo_credito, es_macro)
                VALUES
                    ('Consumo', 'Créditos de Consumo', FALSE),
                    ('Macro', 'No aplica (Macro)', TRUE)
                """
            )
            cur.execute(
                """
                INSERT INTO etl_carga_version
                    (version_id, manifest_sha256, filas_sbs, filas_bcrp, filas_totales)
                VALUES (%s, %s, 1296, 108, 1404)
                """,
                (VERSION_EJEMPLO, HASH_EJEMPLO),
            )


def test_ddl_contiene_tablas_grano_y_precision():
    """Valida estáticamente que schema.sql defina las 6 tablas, UNIQUE y NUMERIC(18, 6)."""
    ddl = leer_schema_sql()
    for tabla in TABLAS_ESQUEMA:
        assert f"CREATE TABLE IF NOT EXISTS {tabla}" in ddl
    assert "CONSTRAINT uq_fact_indicador_grano UNIQUE (banco_id, fecha_id, indicador_id, tipo_credito_id)" in ddl
    assert "valor NUMERIC(18, 6) NOT NULL" in ddl
    assert "REFERENCES dim_banco(banco_id)" in ddl
    assert "REFERENCES dim_fecha(fecha_id)" in ddl
    assert "REFERENCES dim_indicador(indicador_id)" in ddl
    assert "REFERENCES dim_tipo_credito(tipo_credito_id)" in ddl
    assert "REFERENCES etl_carga_version(version_id)" in ddl


def test_resolver_dsn_y_driver_psycopg(monkeypatch):
    """Comprueba resolución de DSN sin credenciales fijas y disponibilidad de psycopg v3."""
    assert psycopg.__version__.startswith("3.")
    monkeypatch.delenv("WAREHOUSE_DSN", raising=False)
    with pytest.raises(ValueError, match="WAREHOUSE_DSN"):
        resolver_dsn()
    with pytest.raises(ValueError, match="WAREHOUSE_DSN"):
        resolver_dsn("   ")

    monkeypatch.setenv("WAREHOUSE_DSN", "postgresql://user@localhost/db")
    assert resolver_dsn() == "postgresql://user@localhost/db"
    assert resolver_dsn(" postgresql://otro@localhost/db ") == "postgresql://otro@localhost/db"


def test_pg_inicializar_esquema_idempotente_y_verificable(warehouse_conn):
    """Aplica schema.sql dos veces consecutivas y verifica tablas, FKs y UNIQUE en PostgreSQL."""
    assert inicializar_esquema(warehouse_conn) == TABLAS_ESQUEMA
    assert inicializar_esquema(warehouse_conn) == TABLAS_ESQUEMA
    estado = verificar_esquema(warehouse_conn)
    assert estado["completo"] is True
    assert estado["tablas_presentes"] == sorted(TABLAS_ESQUEMA)
    assert estado["tablas_faltantes"] == []
    assert estado["tiene_unicidad_grano"] is True
    assert len(estado["claves_foraneas_fact"]) == 5


def test_pg_integridad_referencial_rechaza_claves_inexistentes(warehouse_conn):
    """Insertar un hecho con banco o versión inexistente debe lanzar ForeignKeyViolation."""
    _sembrar_dimensiones_minimas(warehouse_conn)
    with pytest.raises(pg_errors.ForeignKeyViolation):
        with warehouse_conn.transaction():
            with warehouse_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO fact_indicador_financiero
                        (banco_id, fecha_id, indicador_id, tipo_credito_id, valor, version_id)
                    VALUES ('BANCO_INEXISTENTE', '2023-04', 'Morosidad', 'Consumo', 2.5, %s)
                    """,
                    (VERSION_EJEMPLO,),
                )


def test_pg_unicidad_grano_y_precision_decimal(warehouse_conn):
    """Garantiza NUMERIC(18, 6) exacto y rechazo UniqueViolation ante grano duplicado."""
    _sembrar_dimensiones_minimas(warehouse_conn)
    valor_exacto = Decimal("47058.265480")
    with warehouse_conn.transaction():
        with warehouse_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO fact_indicador_financiero
                    (banco_id, fecha_id, indicador_id, tipo_credito_id, valor, version_id)
                VALUES ('BCP', '2023-04', 'Créditos Directos Totales', 'Consumo', %s, %s)
                RETURNING valor
                """,
                (valor_exacto, VERSION_EJEMPLO),
            )
            assert cur.fetchone()[0] == valor_exacto

    with pytest.raises(pg_errors.UniqueViolation):
        with warehouse_conn.transaction():
            with warehouse_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO fact_indicador_financiero
                        (banco_id, fecha_id, indicador_id, tipo_credito_id, valor, version_id)
                    VALUES ('BCP', '2023-04', 'Créditos Directos Totales', 'Consumo', %s, %s)
                    """,
                    (valor_exacto, VERSION_EJEMPLO),
                )


def test_pg_checks_rechazan_fecha_fuente_y_version_invalidas(warehouse_conn):
    """Valida CHECK constraints reales sobre dim_fecha, dim_indicador y etl_carga_version."""
    with pytest.raises(pg_errors.CheckViolation):
        with warehouse_conn.transaction():
            with warehouse_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO dim_fecha (fecha_id, fecha, anio, trimestre, mes)
                    VALUES ('2025-13', DATE '2025-12-01', 2025, 4, 12)
                    """
                )

    with pytest.raises(pg_errors.CheckViolation):
        with warehouse_conn.transaction():
            with warehouse_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO dim_indicador (indicador_id, nombre_indicador, unidad, fuente)
                    VALUES ('Otro', 'Otro', '%', 'FUENTE_NO_AUTORIZADA')
                    """
                )

    with pytest.raises(pg_errors.CheckViolation):
        with warehouse_conn.transaction():
            with warehouse_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO etl_carga_version
                        (version_id, manifest_sha256, filas_sbs, filas_bcrp, filas_totales)
                    VALUES (%s, %s, 1296, 108, 999)
                    """,
                    (VERSION_EJEMPLO, HASH_EJEMPLO),
                )
