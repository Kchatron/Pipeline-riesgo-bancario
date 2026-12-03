"""Pruebas de esquema estrella, migración en línea, clasificación SQLSTATE y secretos."""

from decimal import Decimal
import logging
import os
import socket

import psycopg
from psycopg import errors as pg_errors
import pytest

from src.warehouse.db import (
    EXIT_PERMANENTE,
    EXIT_TRANSITORIO,
    TABLAS_ESQUEMA,
    ErrorWarehousePermanente,
    ErrorWarehouseTransitorio,
    clasificar_error_postgres,
    conectar,
    ejecutar_con_reintentos,
    inicializar_esquema,
    leer_schema_sql,
    resolver_dsn,
    sanitizar_secreto,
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
                        etl_warehouse_estado,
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
                INSERT INTO etl_carga_version (
                    version_id, manifest_sha256, filas_sbs, filas_bcrp, filas_totales,
                    filas_insertadas, filas_actualizadas, filas_sin_cambio
                )
                VALUES (%s, %s, 1296, 108, 1404, 1404, 0, 0)
                """,
                (VERSION_EJEMPLO, HASH_EJEMPLO),
            )


def test_ddl_contiene_tablas_grano_migracion_y_precision():
    """Valida estáticamente las 7 tablas, migración sin DROP TABLE, UNIQUE y NUMERIC(18, 6)."""
    ddl = leer_schema_sql()
    ddl_sin_comentarios = "\n".join(
        linea for linea in ddl.splitlines() if not linea.lstrip().startswith("--")
    )
    assert "DROP TABLE" not in ddl_sin_comentarios.upper()
    for tabla in TABLAS_ESQUEMA:
        assert f"CREATE TABLE IF NOT EXISTS {tabla}" in ddl
    assert "CONSTRAINT uq_fact_indicador_grano UNIQUE (banco_id, fecha_id, indicador_id, tipo_credito_id)" in ddl
    assert "valor NUMERIC(18, 6) NOT NULL" in ddl
    assert "previous_warehouse_version_id" in ddl
    assert "publication_base_version_id" in ddl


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


def test_clasificacion_sqlstate_y_reintentos_solo_en_transitorios():
    """Verifica SQLSTATE transitorios vs permanentes, ausencia de secretos y política de reintentos."""
    secreto = "CLAVE_ULTRA_CONFIDENCIAL_991!"
    dsn = f"postgresql://warehouse:{secreto}@db.interno:5432/riesgo_bancario"

    def crear_error_pg(msg, code):
        clase = pg_errors.lookup(code)
        return clase(msg)

    # Transitorios (conexión caída/rechazada, servidor iniciando) -> True, código 5.
    for code in ("08006", "08001", "57P03", "53300", "40001"):
        trans, exit_code, msg = clasificar_error_postgres(
            crear_error_pg(f"fallo con {dsn}", code), dsn=dsn
        )
        assert trans is True
        assert exit_code == EXIT_TRANSITORIO
        assert secreto not in msg

    # Permanentes (auth fallida 28P01, BD inexistente 3D000, integridad 23505) -> False, código 1.
    for code in ("28P01", "28000", "3D000", "23505", "42P01"):
        trans, exit_code, msg = clasificar_error_postgres(
            crear_error_pg(f"fallo permanente con {dsn}", code), dsn=dsn
        )
        assert trans is False
        assert exit_code == EXIT_PERMANENTE
        assert secreto not in msg

    # Reintentos: en transitorio reintenta hasta tener éxito en el 3.er intento.
    intentos_trans = []

    def op_transitoria_recuperable():
        intentos_trans.append(1)
        if len(intentos_trans) < 3:
            raise crear_error_pg(f"caida temporal {secreto}", "08006")
        return "ok"

    assert ejecutar_con_reintentos(op_transitoria_recuperable, max_intentos=3, dsn=dsn) == "ok"
    assert len(intentos_trans) == 3

    # Si agota intentos en transitorio -> ErrorWarehouseTransitorio (código 5), sin secreto.
    intentos_agotados = []
    with pytest.raises(ErrorWarehouseTransitorio) as exc_tr:
        ejecutar_con_reintentos(
            lambda: (intentos_agotados.append(1), (_ for _ in ()).throw(crear_error_pg(secreto, "57P03"))),
            max_intentos=2,
            dsn=dsn,
        )
    assert len(intentos_agotados) == 2
    assert exc_tr.value.exit_code == EXIT_TRANSITORIO
    assert secreto not in str(exc_tr.value)

    # En error permanente (28P01 auth fallida) -> 1 solo intento, 0 reintentos!
    intentos_perm = []
    with pytest.raises(ErrorWarehousePermanente) as exc_pm:
        ejecutar_con_reintentos(
            lambda: (intentos_perm.append(1), (_ for _ in ()).throw(crear_error_pg(secreto, "28P01"))),
            max_intentos=4,
            dsn=dsn,
        )
    assert len(intentos_perm) == 1
    assert exc_pm.value.exit_code == EXIT_PERMANENTE
    assert secreto not in str(exc_pm.value)
    assert secreto not in sanitizar_secreto(f"PGPASSWORD={secreto} password='{secreto}' {dsn}", secreto)


def test_puerto_cerrado_local_es_transitorio_y_sin_secreto():
    """Una conexión TCP rechazada (Connection refused) se clasifica como transitoria (código 5)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        puerto_cerrado = s.getsockname()[1]

    secreto = "SECRETO_RED_CERRADA_777"
    dsn = f"postgresql://warehouse:{secreto}@127.0.0.1:{puerto_cerrado}/riesgo_bancario"
    intentos = 0

    def intentar():
        nonlocal intentos
        intentos += 1
        with conectar(dsn, connect_timeout=2):
            pass

    with pytest.raises(ErrorWarehouseTransitorio) as exc_info:
        ejecutar_con_reintentos(intentar, max_intentos=2, dsn=dsn)
    assert intentos == 2
    assert exc_info.value.exit_code == EXIT_TRANSITORIO
    assert secreto not in str(exc_info.value)


def test_pg_inicializar_esquema_idempotente_y_verificable(warehouse_conn):
    """Aplica schema.sql dos veces consecutivas y verifica las 7 tablas, FKs y UNIQUE."""
    assert inicializar_esquema(warehouse_conn) == TABLAS_ESQUEMA
    assert inicializar_esquema(warehouse_conn) == TABLAS_ESQUEMA
    with warehouse_conn.transaction():
        estado = verificar_esquema(warehouse_conn)
    assert estado["completo"] is True
    assert estado["tablas_presentes"] == sorted(TABLAS_ESQUEMA)
    assert estado["tablas_faltantes"] == []
    assert estado["columnas_migracion_faltantes"] == []
    assert estado["tiene_unicidad_grano"] is True
    assert len(estado["claves_foraneas_fact"]) == 5


def test_pg_migracion_en_linea_desde_esquema_inicial_conserva_datos(warehouse_conn):
    """Simula el esquema inicial de Parte 2A/2B con datos previos y verifica migración sin recrear tablas."""
    with warehouse_conn.transaction():
        with warehouse_conn.cursor() as cur:
            cur.execute(
                """
                DROP TABLE IF EXISTS
                    fact_indicador_financiero,
                    etl_warehouse_estado,
                    etl_carga_version
                CASCADE
                """
            )
            # Recrear exactamente las 2 tablas como existían antes de PR 24a:
            cur.execute(
                """
                CREATE TABLE etl_carga_version (
                    carga_id BIGSERIAL PRIMARY KEY,
                    version_id TEXT NOT NULL UNIQUE CHECK (version_id ~ '^v-[0-9a-f]{64}$'),
                    manifest_sha256 CHAR(64) NOT NULL CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'),
                    filas_sbs INTEGER NOT NULL CHECK (filas_sbs >= 0),
                    filas_bcrp INTEGER NOT NULL CHECK (filas_bcrp >= 0),
                    filas_totales INTEGER NOT NULL CHECK (filas_totales = filas_sbs + filas_bcrp),
                    cargado_en TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE fact_indicador_financiero (
                    fact_id BIGSERIAL PRIMARY KEY,
                    banco_id TEXT NOT NULL REFERENCES dim_banco(banco_id) ON UPDATE RESTRICT ON DELETE RESTRICT,
                    fecha_id CHAR(7) NOT NULL REFERENCES dim_fecha(fecha_id) ON UPDATE RESTRICT ON DELETE RESTRICT,
                    indicador_id TEXT NOT NULL REFERENCES dim_indicador(indicador_id) ON UPDATE RESTRICT ON DELETE RESTRICT,
                    tipo_credito_id TEXT NOT NULL REFERENCES dim_tipo_credito(tipo_credito_id) ON UPDATE RESTRICT ON DELETE RESTRICT,
                    valor NUMERIC(18, 6) NOT NULL,
                    version_id TEXT NOT NULL REFERENCES etl_carga_version(version_id) ON UPDATE RESTRICT ON DELETE RESTRICT,
                    actualizado_en TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    CONSTRAINT uq_fact_indicador_grano UNIQUE (banco_id, fecha_id, indicador_id, tipo_credito_id)
                )
                """
            )
            cur.execute(
                "INSERT INTO dim_banco VALUES ('BCP', 'Banco de Crédito del Perú', FALSE, FALSE)"
            )
            cur.execute(
                "INSERT INTO dim_fecha VALUES ('2023-01', DATE '2023-01-01', 2023, 1, 1)"
            )
            cur.execute(
                "INSERT INTO dim_indicador VALUES ('Morosidad', 'Índice de Morosidad', '%', 'SBS')"
            )
            cur.execute(
                "INSERT INTO dim_tipo_credito VALUES ('Consumo', 'Créditos de Consumo', FALSE)"
            )
            cur.execute(
                """
                INSERT INTO etl_carga_version (version_id, manifest_sha256, filas_sbs, filas_bcrp, filas_totales)
                VALUES (%s, %s, 1, 0, 1)
                """,
                (VERSION_EJEMPLO, HASH_EJEMPLO),
            )
            cur.execute(
                """
                INSERT INTO fact_indicador_financiero
                    (banco_id, fecha_id, indicador_id, tipo_credito_id, valor, version_id)
                VALUES ('BCP', '2023-01', 'Morosidad', 'Consumo', 2.950000, %s)
                """,
                (VERSION_EJEMPLO,),
            )
            cur.execute("SELECT to_regclass('public.fact_indicador_financiero')::oid")
            oid_antes = cur.fetchone()[0]

    # Ejecutar migración en línea mediante inicializar_esquema
    inicializar_esquema(warehouse_conn)

    with warehouse_conn.transaction():
        with warehouse_conn.cursor() as cur:
            cur.execute("SELECT to_regclass('public.fact_indicador_financiero')::oid")
            oid_despues = cur.fetchone()[0]
            assert oid_despues == oid_antes  # Misma tabla física, sin DROP/recreación

            cur.execute("SELECT valor, version_id FROM fact_indicador_financiero")
            assert cur.fetchall() == [(Decimal("2.950000"), VERSION_EJEMPLO)]

            cur.execute(
                """
                SELECT filas_insertadas, filas_actualizadas, filas_sin_cambio, previous_warehouse_version_id
                FROM etl_carga_version WHERE version_id = %s
                """,
                (VERSION_EJEMPLO,),
            )
            assert cur.fetchone() == (1, 0, 0, None)

            cur.execute(
                "SELECT current_version_id, current_manifest_sha256 FROM etl_warehouse_estado WHERE id = TRUE"
            )
            assert cur.fetchone() == (VERSION_EJEMPLO, HASH_EJEMPLO)


def test_pg_auth_fallida_y_bd_inexistente_son_permanentes_sin_filtrar_password(
    warehouse_conn, caplog
):
    """28P01 (auth fallida) y 3D000 (BD inexistente) reales dan código 1 y no exponen secretos."""
    dsn_valido = os.environ["TEST_WAREHOUSE_DSN"]
    partes = psycopg.conninfo.conninfo_to_dict(dsn_valido)
    host = partes.get("host", "127.0.0.1")
    port = partes.get("port", "5432")
    user = partes.get("user", "warehouse")
    pw_real = partes.get("password", "")

    pw_falsa = "CONTRASENA_FALSA_SUPER_SECRETA_42!"
    dsn_mal_auth = f"postgresql://{user}:{pw_falsa}@{host}:{port}/{partes['dbname']}"

    with caplog.at_level(logging.DEBUG):
        intentos_auth = 0

        def probar_auth():
            nonlocal intentos_auth
            intentos_auth += 1
            with conectar(dsn_mal_auth, connect_timeout=5):
                pass

        with pytest.raises(ErrorWarehousePermanente) as exc_auth:
            ejecutar_con_reintentos(probar_auth, max_intentos=3, dsn=dsn_mal_auth)

    assert intentos_auth == 1  # Permanente: cero reintentos
    assert exc_auth.value.exit_code == EXIT_PERMANENTE
    assert "28P01" in str(exc_auth.value) or "28000" in str(exc_auth.value)
    assert pw_falsa not in str(exc_auth.value)
    assert pw_falsa not in caplog.text

    dsn_bd_inexistente = f"postgresql://{user}:{pw_real}@{host}:{port}/bd_inexistente_24a"
    intentos_db = 0

    def probar_bd():
        nonlocal intentos_db
        intentos_db += 1
        with conectar(dsn_bd_inexistente, connect_timeout=5):
            pass

    with pytest.raises(ErrorWarehousePermanente) as exc_db:
        ejecutar_con_reintentos(probar_bd, max_intentos=3, dsn=dsn_bd_inexistente)

    assert intentos_db == 1
    assert exc_db.value.exit_code == EXIT_PERMANENTE
    assert "3D000" in str(exc_db.value)
    if pw_real:
        assert pw_real not in str(exc_db.value)


def test_pg_integridad_referencial_unicidad_y_checks(warehouse_conn):
    """Valida ForeignKeyViolation, UniqueViolation, CheckViolation y NUMERIC(18, 6) en PG real."""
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

    with pytest.raises(pg_errors.CheckViolation):
        with warehouse_conn.transaction():
            with warehouse_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO etl_carga_version (
                        version_id, manifest_sha256, filas_sbs, filas_bcrp, filas_totales,
                        filas_insertadas, filas_actualizadas, filas_sin_cambio
                    )
                    VALUES (%s, %s, 1296, 108, 1404, 1000, 0, 0)
                    """,
                    ("v-" + "b" * 64, HASH_EJEMPLO),
                )
