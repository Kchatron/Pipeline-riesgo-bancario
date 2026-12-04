"""Pruebas de esquema estrella, migración en línea, clasificación SQLSTATE y secretos."""

from decimal import Decimal
import logging
import os
import socket
import time

import psycopg
from psycopg import errors as pg_errors
import pytest

from src.warehouse.db import (
    DEFAULT_IDLE_IN_TX_TIMEOUT_MS,
    DEFAULT_LOCK_TIMEOUT_MS,
    DEFAULT_STATEMENT_TIMEOUT_MS,
    ENV_WAREHOUSE_IDLE_IN_TX_TIMEOUT_MS,
    ENV_WAREHOUSE_LOCK_TIMEOUT_MS,
    ENV_WAREHOUSE_STATEMENT_TIMEOUT_MS,
    EXIT_PERMANENTE,
    EXIT_TRANSITORIO,
    MAX_TIMEOUT_MS,
    TABLAS_ESQUEMA,
    aplicar_timeouts_transaccion,
    clasificar_error_postgres,
    conectar,
    extraer_sqlstate_postgres,
    inicializar_esquema,
    leer_schema_sql,
    resolver_dsn,
    resolver_timeouts_ms,
    sanitizar_secreto,
    validar_timeout_ms,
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


def test_clasificacion_sqlstate_y_errores_libpq_sin_sqlstate():
    """Verifica SQLSTATE transitorios vs permanentes, errores libpq sin sqlstate (DNS/refused) y secretos."""
    secreto = "CLAVE_ULTRA_CONFIDENCIAL_991!"
    dsn = f"postgresql://warehouse:{secreto}@db.interno:5432/riesgo_bancario"

    def crear_error_pg(msg, code):
        clase = pg_errors.lookup(code)
        return clase(msg)

    # Transitorios (conexión caída/rechazada, servidor iniciando, timeouts 55P03/57014/25P03) -> True, código 5.
    for code in ("08006", "08001", "57P03", "53300", "40001", "55P03", "57014", "25P03"):
        exc = crear_error_pg(f"fallo con {dsn}", code)
        trans, exit_code, msg = clasificar_error_postgres(exc, dsn=dsn)
        assert trans is True
        assert exit_code == EXIT_TRANSITORIO
        assert extraer_sqlstate_postgres(exc, dsn=dsn) == code
        assert code in msg
        assert secreto not in msg

    # Errores libpq sin sqlstate (resolución DNS y conexión rechazada) -> transitorios, código 5, sin secretos.
    for texto_libpq in (
        f'could not translate host name "postgres-warehouse" to address: Temporary failure in name resolution ({dsn})',
        f'connection to server at "127.0.0.1", port 5432 failed: Connection refused ({dsn})',
    ):
        exc_libpq = psycopg.OperationalError(texto_libpq)
        assert getattr(exc_libpq, "sqlstate", None) is None
        trans, exit_code, msg = clasificar_error_postgres(exc_libpq, dsn=dsn)
        assert trans is True
        assert exit_code == EXIT_TRANSITORIO
        assert extraer_sqlstate_postgres(exc_libpq, dsn=dsn) == "08001"
        assert secreto not in msg

    # Permanentes (auth fallida 28P01, BD inexistente 3D000, integridad 23505) -> False, código 1.
    for code in ("28P01", "28000", "3D000", "23505", "42P01"):
        trans, exit_code, msg = clasificar_error_postgres(
            crear_error_pg(f"fallo permanente con {dsn}", code), dsn=dsn
        )
        assert trans is False
        assert exit_code == EXIT_PERMANENTE
        assert secreto not in msg

    assert secreto not in sanitizar_secreto(f"PGPASSWORD={secreto} password='{secreto}' {dsn}", secreto)


@pytest.mark.parametrize(
    "mensaje_libpq,sqlstate_esperado",
    [
        ("failed to resolve host 'postgres-warehouse': [Errno -2] Name or service not known", "08001"),
        ("Name or service not known", "08001"),
        ("nodename nor servname provided, or not known", "08001"),
        ("getaddrinfo failed", "08001"),
        ('could not translate host name "postgres-warehouse" to address: Temporary failure in name resolution', "08001"),
        ("Temporary failure in name resolution", "08001"),
        ('connection to server at "127.0.0.1", port 5432 failed: Connection refused', "08001"),
        ("could not connect to server: No such file or directory", "08001"),
        ("connection timeout expired", "08001"),
        ("Connection timed out", "08001"),
        ("Network is unreachable", "08001"),
        ("No route to host", "08001"),
        ("Host is unreachable", "08001"),
        ("server closed the connection unexpectedly", "08006"),
        ("Connection reset by peer", "08006"),
        ("the connection is closed", "08006"),
        ("Software caused connection abort: connection aborted", "08006"),
        ("Broken pipe", "08006"),
        ("SSL SYSCALL error: EOF detected", "08006"),
        ("terminating connection due to administrator command", "08006"),
    ],
)
def test_errores_libpq_red_sin_sqlstate_clasifican_como_transitorios(mensaje_libpq, sqlstate_esperado):
    """Cada mensaje libpq/psycopg probable de red o DNS sin sqlstate clasifica como código 5 sin secretos."""
    secreto = "CLAVE_LIBPQ_RED_999!"
    dsn = f"postgresql://warehouse:{secreto}@postgres-warehouse:5432/riesgo_bancario"
    exc = psycopg.OperationalError(f"{mensaje_libpq} ({dsn})")
    assert getattr(exc, "sqlstate", None) is None

    trans, exit_code, msg = clasificar_error_postgres(exc, dsn=dsn)
    assert trans is True
    assert exit_code == EXIT_TRANSITORIO
    assert extraer_sqlstate_postgres(exc, dsn=dsn) == sqlstate_esperado
    assert sqlstate_esperado in msg
    assert secreto not in msg


def test_puerto_cerrado_local_es_transitorio_y_sin_secreto():
    """Una conexión TCP rechazada (Connection refused) real se clasifica como transitoria (código 5)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        puerto_cerrado = s.getsockname()[1]

    secreto = "SECRETO_RED_CERRADA_777"
    dsn = f"postgresql://warehouse:{secreto}@127.0.0.1:{puerto_cerrado}/riesgo_bancario"
    with pytest.raises(psycopg.OperationalError) as exc_info:
        with conectar(dsn, connect_timeout=2):
            pass

    exc = exc_info.value
    es_trans, codigo, mensaje = clasificar_error_postgres(exc, dsn=dsn)
    assert es_trans is True
    assert codigo == EXIT_TRANSITORIO
    assert extraer_sqlstate_postgres(exc, dsn=dsn) == "08001"
    assert secreto not in mensaje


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
        with pytest.raises(psycopg.OperationalError) as exc_auth:
            with conectar(dsn_mal_auth, connect_timeout=5):
                pass

    es_trans_auth, codigo_auth, msg_auth = clasificar_error_postgres(exc_auth.value, dsn=dsn_mal_auth)
    assert es_trans_auth is False
    assert codigo_auth == EXIT_PERMANENTE
    assert extraer_sqlstate_postgres(exc_auth.value, dsn=dsn_mal_auth) in ("28P01", "28000")
    assert "28P01" in msg_auth or "28000" in msg_auth
    assert pw_falsa not in msg_auth
    assert pw_falsa not in caplog.text

    dsn_bd_inexistente = f"postgresql://{user}:{pw_real}@{host}:{port}/bd_inexistente_24a"
    with pytest.raises(psycopg.OperationalError) as exc_db:
        with conectar(dsn_bd_inexistente, connect_timeout=5):
            pass

    es_trans_db, codigo_db, msg_db = clasificar_error_postgres(exc_db.value, dsn=dsn_bd_inexistente)
    assert es_trans_db is False
    assert codigo_db == EXIT_PERMANENTE
    assert extraer_sqlstate_postgres(exc_db.value, dsn=dsn_bd_inexistente) == "3D000"
    assert "3D000" in msg_db
    if pw_real:
        assert pw_real not in msg_db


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


def test_validacion_timeouts_ms_y_variables_entorno(monkeypatch):
    """Valida defaults, override por entorno y rechazo de vacío, NaN, <=0, float, bool y absurdos."""
    for var in (
        ENV_WAREHOUSE_LOCK_TIMEOUT_MS,
        ENV_WAREHOUSE_STATEMENT_TIMEOUT_MS,
        ENV_WAREHOUSE_IDLE_IN_TX_TIMEOUT_MS,
    ):
        monkeypatch.delenv(var, raising=False)

    assert resolver_timeouts_ms() == {
        "lock_timeout_ms": DEFAULT_LOCK_TIMEOUT_MS,
        "statement_timeout_ms": DEFAULT_STATEMENT_TIMEOUT_MS,
        "idle_in_tx_timeout_ms": DEFAULT_IDLE_IN_TX_TIMEOUT_MS,
    }

    monkeypatch.setenv(ENV_WAREHOUSE_LOCK_TIMEOUT_MS, " 250 ")
    monkeypatch.setenv(ENV_WAREHOUSE_STATEMENT_TIMEOUT_MS, "1500")
    monkeypatch.setenv(ENV_WAREHOUSE_IDLE_IN_TX_TIMEOUT_MS, str(MAX_TIMEOUT_MS))
    assert resolver_timeouts_ms() == {
        "lock_timeout_ms": 250,
        "statement_timeout_ms": 1500,
        "idle_in_tx_timeout_ms": MAX_TIMEOUT_MS,
    }

    for invalido in (
        "",
        "   ",
        "NaN",
        "inf",
        "-inf",
        "1.5",
        "30s",
        "abc",
        "0",
        "-1",
        "-500",
        str(MAX_TIMEOUT_MS + 1),
        "999999999",
    ):
        monkeypatch.setenv(ENV_WAREHOUSE_LOCK_TIMEOUT_MS, invalido)
        with pytest.raises(ValueError, match=ENV_WAREHOUSE_LOCK_TIMEOUT_MS):
            resolver_timeouts_ms()

    for invalido_tipo in (0, -10, 1.5, float("nan"), True, False, MAX_TIMEOUT_MS + 1):
        with pytest.raises(ValueError):
            validar_timeout_ms(invalido_tipo, "timeout_prueba")


def test_pg_set_config_timeouts_locales_restauran_valor_previo(warehouse_conn):
    """Test 1: set_config(..., true) aplica dentro de la transacción y restaura el valor previo capturado."""
    # Comprobar también que falla fuera de transacción explícita.
    with warehouse_conn.cursor() as cur:
        with pytest.raises(RuntimeError, match="transacción explícita"):
            aplicar_timeouts_transaccion(cur)

    # Capturar valores previos reales de la sesión (sin asumir '0').
    with warehouse_conn.transaction():
        with warehouse_conn.cursor() as cur:
            cur.execute("SHOW lock_timeout")
            prev_lock = cur.fetchone()[0]
            cur.execute("SHOW statement_timeout")
            prev_stmt = cur.fetchone()[0]
            cur.execute("SHOW idle_in_transaction_session_timeout")
            prev_idle = cur.fetchone()[0]

    # Aplicar timeouts locales distintos dentro de una transacción explícita.
    with warehouse_conn.transaction():
        with warehouse_conn.cursor() as cur:
            aplicado = aplicar_timeouts_transaccion(
                cur,
                lock_timeout_ms=1234,
                statement_timeout_ms=2345,
                idle_in_tx_timeout_ms=3456,
            )
            assert aplicado == {
                "lock_timeout_ms": 1234,
                "statement_timeout_ms": 2345,
                "idle_in_tx_timeout_ms": 3456,
            }
            cur.execute("SHOW lock_timeout")
            assert cur.fetchone()[0] == "1234ms"
            cur.execute("SHOW statement_timeout")
            assert cur.fetchone()[0] == "2345ms"
            cur.execute("SHOW idle_in_transaction_session_timeout")
            assert cur.fetchone()[0] == "3456ms"

    # Al cerrar la transacción, los valores vuelven exactamente a los previos capturados.
    with warehouse_conn.transaction():
        with warehouse_conn.cursor() as cur:
            cur.execute("SHOW lock_timeout")
            assert cur.fetchone()[0] == prev_lock
            cur.execute("SHOW statement_timeout")
            assert cur.fetchone()[0] == prev_stmt
            cur.execute("SHOW idle_in_transaction_session_timeout")
            assert cur.fetchone()[0] == prev_idle


def test_pg_statement_timeout_dispara_57014_transitorio_sin_secreto(warehouse_conn):
    """Test 3: statement_timeout real cancela pg_sleep con SQLSTATE 57014 (transitorio, código 5)."""
    dsn = os.environ["TEST_WAREHOUSE_DSN"]
    pw_real = psycopg.conninfo.conninfo_to_dict(dsn).get("password", "")

    inicio = time.monotonic()
    with pytest.raises(psycopg.Error) as exc_info:
        with warehouse_conn.transaction():
            with warehouse_conn.cursor() as cur:
                aplicar_timeouts_transaccion(
                    cur,
                    lock_timeout_ms=10_000,
                    statement_timeout_ms=200,
                    idle_in_tx_timeout_ms=10_000,
                )
                cur.execute("SELECT pg_sleep(2)")
    duracion = time.monotonic() - inicio

    exc = exc_info.value
    assert duracion < 5.0
    assert extraer_sqlstate_postgres(exc, dsn=dsn) == "57014"
    es_trans, codigo, mensaje = clasificar_error_postgres(exc, dsn=dsn)
    assert es_trans is True
    assert codigo == EXIT_TRANSITORIO
    assert "57014" in mensaje
    if pw_real:
        assert pw_real not in mensaje


def test_pg_idle_in_transaction_timeout_dispara_25P03_transitorio_sin_secreto(warehouse_conn):
    """Test 4: idle_in_transaction_session_timeout real corta sesión con 25P03 (transitorio, código 5)."""
    dsn = os.environ["TEST_WAREHOUSE_DSN"]
    pw_real = psycopg.conninfo.conninfo_to_dict(dsn).get("password", "")

    conn_idle = conectar(dsn)
    try:
        with pytest.raises(psycopg.Error) as exc_info:
            with conn_idle.transaction():
                with conn_idle.cursor() as cur:
                    aplicar_timeouts_transaccion(
                        cur,
                        lock_timeout_ms=10_000,
                        statement_timeout_ms=10_000,
                        idle_in_tx_timeout_ms=250,
                    )
                    # Holgura suficiente para que PostgreSQL dispare el corte idle-in-transaction.
                    time.sleep(0.8)
                    cur.execute("SELECT 1")
    finally:
        if not conn_idle.closed:
            conn_idle.close()

    exc = exc_info.value
    sqlstate = extraer_sqlstate_postgres(exc, dsn=dsn)
    es_trans, codigo, mensaje = clasificar_error_postgres(exc, dsn=dsn)
    assert sqlstate == "25P03"
    assert es_trans is True
    assert codigo == EXIT_TRANSITORIO
    assert "25P03" in mensaje
    if pw_real:
        assert pw_real not in mensaje
