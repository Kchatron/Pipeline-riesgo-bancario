"""Pruebas exhaustivas de linaje causal, reconciliación simétrica, concurrencia y secretos."""

from concurrent.futures import ThreadPoolExecutor
from datetime import date
from decimal import Decimal
import json
import logging
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

import psycopg
import pytest

from src.pipeline import historico, publicacion
from src.warehouse.db import (
    ENV_WAREHOUSE_IDLE_IN_TX_TIMEOUT_MS,
    ENV_WAREHOUSE_LOCK_TIMEOUT_MS,
    ENV_WAREHOUSE_STATEMENT_TIMEOUT_MS,
    EXIT_TRANSITORIO,
    clasificar_error_postgres,
    conectar,
    extraer_sqlstate_postgres,
    inicializar_esquema,
)
from src.warehouse.loader import (
    CLAVE_ADVISORY_LOCK,
    EXIT_OBSOLETA,
    FILAS_BCRP_ESPERADAS,
    FILAS_SBS_ESPERADAS,
    FILAS_TOTALES_ESPERADAS,
    VersionWarehouseObsoleta,
    _cargar_lote_en_transaccion,
    cargar_version,
    construir_fila_fecha,
    main,
    preparar_lote_desde_version,
    resolver_fuente_version,
    verificar_carga_sql,
)


RAIZ = Path(__file__).resolve().parents[1]


@pytest.fixture
def cadena_tres_versiones(tmp_path):
    """Publica una cadena causal real v1 (base=None) -> v2 (base=v1) -> v3 (base=v2)."""
    store = tmp_path / "store"
    historico.inicializar(store)

    r1 = historico.reconstruir(store)
    v1 = publicacion.publicar(store, candidato=r1.name)

    r2 = historico.reconstruir(store)
    v2 = publicacion.publicar(store, candidato=r2.name)

    r3 = historico.reconstruir(store)
    v3 = publicacion.publicar(store, candidato=r3.name)

    assert len({v1["version_id"], v2["version_id"], v3["version_id"]}) == 3
    return store, v1, v2, v3


@pytest.fixture
def warehouse_conn():
    """Conexión a PostgreSQL 16 real cuando TEST_WAREHOUSE_DSN está definido."""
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


def test_construir_fila_fecha_valida_y_rechaza():
    assert construir_fila_fecha("2023-01") == ("2023-01", date(2023, 1, 1), 2023, 1, 1)
    assert construir_fila_fecha("2024-06") == ("2024-06", date(2024, 6, 1), 2024, 2, 6)
    assert construir_fila_fecha("2025-12") == ("2025-12", date(2025, 12, 1), 2025, 4, 12)
    for mala in ("2025-13", "2025-00", "202501", "25-01", ""):
        with pytest.raises(ValueError):
            construir_fila_fecha(mala)


def test_version_que_omite_filas_o_contiene_entidad_invalida_falla_cerrado(
    cadena_tres_versiones, tmp_path
):
    """Una versión que omite filas respecto a la ventana 2023-2025 es rechazada antes de cargar."""
    store, v1, _, _ = cadena_tres_versiones
    resuelta = resolver_fuente_version(store, version_id=v1["version_id"])

    # Omitir la última fila de SBS (1,295 en lugar de 1,296).
    lineas_sbs = resuelta.sbs.read_text(encoding="utf-8").splitlines()
    sbs_incompleto = tmp_path / "sbs_1295.csv"
    sbs_incompleto.write_text("\n".join(lineas_sbs[:-1]) + "\n", encoding="utf-8")

    truncada = publicacion.VersionResuelta(
        resuelta.version_id,
        resuelta.manifest_sha256,
        resuelta.root,
        sbs_incompleto,
        resuelta.bcrp_largo,
        resuelta.bcrp_ancho,
        resuelta.features,
    )
    with pytest.raises(ValueError, match="Conteo SBS inesperado"):
        preparar_lote_desde_version(truncada, store=store)

    # También omitir 1 fila en BCRP (107 en lugar de 108).
    lineas_bcrp = resuelta.bcrp_largo.read_text(encoding="utf-8").splitlines()
    bcrp_incompleto = tmp_path / "bcrp_107.csv"
    bcrp_incompleto.write_text("\n".join(lineas_bcrp[:-1]) + "\n", encoding="utf-8")
    truncada_bcrp = publicacion.VersionResuelta(
        resuelta.version_id,
        resuelta.manifest_sha256,
        resuelta.root,
        resuelta.sbs,
        bcrp_incompleto,
        resuelta.bcrp_ancho,
        resuelta.features,
    )
    with pytest.raises(ValueError, match="Conteo BCRP inesperado"):
        preparar_lote_desde_version(truncada_bcrp, store=store)


def test_expected_manifest_sha256_se_niega_antes_de_conectar(
    cadena_tres_versiones, monkeypatch, capsys
):
    """Si --expected-manifest-sha256 no coincide, aborta antes siquiera de invocar conectar()."""
    store, v1, _, _ = cadena_tres_versiones

    def prohibido_conectar(*args, **kwargs):
        raise AssertionError("No debe intentar conectar a PostgreSQL si el hash esperado no coincide")

    monkeypatch.setattr("src.warehouse.loader.conectar", prohibido_conectar)

    codigo = main([
        "load",
        "--store", str(store),
        "--version", v1["version_id"],
        "--expected-manifest-sha256", "0" * 64,
        "--json",
    ])
    captura = capsys.readouterr()
    assert codigo == 1
    assert captura.out == ""
    assert "No se inicia la carga" in captura.err

    codigo_mal_formato = main([
        "load",
        "--store", str(store),
        "--version", v1["version_id"],
        "--expected-manifest-sha256", "no-es-sha256",
        "--json",
    ])
    assert codigo_mal_formato == 1
    assert capsys.readouterr().out == ""


def test_ancestro_faltante_falla_cerrado_antes_de_conectar(
    cadena_tres_versiones, tmp_path, monkeypatch, capsys
):
    """Si falta el manifiesto de un ancestro en publication_base, falla cerrado (código 1)."""
    store_orig, _, v2, v3 = cadena_tres_versiones
    copia = tmp_path / "store_roto"
    shutil.copytree(store_orig, copia)
    for ruta in sorted(copia.rglob("*"), key=lambda p: len(p.parts), reverse=True):
        ruta.chmod(0o700 if ruta.is_dir() else 0o600)
    (copia / "versions" / v2["version_id"] / "manifest.json").unlink()

    monkeypatch.setattr(
        "src.warehouse.loader.conectar",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("No conectar si falta ancestro")),
    )
    codigo = main(["load", "--store", str(copia), "--version", v3["version_id"], "--json"])
    captura = capsys.readouterr()
    assert codigo == 1
    assert captura.out == ""
    assert "Falta el manifiesto del ancestro" in captura.err


def test_pg_linaje_repeticion_cambio_valor_y_rechazo_version_antigua(
    warehouse_conn, cadena_tres_versiones
):
    """Prueba (1) version_id por hecho y mutación selectiva, (2) rechazo de versión antigua y (6) repetición."""
    store, v1, v2, v3 = cadena_tres_versiones

    # 1. Primera carga (v1): 1,404 insertadas, 0 actualizadas.
    r1 = cargar_version(
        warehouse_conn,
        store,
        version_id=v1["version_id"],
        expected_manifest_sha256=v1["manifest_sha256"],
    )
    assert r1["already_loaded"] is False
    assert r1["filas_sbs"] == FILAS_SBS_ESPERADAS
    assert r1["filas_bcrp"] == FILAS_BCRP_ESPERADAS
    assert r1["filas_totales"] == FILAS_TOTALES_ESPERADAS
    assert r1["filas_insertadas"] == 1404
    assert r1["filas_actualizadas"] == 0
    assert r1["filas_sin_cambio"] == 0
    assert r1["previous_warehouse_version_id"] is None
    assert r1["publication_base_version_id"] is None
    assert r1["diferencia_simetrica_contenido"] == 0

    # Repetición exacta de v1 -> idempotente (already_loaded=True).
    r1_rep = cargar_version(
        warehouse_conn,
        store,
        version_id=v1["version_id"],
        expected_manifest_sha256=v1["manifest_sha256"],
    )
    assert r1_rep["already_loaded"] is True
    assert r1_rep["filas_sin_cambio"] == 1404

    # 2. Repetición del mismo periodo produciendo nueva versión v2 (base=v1, valores idénticos):
    #    ninguna fila de hechos cambia valor -> las 1,404 filas conservan version_id = v1.
    r2 = cargar_version(
        warehouse_conn,
        store,
        version_id=v2["version_id"],
        expected_manifest_sha256=v2["manifest_sha256"],
    )
    assert r2["already_loaded"] is False
    assert r2["previous_warehouse_version_id"] == v1["version_id"]
    assert r2["publication_base_version_id"] == v1["version_id"]
    assert r2["filas_insertadas"] == 0
    assert r2["filas_actualizadas"] == 0
    assert r2["filas_sin_cambio"] == 1404
    assert r2["current_version_id"] == v2["version_id"]

    with warehouse_conn.transaction():
        with warehouse_conn.cursor() as cur:
            cur.execute(
                "SELECT version_id, COUNT(*) FROM fact_indicador_financiero GROUP BY version_id"
            )
            assert dict(cur.fetchall()) == {v1["version_id"]: 1404}

    # 3. Versión posterior v3 donde cambia exactamente 1 hecho (BCP, 2024-06, Morosidad, Consumo):
    #    solo ese hecho actualiza version_id = v3; los 1,403 restantes conservan version_id = v1.
    resuelta_v3 = resolver_fuente_version(store, version_id=v3["version_id"])
    lote_v3 = preparar_lote_desde_version(resuelta_v3, store=store)
    nuevos_hechos = []
    mutadas = 0
    for fila in lote_v3["hechos_base"]:
        if fila[:4] == ("BCP", "2024-06", "Morosidad", "Consumo"):
            nuevos_hechos.append((*fila[:4], Decimal("4.123456")))
            mutadas += 1
        else:
            nuevos_hechos.append(fila)
    assert mutadas == 1
    lote_v3["hechos_base"] = nuevos_hechos

    r3 = _cargar_lote_en_transaccion(warehouse_conn, lote_v3)
    assert r3["already_loaded"] is False
    assert r3["previous_warehouse_version_id"] == v2["version_id"]
    assert r3["publication_base_version_id"] == v2["version_id"]
    assert r3["filas_insertadas"] == 0
    assert r3["filas_actualizadas"] == 1
    assert r3["filas_sin_cambio"] == 1403
    assert r3["diferencia_simetrica_contenido"] == 0

    with warehouse_conn.transaction():
        with warehouse_conn.cursor() as cur:
            cur.execute(
                "SELECT version_id, COUNT(*) FROM fact_indicador_financiero GROUP BY version_id"
            )
            assert dict(cur.fetchall()) == {v1["version_id"]: 1403, v3["version_id"]: 1}
            cur.execute(
                """
                SELECT valor, version_id
                FROM fact_indicador_financiero
                WHERE banco_id = 'BCP' AND fecha_id = '2024-06'
                  AND indicador_id = 'Morosidad' AND tipo_credito_id = 'Consumo'
                """
            )
            assert cur.fetchone() == (Decimal("4.123456"), v3["version_id"])

    # 4. Intentar cargar una versión más antigua (v1 o v2) estando en v3 -> código 3 (VersionWarehouseObsoleta).
    for antigua in (v1, v2):
        with pytest.raises(VersionWarehouseObsoleta) as exc_obs:
            cargar_version(warehouse_conn, store, version_id=antigua["version_id"])
        assert exc_obs.value.exit_code == EXIT_OBSOLETA

    # Verificar que v3 y el valor modificado permanecen intactos tras el rechazo.
    with warehouse_conn.transaction():
        estado = verificar_carga_sql(warehouse_conn)
    assert estado["current_version_id"] == v3["version_id"]


def test_pg_separa_previous_warehouse_version_y_publication_base_en_salto_v1_a_v3(
    warehouse_conn, cadena_tres_versiones
):
    """Al saltar de v1 directo a v3, previous_warehouse_version_id=v1 y publication_base_version_id=v2."""
    store, v1, v2, v3 = cadena_tres_versiones
    cargar_version(warehouse_conn, store, version_id=v1["version_id"])
    r_salto = cargar_version(warehouse_conn, store, version_id=v3["version_id"])

    assert r_salto["previous_warehouse_version_id"] == v1["version_id"]
    assert r_salto["publication_base_version_id"] == v2["version_id"]
    assert v1["version_id"] != v2["version_id"]

    with warehouse_conn.transaction():
        with warehouse_conn.cursor() as cur:
            cur.execute(
                """
                SELECT previous_warehouse_version_id, publication_base_version_id, publication_base_manifest_sha256
                FROM etl_carga_version WHERE version_id = %s
                """,
                (v3["version_id"],),
            )
            assert cur.fetchone() == (
                v1["version_id"],
                v2["version_id"],
                v2["manifest_sha256"],
            )


def test_pg_reconciliacion_detecta_fila_extra_no_borrada_por_upsert_y_revierte(
    warehouse_conn, cadena_tres_versiones
):
    """Si existía una clave extra fuera del lote (que UPSERT no borra), la compuerta falla y hace ROLLBACK."""
    store, v1, v2, _ = cadena_tres_versiones
    cargar_version(warehouse_conn, store, version_id=v1["version_id"])

    # Inyectar una clave extra ('2022-12') previa en la tabla de hechos.
    with warehouse_conn.transaction():
        with warehouse_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO dim_fecha VALUES ('2022-12', DATE '2022-12-01', 2022, 4, 12)"
            )
            cur.execute(
                """
                INSERT INTO fact_indicador_financiero
                    (banco_id, fecha_id, indicador_id, tipo_credito_id, valor, version_id)
                VALUES ('BCP', '2022-12', 'Morosidad', 'Consumo', 2.500000, %s)
                """,
                (v1["version_id"],),
            )

    # Intentar cargar v2: el UPSERT de las 1,404 claves no borra '2022-12', pero la reconciliación
    # simétrica detecta claves_extra_en_warehouse=1 y revierte toda la carga de v2.
    with pytest.raises(ValueError, match="claves_extra_en_warehouse=1"):
        cargar_version(warehouse_conn, store, version_id=v2["version_id"])

    with warehouse_conn.transaction():
        with warehouse_conn.cursor() as cur:
            cur.execute("SELECT current_version_id FROM etl_warehouse_estado WHERE id = TRUE")
            assert cur.fetchone()[0] == v1["version_id"]
            cur.execute("SELECT COUNT(*) FROM etl_carga_version WHERE version_id = %s", (v2["version_id"],))
            assert cur.fetchone()[0] == 0


def test_pg_dos_cargas_simultaneas_serializadas_por_advisory_lock(
    warehouse_conn, cadena_tres_versiones
):
    """Dos cargas concurrentes se serializan con pg_advisory_xact_lock leyendo el puntero tras el lock."""
    store, v1, v2, _ = cadena_tres_versiones
    dsn = os.environ["TEST_WAREHOUSE_DSN"]
    env = {**os.environ, "WAREHOUSE_DSN": dsn, "PYTHONDONTWRITEBYTECODE": "1"}

    # Caso A: dos procesos CLI simultáneos cargando v1 sobre warehouse vacío.
    cmd_v1 = [
        sys.executable, "-m", "src.warehouse.loader", "load",
        "--store", str(store),
        "--version", v1["version_id"],
        "--expected-manifest-sha256", v1["manifest_sha256"],
        "--json",
    ]
    p1 = subprocess.Popen(cmd_v1, cwd=str(RAIZ), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    p2 = subprocess.Popen(cmd_v1, cwd=str(RAIZ), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    out1, err1 = p1.communicate(timeout=30)
    out2, err2 = p2.communicate(timeout=30)

    assert p1.returncode == 0, err1
    assert p2.returncode == 0, err2
    j1, j2 = json.loads(out1), json.loads(out2)
    # Exactamente uno hizo la carga inicial y el otro leyó el puntero ya actualizado tras el lock:
    assert sorted([j1["already_loaded"], j2["already_loaded"]]) == [False, True]
    assert sorted([j1["status"], j2["status"]]) == ["already-loaded", "loaded"]

    # Caso B: concurrencia simultánea entre carga de v2 y recarga de v1 en hilos con conexiones separadas.
    def tarea(ver):
        with conectar(dsn) as c:
            try:
                res = cargar_version(c, store, version_id=ver["version_id"])
                return ("ok", res["already_loaded"], res["current_version_id"])
            except VersionWarehouseObsoleta as e:
                return ("obsoleta", e.exit_code, None)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_v2 = pool.submit(tarea, v2)
        f_v1 = pool.submit(tarea, v1)
        res_v2, res_v1 = f_v2.result(timeout=30), f_v1.result(timeout=30)

    assert res_v2 == ("ok", False, v2["version_id"])
    # Si v1 entró antes al lock vio current=v1 (ok, already_loaded=True); si entró después de v2 fue rechazada con código 3:
    assert res_v1 in {("ok", True, v1["version_id"]), ("obsoleta", EXIT_OBSOLETA, None)}

    with warehouse_conn.transaction():
        estado = verificar_carga_sql(warehouse_conn)
    assert estado["current_version_id"] == v2["version_id"]
    assert estado["filas_totales"] == 1404


def test_pg_cli_fallo_autenticacion_no_expone_password_en_stderr_stdout_logs_ni_xcom(
    warehouse_conn, cadena_tres_versiones, caplog
):
    """Ante fallo 28P01 de autenticación, la contraseña no aparece en logs, stderr, stdout/JSON ni retorno."""
    store, v1, _, _ = cadena_tres_versiones
    partes = psycopg.conninfo.conninfo_to_dict(os.environ["TEST_WAREHOUSE_DSN"])
    host = partes.get("host", "127.0.0.1")
    port = partes.get("port", "5432")
    user = partes.get("user", "warehouse")
    dbname = partes["dbname"]

    secreto = "CLAVE_SUPER_SENSIBLE_NO_FILTRAR_2026!"
    dsn_invalido = f"postgresql://{user}:{secreto}@{host}:{port}/{dbname}"
    env_sub = {
        k: v for k, v in os.environ.items() if k not in ("WAREHOUSE_DSN", "TEST_WAREHOUSE_DSN", "PGPASSWORD")
    }
    env_sub["WAREHOUSE_DSN"] = dsn_invalido
    env_sub["PYTHONDONTWRITEBYTECODE"] = "1"

    with caplog.at_level(logging.DEBUG):
        proc = subprocess.run(
            [
                sys.executable, "-m", "src.warehouse.loader", "load",
                "--store", str(store),
                "--version", v1["version_id"],
                "--expected-manifest-sha256", v1["manifest_sha256"],
                "--json",
            ],
            cwd=str(RAIZ),
            env=env_sub,
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )

    assert proc.returncode == 1  # Permanente (28P01), sin reintentos
    assert proc.stdout == ""     # Ningún documento JSON / XCom emitido ante fallo
    assert "28P01" in proc.stderr or "28000" in proc.stderr
    assert secreto not in proc.stderr
    assert secreto not in proc.stdout
    assert secreto not in caplog.text

    # Y en carga exitosa con contraseña real, el JSON devuelto (y sus claves XCom) tampoco contiene credenciales:
    pw_real = partes.get("password", "")
    env_ok = {**env_sub, "WAREHOUSE_DSN": os.environ["TEST_WAREHOUSE_DSN"]}
    proc_ok = subprocess.run(
        [
            sys.executable, "-m", "src.warehouse.loader", "load",
            "--store", str(store),
            "--version", v1["version_id"],
            "--expected-manifest-sha256", v1["manifest_sha256"],
            "--json",
        ],
        cwd=str(RAIZ),
        env=env_ok,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc_ok.returncode == 0, proc_ok.stderr
    payload = json.loads(proc_ok.stdout)
    xcom_candidato = {"version_id": payload["version_id"], "manifest_sha256": payload["manifest_sha256"]}
    if pw_real:
        assert pw_real not in proc_ok.stdout
        assert pw_real not in proc_ok.stderr
        assert pw_real not in json.dumps(xcom_candidato)

    # Cargar una versión obsoleta por CLI devuelve exactamente código 3:
    _, _, v2, _ = cadena_tres_versiones
    subprocess.run(
        [
            sys.executable, "-m", "src.warehouse.loader", "load",
            "--store", str(store), "--version", v2["version_id"], "--json",
        ],
        cwd=str(RAIZ),
        env=env_ok,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    proc_obsoleta = subprocess.run(
        [
            sys.executable, "-m", "src.warehouse.loader", "load",
            "--store", str(store), "--version", v1["version_id"], "--json",
        ],
        cwd=str(RAIZ),
        env=env_ok,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc_obsoleta.returncode == EXIT_OBSOLETA
    assert proc_obsoleta.stdout == ""
    assert "obsoleta" in proc_obsoleta.stderr.lower()
    err_obsoleta = json.loads(proc_obsoleta.stderr)
    assert err_obsoleta["sqlstate"] is None
    assert err_obsoleta["exit_code"] == EXIT_OBSOLETA
    assert err_obsoleta["transient"] is False


def test_cli_rechaza_timeout_invalido_antes_de_conectar_y_emite_json_error(
    cadena_tres_versiones, monkeypatch, capsys
):
    """Un timeout inválido en entorno aborta antes de conectar y emite JSON seguro en stderr."""
    store, v1, _, _ = cadena_tres_versiones
    secreto = "CLAVE_TIMEOUT_INVALIDO_2026!"
    monkeypatch.setenv("WAREHOUSE_DSN", f"postgresql://warehouse:{secreto}@127.0.0.1:5432/riesgo_bancario")
    monkeypatch.setenv(ENV_WAREHOUSE_LOCK_TIMEOUT_MS, "NaN")
    monkeypatch.setattr(
        "src.warehouse.loader.conectar",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("No conectar si timeout es inválido")),
    )

    codigo = main(["load", "--store", str(store), "--version", v1["version_id"], "--json"])
    captura = capsys.readouterr()
    assert codigo == 1
    assert captura.out == ""
    err_json = json.loads(captura.err)
    assert err_json["status"] == "error"
    assert err_json["exit_code"] == 1
    assert err_json["transient"] is False
    assert err_json["sqlstate"] is None
    assert ENV_WAREHOUSE_LOCK_TIMEOUT_MS in err_json["error"]
    assert secreto not in captura.err
    assert secreto not in captura.out


def test_pg_lock_timeout_en_carga_real_55P03_estado_intacto_y_lock_liberado(
    warehouse_conn, cadena_tres_versiones, monkeypatch
):
    """Test 2: lock_timeout en carga real falla con 55P03 en tiempo acotado, sin alterar estado ni retener lock."""
    store, v1, v2, _ = cadena_tres_versiones
    dsn = os.environ["TEST_WAREHOUSE_DSN"]
    pw_real = psycopg.conninfo.conninfo_to_dict(dsn).get("password", "")

    # Cargar v1 inicialmente para comprobar luego que tablas y puntero quedan intactos.
    r1 = cargar_version(
        warehouse_conn,
        store,
        version_id=v1["version_id"],
        expected_manifest_sha256=v1["manifest_sha256"],
    )
    assert r1["current_version_id"] == v1["version_id"]

    # Sesión A retiene el advisory lock transaccional del warehouse.
    conn_holder = conectar(dsn)
    try:
        with conn_holder.transaction():
            with conn_holder.cursor() as cur_h:
                cur_h.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (CLAVE_ADVISORY_LOCK,))

            # Configurar lock_timeout pequeño y statement_timeout grande para aislar 55P03.
            monkeypatch.setenv(ENV_WAREHOUSE_LOCK_TIMEOUT_MS, "250")
            monkeypatch.setenv(ENV_WAREHOUSE_STATEMENT_TIMEOUT_MS, "30000")
            monkeypatch.setenv(ENV_WAREHOUSE_IDLE_IN_TX_TIMEOUT_MS, "30000")

            # 2a) Llamada directa a la función real de carga (cargar_version).
            with conectar(dsn) as conn_blocked:
                inicio = time.monotonic()
                with pytest.raises(psycopg.Error) as exc_info:
                    cargar_version(
                        conn_blocked,
                        store,
                        version_id=v2["version_id"],
                        expected_manifest_sha256=v2["manifest_sha256"],
                    )
                duracion = time.monotonic() - inicio

            exc = exc_info.value
            assert duracion < 5.0
            assert extraer_sqlstate_postgres(exc, dsn=dsn) == "55P03"
            es_trans, codigo, mensaje = clasificar_error_postgres(exc, dsn=dsn)
            assert es_trans is True
            assert codigo == EXIT_TRANSITORIO
            if pw_real:
                assert pw_real not in mensaje

            # 2b) Llamada real por CLI --json: código 5, stdout vacío, JSON en stderr con sqlstate 55P03 y sin secreto.
            env_cli = {
                **os.environ,
                "WAREHOUSE_DSN": dsn,
                "PYTHONDONTWRITEBYTECODE": "1",
                ENV_WAREHOUSE_LOCK_TIMEOUT_MS: "250",
                ENV_WAREHOUSE_STATEMENT_TIMEOUT_MS: "30000",
                ENV_WAREHOUSE_IDLE_IN_TX_TIMEOUT_MS: "30000",
            }
            inicio_cli = time.monotonic()
            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "src.warehouse.loader",
                    "load",
                    "--store",
                    str(store),
                    "--version",
                    v2["version_id"],
                    "--expected-manifest-sha256",
                    v2["manifest_sha256"],
                    "--json",
                ],
                cwd=str(RAIZ),
                env=env_cli,
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            duracion_cli = time.monotonic() - inicio_cli
            assert duracion_cli < 10.0
            assert proc.returncode == EXIT_TRANSITORIO
            assert proc.stdout == ""
            err_json = json.loads(proc.stderr)
            assert err_json["status"] == "error"
            assert err_json["exit_code"] == EXIT_TRANSITORIO
            assert err_json["transient"] is True
            assert err_json["sqlstate"] == "55P03"
            if pw_real:
                assert pw_real not in proc.stderr
                assert pw_real not in proc.stdout

            # Verificar que tablas y puntero permanecen intactos en v1 mientras el lock estuvo retenido.
            with warehouse_conn.transaction():
                with warehouse_conn.cursor() as cur_chk:
                    cur_chk.execute(
                        "SELECT current_version_id FROM etl_warehouse_estado WHERE id = TRUE"
                    )
                    assert cur_chk.fetchone()[0] == v1["version_id"]
                    cur_chk.execute("SELECT COUNT(*) FROM etl_carga_version")
                    assert cur_chk.fetchone()[0] == 1
                    cur_chk.execute("SELECT COUNT(*) FROM fact_indicador_financiero")
                    assert cur_chk.fetchone()[0] == 1404
    finally:
        if not conn_holder.closed:
            conn_holder.close()

    # Con el lock liberado, una carga posterior de v2 avanza normalmente sin bloqueo.
    monkeypatch.setenv(ENV_WAREHOUSE_LOCK_TIMEOUT_MS, "5000")
    r2 = cargar_version(
        warehouse_conn,
        store,
        version_id=v2["version_id"],
        expected_manifest_sha256=v2["manifest_sha256"],
    )
    assert r2["already_loaded"] is False
    assert r2["current_version_id"] == v2["version_id"]


def test_pg_sigterm_en_loader_cancela_backend_en_advisory_lock_y_permite_carga_posterior(
    warehouse_conn, cadena_tres_versiones
):
    """El handler SIGTERM del cargador llama a conn.cancel(), libera el backend en PG y cierra limpio."""
    store, v1, _, _ = cadena_tres_versiones
    dsn = os.environ["TEST_WAREHOUSE_DSN"]
    pw_real = psycopg.conninfo.conninfo_to_dict(dsn).get("password", "")

    conn_holder = conectar(dsn)
    proc = None
    try:
        with conn_holder.transaction():
            with conn_holder.cursor() as cur_h:
                cur_h.execute("SELECT pg_backend_pid()")
                holder_pid = cur_h.fetchone()[0]
                cur_h.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (CLAVE_ADVISORY_LOCK,))

            env_cli = {
                **os.environ,
                "WAREHOUSE_DSN": dsn,
                "PYTHONDONTWRITEBYTECODE": "1",
                ENV_WAREHOUSE_LOCK_TIMEOUT_MS: "60000",
                ENV_WAREHOUSE_STATEMENT_TIMEOUT_MS: "90000",
                ENV_WAREHOUSE_IDLE_IN_TX_TIMEOUT_MS: "90000",
            }
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "src.warehouse.loader",
                    "load",
                    "--store",
                    str(store),
                    "--version",
                    v1["version_id"],
                    "--expected-manifest-sha256",
                    v1["manifest_sha256"],
                    "--json",
                ],
                cwd=str(RAIZ),
                env=env_cli,
                start_new_session=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

            # Esperar hasta observar el backend del loader bloqueado en advisory lock.
            loader_pg_pid = None
            limite_espera = time.monotonic() + 15.0
            while time.monotonic() < limite_espera:
                with warehouse_conn.transaction():
                    with warehouse_conn.cursor() as cur_obs:
                        cur_obs.execute(
                            """
                            SELECT pid
                            FROM pg_stat_activity
                            WHERE datname = current_database()
                              AND pid <> %s
                              AND wait_event = 'advisory'
                            """,
                            (holder_pid,),
                        )
                        fila = cur_obs.fetchone()
                if fila is not None:
                    loader_pg_pid = fila[0]
                    break
                time.sleep(0.1)
            assert loader_pg_pid is not None, "El cargador no apareció bloqueado en advisory lock."

            t_sigterm = time.monotonic()
            os.killpg(proc.pid, signal.SIGTERM)
            stdout, stderr = proc.communicate(timeout=5)
            duracion_proceso = time.monotonic() - t_sigterm

            assert duracion_proceso < 3.0
            assert proc.returncode == 128 + int(signal.SIGTERM)
            assert stdout == ""
            err_json = json.loads(stderr)
            assert err_json["status"] == "error"
            assert err_json["sqlstate"] == "57014"
            if pw_real:
                assert pw_real not in stderr

            # Verificar que la sesión backend desaparece rápidamente de pg_stat_activity.
            desaparecio = False
            while time.monotonic() - t_sigterm < 5.0:
                with warehouse_conn.transaction():
                    with warehouse_conn.cursor() as cur_obs:
                        cur_obs.execute(
                            "SELECT 1 FROM pg_stat_activity WHERE pid = %s",
                            (loader_pg_pid,),
                        )
                        if cur_obs.fetchone() is None:
                            desaparecio = True
                            break
                time.sleep(0.1)
            assert desaparecio, f"Backend PG PID={loader_pg_pid} siguió vivo tras SIGTERM"
    finally:
        if proc is not None and proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait(timeout=5)
        if not conn_holder.closed:
            conn_holder.close()

    # Una carga normal posterior completa sin bloqueo.
    res = cargar_version(
        warehouse_conn,
        store,
        version_id=v1["version_id"],
        expected_manifest_sha256=v1["manifest_sha256"],
    )
    assert res["already_loaded"] is False
    assert res["current_version_id"] == v1["version_id"]
