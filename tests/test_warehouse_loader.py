"""Pruebas unitarias y de integración real en PostgreSQL del cargador warehouse."""

from datetime import date
from decimal import Decimal
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from src.pipeline import historico, publicacion
from src.warehouse.db import conectar, inicializar_esquema
from src.warehouse.loader import (
    FILAS_BCRP_ESPERADAS,
    FILAS_SBS_ESPERADAS,
    FILAS_TOTALES_ESPERADAS,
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
def store_publicado(tmp_path):
    """Crea un almacén histórico real en tmp_path con una versión inmutable publicada."""
    store = tmp_path / "store"
    historico.inicializar(store)
    reconstruido = historico.reconstruir(store)
    publicado = publicacion.publicar(store, candidato=reconstruido.name)
    return store, publicado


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


def test_preparar_lote_desde_version_publicada(store_publicado):
    """Prepara exactamente 1,404 hechos (1,296 SBS + 108 BCRP) y 4 dimensiones desde v-HASH."""
    store, publicado = store_publicado
    resuelta_latest = resolver_fuente_version(store)
    resuelta_explicita = resolver_fuente_version(store, version_id=publicado["version_id"])
    assert resuelta_latest == resuelta_explicita

    lote = preparar_lote_desde_version(resuelta_latest)
    assert lote["version_id"] == publicado["version_id"]
    assert lote["manifest_sha256"] == publicado["manifest_sha256"]
    assert lote["filas_sbs"] == FILAS_SBS_ESPERADAS
    assert lote["filas_bcrp"] == FILAS_BCRP_ESPERADAS
    assert lote["filas_totales"] == FILAS_TOTALES_ESPERADAS
    assert len(lote["bancos"]) == 7
    assert len(lote["fechas"]) == 36
    assert len(lote["indicadores"]) == 6
    assert len(lote["tipos_credito"]) == 3
    assert all(isinstance(fila[4], Decimal) for fila in lote["hechos"])


def test_preparar_lote_rechaza_entidad_o_valor_invalido(tmp_path):
    """Fail-fast ante banco no catalogado o valor NaN en los hechos CSV."""
    sbs_mal = tmp_path / "sbs.csv"
    bcrp_ok = tmp_path / "bcrp.csv"
    sbs_mal.write_text(
        "fecha_id,banco_id,tipo_credito_id,indicador_id,valor\n"
        "2023-01,Banco Desconocido,Consumo,Morosidad,3.5\n",
        encoding="utf-8",
    )
    bcrp_ok.write_text(
        "fecha_id,banco_id,tipo_credito_id,indicador_id,valor\n"
        "2023-01,Macro,Macro,tipo_cambio,3.8\n",
        encoding="utf-8",
    )
    falsa = publicacion.VersionResuelta(
        "v-" + "a" * 64, "b" * 64, tmp_path, sbs_mal, bcrp_ok, bcrp_ok, bcrp_ok
    )
    with pytest.raises(ValueError, match="banco_id no reconocido"):
        preparar_lote_desde_version(falsa)

    sbs_mal.write_text(
        "fecha_id,banco_id,tipo_credito_id,indicador_id,valor\n"
        "2023-01,BCP,Consumo,Morosidad,NaN\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="no finito"):
        preparar_lote_desde_version(falsa)


def test_cli_sin_dsn_falla_con_stdout_vacio(monkeypatch, capsys):
    """En modo --json, un error deja stdout vacío, escribe en stderr y retorna código 1."""
    monkeypatch.delenv("WAREHOUSE_DSN", raising=False)
    codigo = main(["verify", "--json"])
    salida = capsys.readouterr()
    assert codigo == 1
    assert salida.out == ""
    assert "WAREHOUSE_DSN" in salida.err


def test_pg_carga_end_to_end_e_idempotencia(warehouse_conn, store_publicado):
    """Carga 1,404 hechos desde versión publicada real y valida idempotencia en repetición."""
    store, publicado = store_publicado

    primera = cargar_version(warehouse_conn, store)
    assert primera["already_loaded"] is False
    assert primera["version_id"] == publicado["version_id"]
    assert primera["manifest_sha256"] == publicado["manifest_sha256"]
    assert primera["filas_sbs"] == 1296
    assert primera["filas_bcrp"] == 108
    assert primera["filas_totales"] == 1404
    assert primera["nulos"] == 0
    assert Decimal(primera["anclas_verificadas"]["2023-01"]) == Decimal("49.820000")
    assert Decimal(primera["anclas_verificadas"]["2024-01"]) == Decimal("57.450000")
    assert Decimal(primera["anclas_verificadas"]["2025-01"]) == Decimal("60.430000")

    # Segunda ejecución sobre la misma versión: idempotente, sin duplicar filas ni versiones.
    segunda = cargar_version(warehouse_conn, store, version_id=publicado["version_id"])
    assert segunda["already_loaded"] is True
    assert segunda["filas_totales"] == 1404

    with warehouse_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM dim_banco")
        assert cur.fetchone()[0] == 7
        cur.execute("SELECT COUNT(*) FROM dim_fecha")
        assert cur.fetchone()[0] == 36
        cur.execute("SELECT COUNT(*) FROM dim_indicador")
        assert cur.fetchone()[0] == 6
        cur.execute("SELECT COUNT(*) FROM dim_tipo_credito")
        assert cur.fetchone()[0] == 3
        cur.execute("SELECT COUNT(*) FROM etl_carga_version")
        assert cur.fetchone()[0] == 1
        cur.execute("SELECT COUNT(*) FROM fact_indicador_financiero")
        assert cur.fetchone()[0] == 1404


def test_pg_rollback_atomico_ante_ancla_corrupta(warehouse_conn, store_publicado):
    """Si falla la verificación post-carga de anclas, la transacción revierte por completo."""
    store, _ = store_publicado
    resuelta = resolver_fuente_version(store)
    lote = preparar_lote_desde_version(resuelta)

    hechos_alterados = []
    alterado = False
    for fila in lote["hechos"]:
        if (
            fila[0] == "Total Banca Múltiple"
            and fila[1] == "2023-01"
            and fila[2] == "Tasa Activa MN"
            and fila[3] == "Consumo"
        ):
            hechos_alterados.append((*fila[:4], Decimal("99.990000"), fila[5]))
            alterado = True
        else:
            hechos_alterados.append(fila)
    assert alterado
    lote["hechos"] = hechos_alterados

    with pytest.raises(ValueError, match="Ancla histórica desviada"):
        _cargar_lote_en_transaccion(warehouse_conn, lote)

    with warehouse_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM fact_indicador_financiero")
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT COUNT(*) FROM etl_carga_version")
        assert cur.fetchone()[0] == 0


def test_pg_cli_json_load_y_verify_end_to_end(warehouse_conn, store_publicado):
    """Valida la CLI completa (load --json y verify --json) como subproceso real contra PG 16."""
    store, publicado = store_publicado
    dsn = os.environ["TEST_WAREHOUSE_DSN"]
    env = {**os.environ, "WAREHOUSE_DSN": dsn, "PYTHONDONTWRITEBYTECODE": "1"}

    res_load = subprocess.run(
        [sys.executable, "-m", "src.warehouse.loader", "load", "--store", str(store), "--json"],
        cwd=str(RAIZ),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert res_load.returncode == 0, res_load.stderr
    datos_load = json.loads(res_load.stdout)
    assert datos_load["schema_version"] == 1
    assert datos_load["operation"] == "load"
    assert datos_load["status"] == "loaded"
    assert datos_load["already_loaded"] is False
    assert datos_load["version_id"] == publicado["version_id"]
    assert datos_load["filas_totales"] == 1404

    res_repeat = subprocess.run(
        [
            sys.executable, "-m", "src.warehouse.loader", "load",
            "--store", str(store), "--version", publicado["version_id"], "--json",
        ],
        cwd=str(RAIZ),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert res_repeat.returncode == 0, res_repeat.stderr
    datos_repeat = json.loads(res_repeat.stdout)
    assert datos_repeat["status"] == "already-loaded"
    assert datos_repeat["already_loaded"] is True

    res_verify = subprocess.run(
        [sys.executable, "-m", "src.warehouse.loader", "verify", "--json"],
        cwd=str(RAIZ),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert res_verify.returncode == 0, res_verify.stderr
    datos_verify = json.loads(res_verify.stdout)
    assert datos_verify["schema_version"] == 1
    assert datos_verify["operation"] == "verify"
    assert datos_verify["status"] == "verified"
    assert datos_verify["filas_totales"] == 1404
    assert verificar_carga_sql(warehouse_conn)["filas_totales"] == 1404
