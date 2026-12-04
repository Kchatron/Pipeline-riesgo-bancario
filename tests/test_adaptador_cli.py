"""Contrato del adaptador con procesos simulados: sin Airflow, Docker, Excel ni red."""

from copy import deepcopy
import fcntl
import json
import multiprocessing
import os
import signal
import sys
import threading
import time
from unittest.mock import MagicMock

import pytest

from src.orquestacion import adaptador_cli as a


INGEST = "ingest-" + "a" * 32
REBUILD = "rebuild-" + "b" * 32
VERSION = "v-" + "c" * 64
HUELLA = "d" * 64
STORE = "/store/historico"


def resultado(operacion, candidato=None, version=None, actual=False):
    es_version = version is not None or operacion == "publish"
    identificador = (version or VERSION) if es_version else (
        INGEST if operacion == "ingest" else REBUILD if operacion == "rebuild" else candidato or "initial")
    datos = {"schema_version": 1, "operation": operacion, "manifest_sha256": HUELLA,
             "path": f"{STORE}/{'versions' if es_version else 'work'}/{identificador}",
             "version_id" if es_version else "candidate_id": identificador}
    if operacion == "publish":
        datos.update(status="already-current" if actual else "published", already_current=actual)
    else:
        etapa = "version" if es_version else ("init" if identificador == "initial" else identificador.split("-")[0])
        datos.update(stage="historical-" + etapa, status={"version": "complete", "init": "prepared",
                                                        "ingest": "sources-validated", "rebuild": "prepared"}[etapa])
        if etapa in ("ingest", "rebuild"):
            origen = candidato if operacion == "rebuild" else "initial"
            datos["source_candidate"] = {"id": origen, "manifest_sha256": HUELLA}
        if etapa == "ingest":
            datos["month"] = "2024-06"
    return datos


@pytest.fixture
def proceso(monkeypatch):
    hijo = MagicMock(pid=12345, returncode=0)
    hijo.communicate.return_value = (json.dumps(resultado("verify")).encode(), b"progreso\nevidencia: /store/diagnostico.json\n")
    popen = MagicMock(return_value=hijo)
    monkeypatch.setattr(a.subprocess, "Popen", popen)
    return hijo, popen


@pytest.mark.parametrize("operacion,opciones,actual", [
    ("ingest", {"candidato": "initial", "mes": "2024-06", "sbs_dir": "/sources/sbs"}, False),
    ("rebuild", {"candidato": "initial"}, False),
    ("rebuild", {"candidato": INGEST}, False),
    ("verify", {}, False),
    ("verify", {"candidato": INGEST}, False),
    ("verify", {"candidato": REBUILD}, False),
    ("verify", {"version": VERSION}, False),
    ("publish", {"candidato": REBUILD}, False),
    ("publish", {"candidato": REBUILD}, True),
])
def test_exito_y_comando_explicito(proceso, capsys, operacion, opciones, actual):
    hijo, popen = proceso
    esperado = resultado(operacion, opciones.get("candidato"), opciones.get("version"), actual)
    hijo.communicate.return_value = (json.dumps(esperado).encode(), b"progreso separado\n")
    assert a.AdaptadorCLI().ejecutar(operacion, store=STORE, **opciones) == esperado
    argumentos = popen.call_args.args[0]
    assert argumentos[:6] == ["/opt/pipeline-python", "-m", "src.pipeline.historico", operacion, "--store", STORE]
    assert argumentos.count("--json") == 1
    if operacion == "ingest":
        assert argumentos[-4:] == ["--month", "2024-06", "--sbs-dir", "/sources/sbs"]
    if operacion == "verify" and "version" in opciones:
        assert argumentos[-2:] == ["--version", VERSION]
    assert popen.call_args.kwargs == {"cwd": "/opt/project", "start_new_session": True,
                                    "stdout": a.subprocess.PIPE, "stderr": a.subprocess.PIPE}
    assert popen.call_count == 1  # No resolve ni segunda consulta a LATEST.
    salida = capsys.readouterr()
    assert salida.out == "" and salida.err == "progreso separado\n"


@pytest.mark.parametrize("codigo", [1, 2, 3, 4, 127, -signal.SIGTERM])
def test_codigo_no_cero_precede_json_y_conserva_evidencia(proceso, codigo, capsys):
    hijo, _ = proceso
    hijo.returncode = codigo
    hijo.communicate.return_value = (b"NO ES JSON", "fase=latest-visible; diagnóstico=/store/fallo.json\n".encode())
    with pytest.raises(a.ErrorCLI) as error:
        a.AdaptadorCLI().ejecutar("publish", store=STORE, candidato=REBUILD)
    assert error.value.returncode == codigo
    assert error.value.stdout == "NO ES JSON"
    assert error.value.stderr == "fase=latest-visible; diagnóstico=/store/fallo.json\n"
    assert capsys.readouterr().err == error.value.stderr


@pytest.mark.parametrize("texto", ["", "progreso\n{}", "{}\n{}", "[]", "null", '{"schema_version": 1, "schema_version": 1}', '{"x": NaN}'])
def test_rechaza_stdout_fuera_de_contrato(proceso, texto):
    hijo, _ = proceso
    hijo.communicate.return_value = (texto.encode(), b"")
    with pytest.raises(a.ErrorContratoCLI):
        a.AdaptadorCLI().ejecutar("verify", store=STORE)


@pytest.mark.parametrize("campo,valor", [
    ("schema_version", 2), ("schema_version", True), ("operation", "resolve"),
    ("candidate_id", "../../escape"), ("candidate_id", INGEST),
    ("manifest_sha256", "abc"), ("path", "/otro/work/initial"),
    ("stage", "historical-ingest"), ("status", "failed"), ("extra", "no previsto"),
])
def test_rechaza_identidad_estado_esquema_y_ruta(proceso, campo, valor):
    hijo, _ = proceso
    datos = resultado("verify")
    datos[campo] = valor
    hijo.communicate.return_value = (json.dumps(datos).encode(), b"")
    with pytest.raises(a.ErrorContratoCLI):
        a.AdaptadorCLI().ejecutar("verify", store=STORE)


@pytest.mark.parametrize("cambio", ["mes", "origen", "hash_origen", "campo_ausente", "prefijo"])
def test_ingesta_valida_mes_origen_y_campos(proceso, cambio):
    hijo, _ = proceso
    datos = resultado("ingest")
    if cambio == "mes":
        datos["month"] = "2025-02"
    elif cambio == "origen":
        datos["source_candidate"]["id"] = INGEST
    elif cambio == "hash_origen":
        datos["source_candidate"]["manifest_sha256"] = "no hash"
    elif cambio == "campo_ausente":
        del datos["source_candidate"]
    else:
        datos["candidate_id"] = REBUILD
        datos["path"] = f"{STORE}/work/{REBUILD}"
    hijo.communicate.return_value = (json.dumps(datos).encode(), b"")
    with pytest.raises(a.ErrorContratoCLI):
        a.AdaptadorCLI().ejecutar("ingest", store=STORE, candidato="initial", mes="2024-06", sbs_dir="/sources/sbs")


@pytest.mark.parametrize("cambio", ["version", "already_current", "estado"])
def test_publicacion_no_acepta_identidad_o_estado_incoherente(proceso, cambio):
    hijo, _ = proceso
    datos = resultado("publish", REBUILD)
    datos[{"version": "version_id", "already_current": "already_current", "estado": "status"}[cambio]] = {
        "version": "v-escape", "already_current": 1, "estado": "already-current"}[cambio]
    hijo.communicate.return_value = (json.dumps(datos).encode(), b"")
    with pytest.raises(a.ErrorContratoCLI):
        a.AdaptadorCLI().ejecutar("publish", store=STORE, candidato=REBUILD)


def test_verify_version_no_sustituye_la_solicitada(proceso):
    hijo, _ = proceso
    hijo.communicate.return_value = (json.dumps(resultado("verify", version=VERSION)).encode(), b"")
    with pytest.raises(a.ErrorContratoCLI, match="otro candidato o versión"):
        a.AdaptadorCLI().ejecutar("verify", store=STORE, version="v-" + "e" * 64)


@pytest.mark.parametrize("codigo", [0, 4])
def test_utf8_invalido_no_oculta_codigo_de_publicacion(proceso, codigo):
    hijo, _ = proceso
    hijo.returncode = codigo
    hijo.communicate.return_value = (b"\xff", b"evidencia conservada\n")
    with pytest.raises(a.ErrorContratoCLI if codigo == 0 else a.ErrorCLI) as error:
        a.AdaptadorCLI().ejecutar("publish", store=STORE, candidato=REBUILD)
    if codigo == 4:
        assert error.value.returncode == 4
        assert error.value.stderr == "evidencia conservada\n"


def test_rebuild_rechaza_otro_origen(proceso):
    hijo, _ = proceso
    hijo.communicate.return_value = (json.dumps(resultado("rebuild", "initial")).encode(), b"")
    with pytest.raises(a.ErrorContratoCLI, match="otro candidato"):
        a.AdaptadorCLI().ejecutar("rebuild", store=STORE, candidato=INGEST)


def test_lanzador_ausente_conserva_error_original(proceso):
    _, popen = proceso
    original = FileNotFoundError("/opt/pipeline-python")
    popen.side_effect = original
    with pytest.raises(FileNotFoundError) as error:
        a.AdaptadorCLI().ejecutar("verify", store=STORE)
    assert error.value is original


@pytest.mark.parametrize("operacion,opciones", [
    ("resolve", {}), ("init", {}), ("verify", {"candidato": "../initial"}),
    ("verify", {"candidato": "initial", "version": VERSION}), ("verify", {"version": "v-abc"}),
    ("ingest", {"candidato": "initial", "mes": "2026-01", "sbs_dir": "/sources/sbs"}),
    ("ingest", {"candidato": "initial", "mes": "2024-6", "sbs_dir": "/sources/sbs"}),
    ("ingest", {"candidato": INGEST, "mes": "2024-06", "sbs_dir": "/sources/sbs"}),
    ("rebuild", {"candidato": REBUILD}), ("rebuild", {}),
    ("publish", {"candidato": "initial"}), ("publish", {"version": VERSION}),
    ("verify", {"mes": "2024-06"}), ("verify", {"sbs_dir": "/sources/sbs"}),
])
def test_argumentos_invalidos_no_inician_proceso(proceso, operacion, opciones):
    _, popen = proceso
    with pytest.raises(ValueError):
        a.AdaptadorCLI().ejecutar(operacion, store=STORE, **opciones)
    popen.assert_not_called()


@pytest.mark.parametrize("store", ["relativo", "/store/../otro"])
def test_store_absoluto_sin_escape(proceso, store):
    with pytest.raises(ValueError):
        a.AdaptadorCLI().ejecutar("verify", store=store)
    proceso[1].assert_not_called()


def test_cancelar_antes_impide_crear_subproceso(proceso):
    adaptador = a.AdaptadorCLI()
    adaptador.cancelar()
    with pytest.raises(a.CancelacionCLI):
        adaptador.ejecutar("verify", store=STORE)
    proceso[1].assert_not_called()


def test_cancelacion_mata_grupo_y_no_emite_exito_aunque_hijo_devuelva_json(proceso, monkeypatch):
    hijo, _ = proceso
    adaptador = a.AdaptadorCLI()
    matar = MagicMock()
    monkeypatch.setattr(a.os, "killpg", matar)
    salida = deepcopy(hijo.communicate.return_value)

    def terminar():
        adaptador.cancelar()
        return salida

    hijo.communicate.side_effect = terminar
    with pytest.raises(a.CancelacionCLI, match="LATEST puede haber cambiado"):
        adaptador.ejecutar("verify", store=STORE)
    matar.assert_called_once_with(hijo.pid, signal.SIGTERM)


@pytest.mark.parametrize("interrupcion", [KeyboardInterrupt(), SystemExit(143)])
def test_interrupcion_espera_hijo_y_propaga_excepcion_original(proceso, monkeypatch, interrupcion, capsys):
    hijo, _ = proceso
    matar = MagicMock()
    monkeypatch.setattr(a.os, "killpg", matar)
    hijo.communicate.side_effect = [interrupcion, (b"", b"evidencia tras cancelar\n")]
    with pytest.raises(type(interrupcion)) as error:
        a.AdaptadorCLI().ejecutar("verify", store=STORE)
    assert error.value is interrupcion
    matar.assert_called_once_with(hijo.pid, signal.SIGTERM)
    assert hijo.communicate.call_count == 2
    assert capsys.readouterr().err == "evidencia tras cancelar\n"


def test_interrupcion_escala_a_sigkill_si_hijo_no_termina_tras_gracia(proceso, monkeypatch, capsys):
    hijo, _ = proceso
    matar = MagicMock()
    monkeypatch.setattr(a.os, "killpg", matar)
    interrupcion = KeyboardInterrupt()
    hijo.communicate.side_effect = [
        interrupcion,
        a.subprocess.TimeoutExpired(cmd=["cli"], timeout=a.GRACIA_CANCELACION_S),
        (b"", b"forzado con sigkill\n"),
    ]
    with pytest.raises(KeyboardInterrupt):
        a.AdaptadorCLI().ejecutar("verify", store=STORE)
    assert [llamada.args for llamada in matar.call_args_list] == [
        (hijo.pid, signal.SIGTERM),
        (hijo.pid, signal.SIGKILL),
    ]
    assert hijo.communicate.call_count == 3
    assert capsys.readouterr().err == "forzado con sigkill\n"


def test_grupo_ya_terminado_no_oculta_interrupcion(proceso, monkeypatch):
    hijo, _ = proceso
    monkeypatch.setattr(a.os, "killpg", MagicMock(side_effect=ProcessLookupError()))
    hijo.communicate.side_effect = [KeyboardInterrupt(), (b"", b"")]
    with pytest.raises(KeyboardInterrupt):
        a.AdaptadorCLI().ejecutar("verify", store=STORE)


def test_instancia_no_repite_operacion(proceso):
    adaptador = a.AdaptadorCLI()
    adaptador.ejecutar("verify", store=STORE)
    with pytest.raises(RuntimeError, match="una instancia"):
        adaptador.ejecutar("verify", store=STORE)
    assert proceso[1].call_count == 1


@pytest.mark.parametrize("momento", ["arranque", "validacion"])
def test_cancelacion_reentrante_en_mismo_hilo_no_bloquea_ni_devuelve_exito(monkeypatch, momento):
    # Un proceso de prueba permite detectar el deadlock sin dejar un hilo colgado.
    # Los únicos procesos reales son estos workers; Popen y killpg son simulados.
    contexto = multiprocessing.get_context("fork")
    lectura, escritura = contexto.Pipe(duplex=False)

    def comprobar():
        lectura.close()
        eventos = []
        adaptador = a.AdaptadorCLI()
        hijo = MagicMock(pid=12345, returncode=0)

        def esperar():
            eventos.append("esperado")
            return json.dumps(resultado("verify")).encode(), b""

        def crear(*args, **kwargs):
            eventos.append("arranque")
            if momento == "arranque":
                adaptador.cancelar()  # Mismo hilo, antes de asignar _proceso.
            eventos.append("creado")
            return hijo

        validar_original = a._validar

        def validar(*args, **kwargs):
            if momento == "validacion":
                adaptador.cancelar()  # Mismo hilo dentro de la validación.
            return validar_original(*args, **kwargs)

        hijo.communicate.side_effect = esperar
        monkeypatch.setattr(a.subprocess, "Popen", crear)
        monkeypatch.setattr(a, "_validar", validar)
        monkeypatch.setattr(a.os, "killpg", lambda pid, senal: eventos.append([pid, int(senal)]))
        try:
            adaptador.ejecutar("verify", store=STORE)
        except a.CancelacionCLI:
            escritura.send({"cancelado": True, "eventos": eventos, "esperas": hijo.communicate.call_count,
                            "proceso_liberado": adaptador._proceso is None})
        except BaseException as error:
            escritura.send({"error": repr(error)})
        else:
            escritura.send({"cancelado": False})
        finally:
            escritura.close()

    worker = contexto.Process(target=comprobar)
    worker.start()
    escritura.close()
    try:
        # Es un límite para detectar bloqueo, no una pausa para ordenar la carrera.
        assert lectura.poll(5), f"cancelar() quedó bloqueado durante {momento}"
        informe = lectura.recv()
        worker.join(timeout=5)
        assert worker.exitcode == 0
        assert informe.get("cancelado") is True, informe
        assert informe["esperas"] == 1 and informe["proceso_liberado"]
        senal = [12345, int(signal.SIGTERM)]
        assert informe["eventos"] == (["arranque", "creado", senal, "esperado"] if momento == "arranque"
                                      else ["arranque", "creado", "esperado", senal])
    finally:
        if worker.is_alive():
            worker.kill()
        worker.join(timeout=5)
        lectura.close()


def resultado_load_warehouse(
    *,
    version=VERSION,
    huella=HUELLA,
    already_loaded=False,
    filas_sbs=600,
    filas_bcrp=50,
):
    filas_totales = filas_sbs + filas_bcrp
    return {
        "schema_version": 1,
        "operation": "load",
        "status": "already-loaded" if already_loaded else "loaded",
        "version_id": version,
        "manifest_sha256": huella,
        "already_loaded": already_loaded,
        "previous_warehouse_version_id": None,
        "publication_base_version_id": None,
        "filas_insertadas": 0 if already_loaded else filas_totales,
        "filas_actualizadas": 0,
        "filas_sin_cambio": filas_totales if already_loaded else 0,
        "filas_sbs": filas_sbs,
        "filas_bcrp": filas_bcrp,
        "filas_totales": filas_totales,
        "nulos": 0,
        "anclas_verificadas": {"2023-01": "49.820000", "2024-01": "57.450000", "2025-01": "60.430000"},
        "current_version_id": version,
        "current_manifest_sha256": huella,
        "claves_extra_warehouse": 0,
        "claves_faltantes_warehouse": 0,
        "diferencia_simetrica_contenido": 0,
    }


@pytest.mark.parametrize("already_loaded", [False, True])
def test_load_warehouse_comando_coherencia_interna_y_already_loaded(proceso, already_loaded):
    """Valida comando --version/--expected-manifest-sha256 y coherencia interna sin fijar 1296/108/1404."""
    hijo, popen = proceso
    esperado = resultado_load_warehouse(already_loaded=already_loaded, filas_sbs=600, filas_bcrp=50)
    hijo.communicate.return_value = (json.dumps(esperado).encode(), b"")

    obtenido = a.AdaptadorCLI().ejecutar(
        "load_warehouse",
        store=STORE,
        version=VERSION,
        expected_manifest_sha256=HUELLA,
    )
    assert obtenido == esperado
    argv = popen.call_args.args[0]
    assert argv == [
        "/opt/pipeline-python",
        "-m",
        "src.warehouse.loader",
        "load",
        "--store",
        STORE,
        "--version",
        VERSION,
        "--expected-manifest-sha256",
        HUELLA,
        "--json",
    ]
    assert "--dsn" not in argv
    assert "LATEST" not in argv


@pytest.mark.parametrize("opciones", [
    {},
    {"version": VERSION},
    {"expected_manifest_sha256": HUELLA},
    {"version": "v-invalida", "expected_manifest_sha256": HUELLA},
    {"version": VERSION, "expected_manifest_sha256": "no-sha256"},
    {"version": VERSION, "expected_manifest_sha256": HUELLA, "candidato": REBUILD},
    {"version": VERSION, "expected_manifest_sha256": HUELLA, "mes": "2024-06"},
])
def test_load_warehouse_argumentos_invalidos_no_inician_proceso(proceso, opciones):
    _, popen = proceso
    with pytest.raises(ValueError):
        a.AdaptadorCLI().ejecutar("load_warehouse", store=STORE, **opciones)
    popen.assert_not_called()


@pytest.mark.parametrize("mutacion", [
    "suma_fuentes",
    "suma_desglose",
    "already_loaded_con_inserciones",
    "status_incoherente",
    "current_version_distinta",
    "current_hash_distinto",
    "diff_contenido_no_cero",
    "claves_extra_no_cero",
    "nulos_no_cero",
    "anclas_vacias",
])
def test_load_warehouse_rechaza_respuestas_incoherentes(proceso, mutacion):
    hijo, _ = proceso
    datos = resultado_load_warehouse(already_loaded=(mutacion == "already_loaded_con_inserciones"))
    if mutacion == "suma_fuentes":
        datos["filas_totales"] += 1
        datos["filas_insertadas"] += 1
    elif mutacion == "suma_desglose":
        datos["filas_sin_cambio"] = 1
    elif mutacion == "already_loaded_con_inserciones":
        datos["filas_insertadas"] = 1
        datos["filas_sin_cambio"] -= 1
    elif mutacion == "status_incoherente":
        datos["status"] = "already-loaded"
    elif mutacion == "current_version_distinta":
        datos["current_version_id"] = "v-" + "f" * 64
    elif mutacion == "current_hash_distinto":
        datos["current_manifest_sha256"] = "f" * 64
    elif mutacion == "diff_contenido_no_cero":
        datos["diferencia_simetrica_contenido"] = 1
    elif mutacion == "claves_extra_no_cero":
        datos["claves_extra_warehouse"] = 1
    elif mutacion == "nulos_no_cero":
        datos["nulos"] = 1
    elif mutacion == "anclas_vacias":
        datos["anclas_verificadas"] = {}
    hijo.communicate.return_value = (json.dumps(datos).encode(), b"")
    with pytest.raises(a.ErrorContratoCLI):
        a.AdaptadorCLI().ejecutar(
            "load_warehouse", store=STORE, version=VERSION, expected_manifest_sha256=HUELLA
        )


def test_load_warehouse_parsea_error_json_y_redacta_secretos(proceso, monkeypatch, capsys):
    hijo, _ = proceso
    secreto = "CLAVE_ADAPTADOR_4D_999!"
    dsn = f"postgresql://warehouse:{secreto}@postgres-warehouse:5432/riesgo_bancario"
    monkeypatch.setenv("WAREHOUSE_DSN", dsn)
    monkeypatch.setenv("PGPASSWORD", secreto)

    # Error transitorio código 5 con JSON estructurado en stderr.
    hijo.returncode = 5
    err_json = {
        "schema_version": 1,
        "operation": "load",
        "status": "error",
        "exit_code": 5,
        "transient": True,
        "sqlstate": "55P03",
        "error": f"lock timeout con {dsn}",
    }
    hijo.communicate.return_value = (b"", (json.dumps(err_json) + "\n").encode())
    with pytest.raises(a.ErrorCLI) as exc_info:
        a.AdaptadorCLI().ejecutar(
            "load_warehouse", store=STORE, version=VERSION, expected_manifest_sha256=HUELLA
        )
    assert exc_info.value.returncode == 5
    assert exc_info.value.sqlstate == "55P03"
    assert exc_info.value.error_json["transient"] is True
    assert secreto not in exc_info.value.stderr
    assert secreto not in str(exc_info.value)
    assert secreto not in capsys.readouterr().err

    # Error libpq plano sin JSON/sqlstate (DNS / Connection refused) conserva código 5 y redacta secreto.
    hijo.returncode = 5
    hijo.communicate.return_value = (
        b"",
        f"could not translate host name ({dsn}) PGPASSWORD={secreto}\n".encode(),
    )
    with pytest.raises(a.ErrorCLI) as exc_libpq:
        a.AdaptadorCLI().ejecutar(
            "load_warehouse", store=STORE, version=VERSION, expected_manifest_sha256=HUELLA
        )
    assert exc_libpq.value.returncode == 5
    assert exc_libpq.value.error_json is None
    assert exc_libpq.value.sqlstate is None
    assert secreto not in exc_libpq.value.stderr
    assert secreto not in capsys.readouterr().err


@pytest.mark.parametrize("ignora_sigterm", [False, True])
def test_cancelacion_real_termina_hijo_nieto_y_libera_lock_sin_huerfanos(tmp_path, monkeypatch, ignora_sigterm):
    """Con subproceso real: SIGTERM termina limpio o escala a SIGKILL tras gracia; cero huérfanos y lock libre."""
    lock_file = tmp_path / f"warehouse_{ignora_sigterm}.lock"
    ready_file = tmp_path / f"pids_{ignora_sigterm}.json"
    worker_script = tmp_path / f"bloqueado_{ignora_sigterm}.py"
    ignorar_linea = "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n" if ignora_sigterm else ""
    worker_script.write_text(
        "import fcntl, json, signal, subprocess, sys, time\n"
        f"{ignorar_linea}"
        f"fh = open({str(lock_file)!r}, 'w')\n"
        "fcntl.flock(fh.fileno(), fcntl.LOCK_EX)\n"
        "nieto = subprocess.Popen([sys.executable, '-c', 'import signal, time; "
        f"{'signal.signal(signal.SIGTERM, signal.SIG_IGN); ' if ignora_sigterm else ''}"
        "time.sleep(60)'])\n"
        f"open({str(ready_file)!r}, 'w').write(json.dumps({{'child': __import__('os').getpid(), 'grandchild': nieto.pid}}))\n"
        "time.sleep(60)\n",
        encoding="utf-8",
    )

    monkeypatch.setattr(a, "DIRECTORIO", str(tmp_path))
    monkeypatch.setattr(a, "GRACIA_CANCELACION_S", 0.3)
    monkeypatch.setattr(
        a,
        "_argumentos",
        lambda *args, **kwargs: ([sys.executable, str(worker_script)], None),
    )

    adaptador = a.AdaptadorCLI()
    pids = {}

    def cancelar_cuando_tome_lock():
        limite = time.monotonic() + 10.0
        while time.monotonic() < limite:
            if ready_file.exists() and ready_file.stat().st_size > 0:
                pids.update(json.loads(ready_file.read_text(encoding="utf-8")))
                break
            time.sleep(0.05)
        adaptador.cancelar()

    hilo = threading.Thread(target=cancelar_cuando_tome_lock, daemon=True)
    hilo.start()
    inicio = time.monotonic()
    with pytest.raises(a.CancelacionCLI):
        adaptador.ejecutar("load_warehouse", store=STORE, version=VERSION, expected_manifest_sha256=HUELLA)
    duracion = time.monotonic() - inicio
    hilo.join(timeout=5)

    assert duracion < 10.0
    assert "child" in pids and "grandchild" in pids

    # Verificar que ni el hijo ni el nieto quedaron vivos (cero huérfanos).
    for nombre, pid in pids.items():
        limite = time.monotonic() + 3.0
        vivo = True
        while time.monotonic() < limite:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                vivo = False
                break
            time.sleep(0.05)
        assert not vivo, f"Proceso {nombre} (PID {pid}) quedó huérfano tras cancelar()"

    # Verificar que el lock quedó liberado de inmediato.
    with lock_file.open("a+") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
