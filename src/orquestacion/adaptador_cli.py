"""Subproceso aislado y contrato JSON, sin importar Airflow ni ejecutar al importar."""

import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
from threading import RLock, Timer

from src.warehouse.secretos import extraer_secretos_dsn, sanitizar_secreto


LANZADOR = "/opt/pipeline-python"
DIRECTORIO = "/opt/project"
HASH = r"[0-9a-f]{64}"
CANDIDATO = r"(?:initial|ingest-[0-9a-f]{32}|rebuild-[0-9a-f]{32})"
VERSION = rf"v-{HASH}"
PERIODO_ANCLA = r"[0-9]{4}-(?:0[1-9]|1[0-2])"
GRACIA_CANCELACION_S = 5.0


def _secretos_entorno():
    return (*extraer_secretos_dsn(os.environ.get("WAREHOUSE_DSN")), os.environ.get("PGPASSWORD"))


def _sanitizar(texto):
    return sanitizar_secreto(texto, *_secretos_entorno())


class ErrorCLI(RuntimeError):
    """Conserva el código original, ambas salidas sanitizadas y JSON de error si existe."""

    def __init__(self, codigo, stdout, stderr, *, error_json=None):
        self.returncode = codigo
        self.stdout = stdout
        self.stderr = stderr
        self.error_json = error_json
        self.sqlstate = error_json.get("sqlstate") if isinstance(error_json, dict) else None
        detalle = f" [SQLSTATE {self.sqlstate}]" if self.sqlstate else ""
        super().__init__(f"CLI histórica terminó con código {codigo}{detalle}: {stderr}")


class ErrorContratoCLI(ValueError):
    """Código cero con una respuesta que no cumple el contrato esperado."""


class CancelacionCLI(RuntimeError):
    """Ejecución cancelada; no implica que LATEST permanezca intacto."""


def _exigir(condicion, mensaje):
    if not condicion:
        raise ErrorContratoCLI(mensaje)


def _coincide(patron, valor):
    return isinstance(valor, str) and re.fullmatch(patron, valor) is not None


def _ruta(valor):
    ruta = Path(valor)
    if not ruta.is_absolute() or ".." in ruta.parts:
        raise ValueError("Se requiere una ruta absoluta sin componentes '..'.")
    return str(ruta)


def _argumentos(operacion, store, candidato, version, mes, sbs_dir, expected_manifest_sha256=None):
    if operacion not in ("ingest", "verify", "rebuild", "publish", "load_warehouse"):
        raise ValueError("Operación no admitida por el adaptador mensual.")
    if candidato is not None and not _coincide(CANDIDATO, candidato):
        raise ValueError("Identificador de candidato inválido.")
    if version is not None and not _coincide(VERSION, version):
        raise ValueError("Identificador de versión inválido.")
    if operacion == "load_warehouse":
        if candidato is not None or mes is not None or sbs_dir is not None:
            raise ValueError("load_warehouse no admite candidato, mes ni directorio SBS.")
        if version is None or not _coincide(HASH, expected_manifest_sha256):
            raise ValueError("load_warehouse requiere --version y --expected-manifest-sha256 válidos.")
        argumentos = [
            LANZADOR, "-m", "src.warehouse.loader", "load",
            "--store", _ruta(store),
            "--version", version,
            "--expected-manifest-sha256", expected_manifest_sha256,
            "--json",
        ]
        return argumentos, None
    if expected_manifest_sha256 is not None:
        raise ValueError("--expected-manifest-sha256 solo se admite en load_warehouse.")
    if version is not None and (operacion != "verify" or candidato is not None):
        raise ValueError("--version solo se admite en verify y excluye --candidate.")
    if operacion == "verify" and candidato is None and version is None:
        candidato = "initial"
    if operacion != "verify" and candidato is None:
        raise ValueError("La operación requiere un candidato explícito.")
    if operacion == "ingest" and candidato != "initial":
        raise ValueError("La ingesta mensual requiere initial.")
    if operacion == "rebuild" and candidato.startswith("rebuild-"):
        raise ValueError("No se admiten cadenas de reconstrucción.")
    if operacion == "publish" and not candidato.startswith("rebuild-"):
        raise ValueError("Publicar requiere un candidato reconstruido.")
    if operacion == "ingest":
        if not _coincide(r"202[3-5]-(?:0[1-9]|1[0-2])", mes) or sbs_dir is None:
            raise ValueError("Ingest requiere mes 2023-01–2025-12 y directorio SBS.")
    elif mes is not None or sbs_dir is not None:
        raise ValueError("Mes y directorio SBS solo se admiten en ingest.")
    argumentos = [LANZADOR, "-m", "src.pipeline.historico", operacion, "--store", _ruta(store), "--json"]
    if candidato is not None:
        argumentos.extend(["--candidate", candidato])
    if version is not None:
        argumentos.extend(["--version", version])
    if operacion == "ingest":
        argumentos.extend(["--month", mes, "--sbs-dir", _ruta(sbs_dir)])
    return argumentos, candidato


def _objeto(pares):
    resultado = {}
    for clave, valor in pares:
        _exigir(clave not in resultado, f"Campo JSON duplicado: {clave}.")
        resultado[clave] = valor
    return resultado


def _parsear_error_json(stderr):
    """Extrae el documento JSON estructurado de error desde stderr si existe."""
    texto = stderr.strip()
    if not texto:
        return None
    candidatos = [texto]
    lineas = [linea.strip() for linea in texto.splitlines() if linea.strip()]
    if len(lineas) > 1:
        candidatos.append(lineas[-1])

    def constante_invalida(valor):
        raise ValueError(f"Constante JSON no permitida: {valor}.")

    for candidato in candidatos:
        try:
            dato = json.loads(candidato, object_pairs_hook=_objeto, parse_constant=constante_invalida)
        except (ValueError, TypeError):
            continue
        if not isinstance(dato, dict) or dato.get("status") != "error":
            continue
        sqlstate = dato.get("sqlstate")
        if sqlstate is not None and not isinstance(sqlstate, str):
            continue
        transient = dato.get("transient")
        if transient is not None and type(transient) is not bool:
            continue
        exit_code = dato.get("exit_code")
        if exit_code is not None and type(exit_code) is not int:
            continue
        return dato
    return None


def _entero_no_negativo(valor, nombre):
    _exigir(type(valor) is int and valor >= 0, f"{nombre} debe ser entero no negativo.")
    return valor


def _validar_load_warehouse(resultado, version, expected_manifest_sha256):
    campos = {
        "schema_version", "operation", "status",
        "version_id", "manifest_sha256", "already_loaded",
        "previous_warehouse_version_id", "publication_base_version_id",
        "filas_insertadas", "filas_actualizadas", "filas_sin_cambio",
        "filas_sbs", "filas_bcrp", "filas_totales", "nulos",
        "anclas_verificadas", "current_version_id", "current_manifest_sha256",
        "claves_extra_warehouse", "claves_faltantes_warehouse",
        "diferencia_simetrica_contenido",
    }
    _exigir(set(resultado) == campos, "Campos de respuesta de load_warehouse fuera del contrato JSON esquema 1.")
    _exigir(type(resultado.get("schema_version")) is int and resultado["schema_version"] == 1,
            "schema_version no admitido.")
    _exigir(resultado.get("operation") == "load", "Operación de respuesta diferente de load.")
    already_loaded = resultado.get("already_loaded")
    _exigir(type(already_loaded) is bool, "already_loaded debe ser booleano.")
    _exigir(resultado.get("status") == ("already-loaded" if already_loaded else "loaded"),
            "Estado de load_warehouse incoherente con already_loaded.")
    _exigir(resultado.get("version_id") == version and resultado.get("current_version_id") == version,
            "load_warehouse respondió por otra versión distinta de la solicitada.")
    _exigir(resultado.get("manifest_sha256") == expected_manifest_sha256
            and resultado.get("current_manifest_sha256") == expected_manifest_sha256,
            "load_warehouse devolvió un manifest_sha256 distinto del esperado.")
    for campo_opcional in ("previous_warehouse_version_id", "publication_base_version_id"):
        val = resultado.get(campo_opcional)
        _exigir(val is None or _coincide(VERSION, val), f"{campo_opcional} inválido.")

    filas_sbs = _entero_no_negativo(resultado.get("filas_sbs"), "filas_sbs")
    filas_bcrp = _entero_no_negativo(resultado.get("filas_bcrp"), "filas_bcrp")
    filas_totales = _entero_no_negativo(resultado.get("filas_totales"), "filas_totales")
    filas_insertadas = _entero_no_negativo(resultado.get("filas_insertadas"), "filas_insertadas")
    filas_actualizadas = _entero_no_negativo(resultado.get("filas_actualizadas"), "filas_actualizadas")
    filas_sin_cambio = _entero_no_negativo(resultado.get("filas_sin_cambio"), "filas_sin_cambio")
    nulos = _entero_no_negativo(resultado.get("nulos"), "nulos")
    extra_wh = _entero_no_negativo(resultado.get("claves_extra_warehouse"), "claves_extra_warehouse")
    faltantes_wh = _entero_no_negativo(resultado.get("claves_faltantes_warehouse"), "claves_faltantes_warehouse")
    diff_contenido = _entero_no_negativo(resultado.get("diferencia_simetrica_contenido"), "diferencia_simetrica_contenido")

    _exigir(filas_sbs > 0 and filas_bcrp > 0 and filas_totales > 0, "Los conteos de hechos deben ser positivos.")
    _exigir(filas_sbs + filas_bcrp == filas_totales, "filas_sbs + filas_bcrp no coincide con filas_totales.")
    _exigir(filas_insertadas + filas_actualizadas + filas_sin_cambio == filas_totales,
            "El desglose de inserciones/actualizaciones/sin cambio no coincide con filas_totales.")
    if already_loaded:
        _exigir(filas_insertadas == 0 and filas_actualizadas == 0 and filas_sin_cambio == filas_totales,
                "already_loaded=True exige cero inserciones y cero actualizaciones.")
    _exigir(nulos == 0 and extra_wh == 0 and faltantes_wh == 0 and diff_contenido == 0,
            "Reconciliación o integridad de load_warehouse no es cero.")

    anclas = resultado.get("anclas_verificadas")
    _exigir(isinstance(anclas, dict) and len(anclas) > 0, "anclas_verificadas debe ser un objeto no vacío.")
    for periodo, valor in anclas.items():
        _exigir(_coincide(PERIODO_ANCLA, periodo) and isinstance(valor, str) and bool(valor.strip()),
                "Entrada inválida en anclas_verificadas.")
    return resultado


def _validar(stdout, operacion, store, candidato, version, mes, expected_manifest_sha256=None):
    def constante_invalida(valor):
        raise ErrorContratoCLI(f"Constante JSON no permitida: {valor}.")

    try:
        resultado = json.loads(stdout, object_pairs_hook=_objeto, parse_constant=constante_invalida)
    except (ValueError, TypeError) as error:
        raise ErrorContratoCLI("stdout debe contener exactamente un documento JSON válido.") from error
    _exigir(isinstance(resultado, dict), "El resultado debe ser un objeto JSON.")
    if operacion == "load_warehouse":
        return _validar_load_warehouse(resultado, version, expected_manifest_sha256)
    _exigir(type(resultado.get("schema_version")) is int and resultado["schema_version"] == 1,
            "schema_version no admitido.")
    _exigir(resultado.get("operation") == operacion, "Operación de respuesta diferente de la solicitada.")
    _exigir(_coincide(HASH, resultado.get("manifest_sha256")), "Hash de manifiesto inválido.")
    campos = {"schema_version", "operation", "status", "path", "manifest_sha256"}
    es_version = version is not None or operacion == "publish"
    identificador = resultado.get("version_id" if es_version else "candidate_id")
    _exigir(_coincide(VERSION if es_version else CANDIDATO, identificador), "Identificador de respuesta inválido.")
    campos.add("version_id" if es_version else "candidate_id")
    esperado = version if es_version else candidato
    if operacion == "verify":
        _exigir(identificador == esperado, "Verify respondió por otro candidato o versión.")
    elif operacion != "publish":
        _exigir(identificador.startswith(operacion + "-"), "Etapa de candidato incorrecta.")
    ruta = Path(store) / ("versions" if es_version else "work") / identificador
    _exigir(resultado.get("path") == str(ruta), "Ruta no correspondiente al identificador y almacén solicitados.")
    if operacion == "publish":
        campos.add("already_current")
        actual = resultado.get("already_current")
        _exigir(type(actual) is bool, "already_current debe ser booleano.")
        _exigir(resultado.get("status") == ("already-current" if actual else "published"), "Estado de publicación incoherente.")
    else:
        campos.add("stage")
        etapa = "version" if es_version else ("init" if identificador == "initial" else identificador.split("-", 1)[0])
        estado = {"version": "complete", "init": "prepared", "ingest": "sources-validated", "rebuild": "prepared"}[etapa]
        _exigir(resultado.get("stage") == "historical-" + etapa and resultado.get("status") == estado,
                "Etapa o estado de respuesta inválidos.")
        if etapa in ("ingest", "rebuild"):
            campos.add("source_candidate")
            origen = resultado.get("source_candidate")
            _exigir(isinstance(origen, dict) and set(origen) == {"id", "manifest_sha256"}, "Origen de candidato inválido.")
            _exigir(_coincide(r"(?:initial|ingest-[0-9a-f]{32})", origen["id"])
                    and _coincide(HASH, origen["manifest_sha256"]), "Identidad de origen inválida.")
            if operacion != "verify":
                _exigir(origen["id"] == candidato, "El resultado procede de otro candidato.")
            if etapa == "ingest":
                campos.add("month")
                _exigir(origen["id"] == "initial", "Origen de ingesta incorrecto.")
                _exigir(_coincide(r"202[3-5]-(?:0[1-9]|1[0-2])", resultado.get("month")), "Mes de respuesta inválido.")
                if operacion == "ingest":
                    _exigir(resultado["month"] == mes, "El resultado corresponde a otro mes.")
    _exigir(set(resultado) == campos, "Campos de respuesta diferentes del contrato JSON esquema 1.")
    return resultado


class AdaptadorCLI:
    """Una instancia por operación. cancelar() será el punto de conexión del futuro on_kill."""

    def __init__(self):
        self._lock = RLock()
        self._proceso = None
        self._iniciado = False
        self._cancelado = False
        self._timer_sigkill = None

    def _enviar_senal_grupo(self, pid, senal):
        try:
            os.killpg(pid, senal)
        except ProcessLookupError:
            pass  # El grupo ya terminó; no es una reparación del almacén.

    def _escalar_sigkill(self, proceso):
        with self._lock:
            if self._proceso is proceso and proceso.poll() is None:
                self._enviar_senal_grupo(proceso.pid, signal.SIGKILL)

    def _cancelar_timer(self):
        timer = self._timer_sigkill
        self._timer_sigkill = None
        if timer is not None:
            timer.cancel()

    def cancelar(self):
        """Envía SIGTERM al grupo propio y programa escalado a SIGKILL tras GRACIA_CANCELACION_S."""
        with self._lock:
            self._cancelado = True
            proceso = self._proceso
            if proceso is not None:
                self._enviar_senal_grupo(proceso.pid, signal.SIGTERM)
                if self._timer_sigkill is None:
                    timer = Timer(GRACIA_CANCELACION_S, self._escalar_sigkill, args=(proceso,))
                    timer.daemon = True
                    timer.start()
                    self._timer_sigkill = timer

    def ejecutar(
        self,
        operacion,
        *,
        store,
        candidato=None,
        version=None,
        mes=None,
        sbs_dir=None,
        expected_manifest_sha256=None,
    ):
        argumentos, candidato = _argumentos(
            operacion, store, candidato, version, mes, sbs_dir, expected_manifest_sha256
        )
        with self._lock:
            if self._cancelado:
                raise CancelacionCLI("Cancelado antes de iniciar la CLI.")
            if self._iniciado:
                raise RuntimeError("Utilice una instancia de AdaptadorCLI por operación.")
            self._iniciado = True
            self._proceso = subprocess.Popen(argumentos, cwd=DIRECTORIO, start_new_session=True,
                                             stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            try:
                with self._lock:
                    # on_kill puede marcar cancelación dentro de Popen, antes de
                    # que su resultado haya quedado asignado a self._proceso.
                    if self._cancelado:
                        self.cancelar()
                stdout, stderr = self._proceso.communicate()
            except BaseException as error:
                try:
                    self.cancelar()
                    try:
                        _, stderr = self._proceso.communicate(timeout=GRACIA_CANCELACION_S)
                    except subprocess.TimeoutExpired:
                        with self._lock:
                            self._enviar_senal_grupo(self._proceso.pid, signal.SIGKILL)
                        _, stderr = self._proceso.communicate()
                    sys.stderr.write(_sanitizar(stderr.decode("utf-8", errors="replace")))
                except Exception as limpieza:
                    error.add_note(f"No se pudo confirmar terminación de la CLI: {limpieza}")
                raise
            stderr = _sanitizar(stderr.decode("utf-8", errors="replace"))
            sys.stderr.write(stderr)
            with self._lock:
                if self._cancelado:
                    raise CancelacionCLI("CLI cancelada. Inspeccione evidencia; LATEST puede haber cambiado.")
                if self._proceso.returncode != 0:
                    stdout_limpio = _sanitizar(stdout.decode("utf-8", errors="replace"))
                    error_json = _parsear_error_json(stderr) if operacion == "load_warehouse" else None
                    raise ErrorCLI(self._proceso.returncode, stdout_limpio, stderr, error_json=error_json)
                try:
                    texto = stdout.decode("utf-8", errors="strict")
                except UnicodeError as error:
                    raise ErrorContratoCLI("stdout debe ser UTF-8 válido.") from error
                resultado = _validar(
                    texto, operacion, _ruta(store), candidato, version, mes, expected_manifest_sha256
                )
                # El mismo hilo puede entrar en cancelar() mientras _validar corre.
                if self._cancelado:
                    raise CancelacionCLI("CLI cancelada durante la validación; no se devuelve éxito.")
                return resultado
        finally:
            with self._lock:
                self._cancelar_timer()
                self._proceso = None
