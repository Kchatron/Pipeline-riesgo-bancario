"""Pruebas con Airflow real y CLI simulada; sin DB, red ni fuentes privadas."""

from copy import deepcopy
from datetime import timedelta
import json
import os
from pathlib import Path
import unittest
from unittest.mock import MagicMock, patch

import airflow
from airflow.dag_processing.dagbag import DagBag
from airflow.exceptions import ParamValidationError
from airflow.sdk.exceptions import AirflowFailException
from airflow.serialization.serialized_objects import DagSerialization

from src.orquestacion import adaptador_cli as a, operador_historico as o


RAIZ = Path(__file__).resolve().parents[1]
DAG_FOLDER = Path(os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", RAIZ / "dags"))
INGEST = "ingest-" + "a" * 32
REBUILD = "rebuild-" + "b" * 32
HASH_INGEST = "1" * 64
HASH_REBUILD = "2" * 64
HASH_VERSION = "3" * 64
VERSION = "v-" + HASH_REBUILD
CADENA = (
    "ingest",
    "verify_ingest",
    "rebuild",
    "verify_rebuild",
    "publish",
    "verify_version",
    "load_warehouse",
)


def respuestas(already_loaded=False):
    ingest = {"schema_version": 1, "operation": "ingest", "candidate_id": INGEST,
              "manifest_sha256": HASH_INGEST, "path": f"/store/historico/work/{INGEST}",
              "stage": "historical-ingest", "status": "sources-validated", "month": "2024-06",
              "source_candidate": {"id": "initial", "manifest_sha256": "0" * 64}}
    rebuild = {"schema_version": 1, "operation": "rebuild", "candidate_id": REBUILD,
               "manifest_sha256": HASH_REBUILD, "path": f"/store/historico/work/{REBUILD}",
               "stage": "historical-rebuild", "status": "prepared",
               "source_candidate": {"id": INGEST, "manifest_sha256": HASH_INGEST}}
    publish = {"schema_version": 1, "operation": "publish", "version_id": VERSION,
               "manifest_sha256": HASH_VERSION, "path": f"/store/historico/versions/{VERSION}",
               "status": "published", "already_current": False}
    load_warehouse = {
        "schema_version": 1,
        "operation": "load",
        "status": "already-loaded" if already_loaded else "loaded",
        "version_id": VERSION,
        "manifest_sha256": HASH_VERSION,
        "already_loaded": already_loaded,
        "previous_warehouse_version_id": None,
        "publication_base_version_id": None,
        "filas_insertadas": 0 if already_loaded else 1404,
        "filas_actualizadas": 0,
        "filas_sin_cambio": 1404 if already_loaded else 0,
        "filas_sbs": 1296,
        "filas_bcrp": 108,
        "filas_totales": 1404,
        "nulos": 0,
        "anclas_verificadas": {"2023-01": "49.820000", "2024-01": "57.450000", "2025-01": "60.430000"},
        "current_version_id": VERSION,
        "current_manifest_sha256": HASH_VERSION,
        "claves_extra_warehouse": 0,
        "claves_faltantes_warehouse": 0,
        "diferencia_simetrica_contenido": 0,
    }
    return {
        "ingest": ingest, "verify_ingest": {**ingest, "operation": "verify"},
        "rebuild": rebuild, "verify_rebuild": {**rebuild, "operation": "verify"}, "publish": publish,
        "verify_version": {"schema_version": 1, "operation": "verify", "version_id": VERSION,
                           "manifest_sha256": HASH_VERSION, "path": publish["path"],
                           "stage": "historical-version", "status": "complete"},
        "load_warehouse": load_warehouse,
    }


class TestHistoricoMensual(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with patch.object(o, "AdaptadorCLI") as crear, patch.object(a.subprocess, "Popen") as iniciar:
            cls.bag = DagBag(dag_folder=DAG_FOLDER, safe_mode=False, known_pools={"default_pool"})
            crear.assert_not_called()
            iniciar.assert_not_called()
        cls.dag = cls.bag.dags["historico_mensual"]

    def setUp(self):
        self.popen = self.enterContext(patch.object(a.subprocess, "Popen"))
        self.enterContext(patch.object(a.os, "killpg", side_effect=AssertionError("No señales reales")))

    def contexto(self, dato=None, periodo="2024-06"):
        ti = MagicMock()
        ti.xcom_pull.return_value = dato
        ti.xcom_push.side_effect = AssertionError("XCom se emite solo mediante return_value")
        return {"params": {"periodo": periodo}, "ti": ti}

    def tarea(self, task_id):
        index = CADENA.index(task_id)
        operaciones = ("ingest", "verify", "rebuild", "verify", "publish", "verify", "load_warehouse")
        extra = (
            {"retries": 2, "retry_delay": timedelta(seconds=30), "execution_timeout": timedelta(seconds=180)}
            if task_id == "load_warehouse"
            else {"retries": 0}
        )
        return o.HistoricoOperator(
            task_id=task_id,
            operacion=operaciones[index],
            origen_task_id=None if index == 0 else CADENA[index - 1],
            **extra,
        )

    def responder(self, dato, codigo=0, stderr=b""):
        hijo = MagicMock(pid=12345, returncode=codigo)
        texto = dato if isinstance(dato, bytes) else json.dumps(dato).encode()
        hijo.communicate.return_value = (texto, stderr)
        self.popen.return_value = hijo

    def test_importacion_en_version_fijada_sin_efectos(self):
        self.assertEqual(airflow.__version__, "3.3.2")
        self.assertEqual(self.bag.import_errors, {})
        self.assertEqual(set(self.bag.dags), {"historico_mensual"})

    def test_dependencias_y_limites(self):
        self.assertIsNone(self.dag.schedule)
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.max_active_runs, 1)
        self.assertEqual(self.dag.max_active_tasks, 1)
        self.assertEqual(set(self.dag.task_dict), set(CADENA))
        for index, task_id in enumerate(CADENA):
            tarea = self.dag.get_task(task_id)
            self.assertEqual(tarea.downstream_task_ids, set(CADENA[index + 1:index + 2]))
            self.assertEqual(tarea.upstream_task_ids, set(CADENA[max(0, index - 1):index]))
            if task_id == "load_warehouse":
                self.assertEqual(tarea.retries, 2)
                self.assertEqual(tarea.retry_delay, timedelta(seconds=30))
                self.assertEqual(tarea.execution_timeout, timedelta(seconds=180))
            else:
                self.assertEqual(tarea.retries, 0)
                self.assertIsNone(tarea.execution_timeout)
            self.assertEqual(tarea.trigger_rule, "all_success")
            self.assertTrue(tarea.do_xcom_push)
            self.assertFalse(tarea.multiple_outputs)
            self.assertEqual(tarea.store, "/store/historico")
            self.assertEqual(tarea.sbs_dir, "/sources/sbs")

    def test_parametro_obligatorio_36_meses_y_limites(self):
        parametro = self.dag.params.get_param("periodo")
        with self.assertRaises(ParamValidationError):
            deepcopy(parametro).resolve()
        for anio in (2023, 2024, 2025):
            for mes in range(1, 13):
                periodo = f"{anio}-{mes:02d}"
                self.assertEqual(deepcopy(parametro).resolve(periodo), periodo)
        for invalido in (None, True, 202406, "", "2022-12", "2026-01", "2024-00", "2024-13", "2024-6", "2024-06\n", "2024-06-01"):
            with self.subTest(periodo=invalido), self.assertRaises(ParamValidationError):
                deepcopy(parametro).resolve(invalido)

    def test_periodo_invalido_se_rechaza_antes_del_adaptador(self):
        for periodo in (None, False, 202401, "2022-12", "2026-01", "2025-13", "2024-6", "2024-06\n"):
            with self.subTest(periodo=periodo), patch.object(o, "AdaptadorCLI") as crear:
                with self.assertRaises(ValueError):
                    self.tarea("ingest").execute(self.contexto(periodo=periodo))
                crear.assert_not_called()
        self.popen.assert_not_called()

    def test_serializacion_sin_estado_de_procesos(self):
        serializado = DagSerialization.to_dict(self.dag)
        texto = json.dumps(serializado)
        self.assertNotIn("_adaptador", texto)
        restaurado = DagSerialization.from_dict(serializado)
        self.assertEqual(set(restaurado.task_dict), set(CADENA))
        self.assertEqual(restaurado.max_active_runs, 1)

    def test_cadena_cli_json_y_xcom_solo_identificadores_y_hashes(self):
        tokens = {}
        datos = respuestas()
        for index, task_id in enumerate(CADENA):
            with self.subTest(task_id=task_id):
                self.responder(datos[task_id])
                contexto = self.contexto()
                contexto["ti"].xcom_pull.side_effect = lambda task_ids, key: tokens[task_ids]
                token = self.dag.get_task(task_id).execute(contexto)
                if task_id == "load_warehouse":
                    self.assertEqual(
                        token,
                        {"version_id": VERSION, "manifest_sha256": HASH_VERSION, "already_loaded": False},
                    )
                else:
                    campo = "version_id" if task_id in ("publish", "verify_version") else "candidate_id"
                    self.assertEqual(token, {campo: datos[task_id][campo], "manifest_sha256": datos[task_id]["manifest_sha256"]})
                tokens[task_id] = token
                if index:
                    contexto["ti"].xcom_pull.assert_called_once_with(task_ids=CADENA[index - 1], key="return_value")
                contexto["ti"].xcom_push.assert_not_called()
        comandos = [llamada.args[0] for llamada in self.popen.call_args_list]
        self.assertEqual(len(comandos), 7)
        self.assertEqual([c[3] for c in comandos], ["ingest", "verify", "rebuild", "verify", "publish", "verify", "load"])
        self.assertEqual(comandos[0][-6:], ["--candidate", "initial", "--month", "2024-06", "--sbs-dir", "/sources/sbs"])
        self.assertEqual(comandos[2][-2:], ["--candidate", INGEST])
        self.assertEqual(comandos[4][-2:], ["--candidate", REBUILD])
        self.assertEqual(comandos[5][-2:], ["--version", tokens["publish"]["version_id"]])
        self.assertEqual(
            comandos[6],
            [
                "/opt/pipeline-python",
                "-m",
                "src.warehouse.loader",
                "load",
                "--store",
                "/store/historico",
                "--version",
                tokens["verify_version"]["version_id"],
                "--expected-manifest-sha256",
                tokens["verify_version"]["manifest_sha256"],
                "--json",
            ],
        )
        self.assertNotIn("--dsn", comandos[6])
        self.assertNotIn("LATEST", comandos[6])
        self.assertNotEqual(VERSION, "v-" + HASH_VERSION)  # Hash de paquete != hash de rebuild.
        self.assertFalse(any("resolve" in c for c in comandos))

    def test_xcom_ausente_alterado_o_con_datos_extra(self):
        for dato in (None, {}, {"candidate_id": "../otro", "manifest_sha256": HASH_INGEST},
                     {"candidate_id": INGEST, "manifest_sha256": "abc"},
                     {"candidate_id": INGEST, "manifest_sha256": HASH_INGEST, "path": "/no/transferir"}):
            with self.subTest(dato=dato), patch.object(o, "AdaptadorCLI") as crear:
                with self.assertRaises(a.ErrorContratoCLI):
                    self.tarea("verify_ingest").execute(self.contexto(dato))
                crear.assert_not_called()

    def test_verify_compara_identificador_y_hash(self):
        for campo, valor in (("candidate_id", "ingest-" + "f" * 32), ("manifest_sha256", "f" * 64)):
            dato = respuestas()["verify_ingest"]
            dato[campo] = valor
            dato["path"] = f"/store/historico/work/{dato['candidate_id']}"
            self.responder(dato)
            with self.subTest(campo=campo), self.assertRaises(a.ErrorContratoCLI):
                self.tarea("verify_ingest").execute(self.contexto({"candidate_id": INGEST, "manifest_sha256": HASH_INGEST}))

    def test_rebuild_compara_hash_del_origen(self):
        dato = respuestas()["rebuild"]
        dato["source_candidate"]["manifest_sha256"] = "f" * 64
        self.responder(dato)
        with self.assertRaisesRegex(a.ErrorContratoCLI, "manifiesto ingerido"):
            self.tarea("rebuild").execute(self.contexto({"candidate_id": INGEST, "manifest_sha256": HASH_INGEST}))

    def test_publish_compara_version_con_rebuild_verificado(self):
        dato = respuestas()["publish"]
        dato["version_id"] = "v-" + "f" * 64
        dato["path"] = f"/store/historico/versions/{dato['version_id']}"
        self.responder(dato)
        with self.assertRaisesRegex(a.ErrorContratoCLI, "manifiesto reconstruido"):
            self.tarea("publish").execute(self.contexto({"candidate_id": REBUILD, "manifest_sha256": HASH_REBUILD}))

    def test_verify_final_no_acepta_otra_version_ni_hash(self):
        for campo, valor in (("version_id", "v-" + "f" * 64), ("manifest_sha256", "f" * 64)):
            dato = respuestas()["verify_version"]
            dato[campo] = valor
            dato["path"] = f"/store/historico/versions/{dato['version_id']}"
            self.responder(dato)
            with self.subTest(campo=campo), self.assertRaises(a.ErrorContratoCLI):
                self.tarea("verify_version").execute(self.contexto({"version_id": VERSION, "manifest_sha256": HASH_VERSION}))

    def test_errores_cli_conservan_codigo_incierto_y_evidencia_sin_reintento(self):
        for codigo in (1, 2, 3, 4):
            with self.subTest(codigo=codigo):
                self.popen.reset_mock()
                self.responder(b"", codigo=codigo, stderr=b"evidencia=/store/diagnostico.json\n")
                with self.assertRaises(a.ErrorCLI) as error:
                    self.tarea("publish").execute(self.contexto({"candidate_id": REBUILD, "manifest_sha256": HASH_REBUILD}))
                self.assertEqual(error.exception.returncode, codigo)
                self.assertIn("/store/diagnostico.json", error.exception.stderr)
                self.assertEqual(self.popen.call_count, 1)

    def test_error_json_no_devuelve_identidad(self):
        for texto in (b"", b"{}\n{}", b"progreso\n{}", b'{"schema_version": 999}'):
            with self.subTest(texto=texto):
                self.responder(texto)
                with self.assertRaises(a.ErrorContratoCLI):
                    self.tarea("ingest").execute(self.contexto())

    def test_on_kill_conecta_cancelar_y_no_devuelve_exito(self):
        tarea = self.tarea("ingest")
        with patch.object(o, "AdaptadorCLI") as crear:
            adaptador = crear.return_value

            def cancelar_y_responder(*args, **kwargs):
                tarea.on_kill()
                return respuestas()["ingest"]

            adaptador.ejecutar.side_effect = cancelar_y_responder
            with self.assertRaises(a.CancelacionCLI):
                tarea.execute(self.contexto())
            adaptador.cancelar.assert_called_once_with()
            self.assertIsNone(tarea._adaptador)

    def test_on_kill_antes_del_arranque(self):
        tarea = self.tarea("ingest")
        tarea.on_kill()
        with patch.object(o, "AdaptadorCLI") as crear:
            with self.assertRaises(a.CancelacionCLI):
                tarea.execute(self.contexto())
            crear.assert_not_called()

    def test_on_kill_durante_constructor_del_adaptador(self):
        tarea = self.tarea("ingest")
        adaptador = MagicMock()
        adaptador.ejecutar.side_effect = a.CancelacionCLI("cancelado antes del subproceso")

        def crear():
            tarea.on_kill()
            return adaptador

        with patch.object(o, "AdaptadorCLI", side_effect=crear):
            with self.assertRaises(a.CancelacionCLI):
                tarea.execute(self.contexto())
            adaptador.cancelar.assert_called_once_with()
            self.assertIsNone(tarea._adaptador)

    def test_load_warehouse_repeticion_mismo_mes_already_loaded(self):
        dato = respuestas(already_loaded=True)["load_warehouse"]
        self.responder(dato)
        token = self.dag.get_task("load_warehouse").execute(
            self.contexto({"version_id": VERSION, "manifest_sha256": HASH_VERSION})
        )
        self.assertEqual(
            token,
            {"version_id": VERSION, "manifest_sha256": HASH_VERSION, "already_loaded": True},
        )
        self.assertEqual(set(token), {"version_id", "manifest_sha256", "already_loaded"})

    def test_load_warehouse_codigo_5_es_reintentable_incluyendo_libpq_sin_sqlstate(self):
        casos_transitorios = (
            json.dumps({
                "schema_version": 1, "operation": "load", "status": "error",
                "exit_code": 5, "transient": True, "sqlstate": "55P03", "error": "lock timeout",
            }).encode(),
            json.dumps({
                "schema_version": 1, "operation": "load", "status": "error",
                "exit_code": 5, "transient": True, "sqlstate": "57014", "error": "statement timeout",
            }).encode(),
            b'could not translate host name "postgres-warehouse": Temporary failure in name resolution\n',
            b'connection to server at "127.0.0.1", port 5432 failed: Connection refused\n',
        )
        for stderr_bytes in casos_transitorios:
            with self.subTest(stderr=stderr_bytes):
                self.responder(b"", codigo=5, stderr=stderr_bytes)
                with self.assertRaises(a.ErrorCLI) as exc_info:
                    self.dag.get_task("load_warehouse").execute(
                        self.contexto({"version_id": VERSION, "manifest_sha256": HASH_VERSION})
                    )
                self.assertNotIsInstance(exc_info.exception, AirflowFailException)
                self.assertEqual(exc_info.exception.returncode, 5)

    def test_load_warehouse_permanentes_y_contrato_lanzan_airflow_fail_exception(self):
        origen = {"version_id": VERSION, "manifest_sha256": HASH_VERSION}
        # Códigos 1, 2, 3, 4 y código 5 con transient=False -> fallo inmediato sin reintentos.
        for codigo, transient in ((1, False), (2, False), (3, False), (4, False), (5, False)):
            with self.subTest(codigo=codigo, transient=transient):
                err_json = json.dumps({
                    "schema_version": 1, "operation": "load", "status": "error",
                    "exit_code": codigo, "transient": transient, "sqlstate": "28P01" if codigo == 1 else None,
                    "error": "fallo permanente",
                }).encode()
                self.responder(b"", codigo=codigo, stderr=err_json)
                with self.assertRaises(AirflowFailException):
                    self.dag.get_task("load_warehouse").execute(self.contexto(origen))

        # XCom ausente, con candidate_id o campos extra -> AirflowFailException antes del adaptador.
        for xcom_malo in (
            None,
            {},
            {"candidate_id": REBUILD, "manifest_sha256": HASH_REBUILD},
            {"version_id": VERSION, "manifest_sha256": HASH_VERSION, "extra": 1},
        ):
            with self.subTest(xcom=xcom_malo), patch.object(o, "AdaptadorCLI") as crear:
                with self.assertRaises(AirflowFailException):
                    self.dag.get_task("load_warehouse").execute(self.contexto(xcom_malo))
                crear.assert_not_called()

        # Respuesta JSON con versión/hash alterado o JSON roto -> AirflowFailException.
        for payload in (b"", b"{}\n{}", {**respuestas()["load_warehouse"], "manifest_sha256": "f" * 64}):
            with self.subTest(payload=type(payload).__name__):
                self.responder(payload)
                with self.assertRaises(AirflowFailException):
                    self.dag.get_task("load_warehouse").execute(self.contexto(origen))

    def test_load_warehouse_no_filtra_secretos_en_logs_excepciones_ni_xcom(self):
        secreto = "CLAVE_AIRFLOW_4D_SECRETA_2026!"
        dsn = f"postgresql://warehouse:{secreto}@postgres-warehouse:5432/riesgo_bancario"
        origen = {"version_id": VERSION, "manifest_sha256": HASH_VERSION}
        with patch.dict(os.environ, {"WAREHOUSE_DSN": dsn, "PGPASSWORD": secreto}):
            self.responder(b"", codigo=1, stderr=f"auth error {dsn} PGPASSWORD={secreto}\n".encode())
            with self.assertRaises(AirflowFailException) as exc_info:
                self.dag.get_task("load_warehouse").execute(self.contexto(origen))
            self.assertNotIn(secreto, str(exc_info.exception))

            self.responder(respuestas()["load_warehouse"])
            xcom = self.dag.get_task("load_warehouse").execute(self.contexto(origen))
            self.assertNotIn(secreto, json.dumps(xcom))

    def test_load_warehouse_on_kill_conecta_cancelar(self):
        tarea = self.tarea("load_warehouse")
        origen = {"version_id": VERSION, "manifest_sha256": HASH_VERSION}
        with patch.object(o, "AdaptadorCLI") as crear:
            adaptador = crear.return_value

            def cancelar_y_responder(*args, **kwargs):
                tarea.on_kill()
                return respuestas()["load_warehouse"]

            adaptador.ejecutar.side_effect = cancelar_y_responder
            with self.assertRaises(a.CancelacionCLI):
                tarea.execute(self.contexto(origen))
            adaptador.cancelar.assert_called_once_with()
            self.assertIsNone(tarea._adaptador)


if __name__ == "__main__":
    unittest.main()
