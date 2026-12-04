# Validación de Airflow: CI y evidencia operativa

## Cobertura del workflow

`.github/workflows/ci.yml` define dos jobs independientes, sin `needs`, en
`push` y `pull_request`:

| Job | Comprobaciones |
|---|---|
| `lint-and-test` | Python 3.14, `docker/airflow/pipeline.lock` (`--require-hashes --only-binary=:all:`), Ruff 0.17.1 sobre `src/`, `tests/`, `dags/`, `tests_airflow/` y `docker/airflow/`; `pytest tests/` del pipeline. |
| `airflow-image-and-tests` | Build Linux amd64 sin caché de instrucciones y ejecución de las 16 pruebas `tests_airflow` dentro de la imagen obtenida. |

GitHub proporciona una [VM nueva por job](https://docs.github.com/en/actions/reference/runners/github-hosted-runners).
El segundo job no depende del venv ni de las instalaciones Docker del operador.
Construye el [Dockerfile](../docker/airflow/Dockerfile) existente: base Airflow
3.3.2 / CPython 3.14 fijada por digest y pipeline en `/opt/pipeline-venv`, con
`pipeline.lock` y hashes. No añade Airflow a `requirements.txt`.

El Dockerfile ejecuta `pip check` en ambos entornos, el golden master exacto
(340 × 23, diez P75 de 24 observaciones por panel) y las 16 pruebas SDK. El job
repite esas mismas 16 pruebas en un contenedor nuevo con el Python de Airflow;
no son 32 casos distintos. Usa el ID registrado mediante `--iidfile`, UID del
runner/GID 0, raíz de solo lectura, sin red ni montajes del host y `/tmp` en
tmpfs de hasta 512 MiB. Ese contenedor tiene límites de 1 GiB de RAM y 2 CPU.

Las pruebas SDK comprueban importación/serialización del DAG, dependencias,
parámetros, identidades XCom, errores y conexión `on_kill`, con CLI y contexto
simulados. **CI no levanta Compose/PostgreSQL, no crea DagRuns reales, no usa
Excel privados ni consulta BCRP.** El build solo usa los cinco CSV aprobados;
`.dockerignore` excluye secretos, documentos personales y almacenes externos.

## Tiempo, recursos y límites

El job tiene un límite de 30 minutos. Registra tiempo de build, tamaño lógico
de la imagen y RAM/disco antes y después, incluso si falla. Esas instantáneas
no miden el pico de RAM del builder. Los límites de 1 GiB/2 CPU corresponden
al contenedor SDK, no al build.

Un runner limpio necesita red para descargar la base por digest y los wheels
fijados. `--no-cache` obliga a repetir instalaciones y validaciones; no descarga
de nuevo una base ya presente. La imagen operativa validada ocupa unos 3,9 GB
lógicos; capas compartidas, temporales de pip y caché de construcción requieren
espacio adicional. No se suman tamaños lógicos como si fueran uso físico.
Los recursos de los runners dependen del tipo de repositorio; las mediciones
del host no garantizan tiempos ni disponibilidad idénticos en GitHub.

### Comprobación local de este cambio

Build `--no-cache --platform linux/amd64` sobre ext4, con la base ya disponible
y el builder clásico de Docker 29.9.1. Se descargaron de nuevo los wheels; no
se instaló Buildx ni se reiniciaron servicios. Resultado:

| Medida | Resultado |
|---|---|
| Build completo | 180,4 s; ambos `pip check`, golden master y 16 pruebas SDK correctos. |
| Imagen nueva | `sha256:0beacbcc1316bb7f356cb52562559e917f2d514440ffa8ec1a8b0d131c2a8108`; 3.894.822.902 bytes lógicos. |
| Contenedor SDK separado | 16/16; 8,0 s con arranque incluido, código 0 y sin OOM, bajo los límites del job. |
| Disco libre del filesystem | 36,67 → 36,03 GiB; variación neta aproximada de 664 MiB, con capas compartidas. |
| RAM disponible del host | 4,4 → 5,2 GiB sobre 15 GiB; swap usada 2,5 → 3,4 GiB. Son instantáneas, con otros servicios activos. |
| Pipeline en el host | `pytest tests/`: 369/369 en 187,12 s. |

Las mediciones y logs quedan fuera del repositorio, en el directorio nuevo
`airflow-ci-validation-opsjqfvu/`. Se conservaron los 23 contenedores operativos
(identidad, imagen, inicio y reinicios) y los hashes/permisos de los 2.399
artefactos del snapshot de almacenes. La imagen y el contenedor de prueba
terminado se conservan; no se ejecutó limpieza.

Los 30 minutos son un presupuesto inicial para CI, no una garantía derivada de
este build local. Falta medir un runner remoto sin la base disponible, su pico
de RAM y su consumo máximo de disco durante la construcción.

La indicación de verificación remota pendiente corresponde a aquella revisión local. El estado actual de Actions debe comprobarse directamente en GitHub Actions.
Se conserva la [limitación histórica de inspección remota del digest](../docker/airflow/README.md#resultado-de-los-ajustes-de-revisión);
no se cambia `FROM` ni se presenta una inspección local como nueva verificación
criptográfica del registro.

## Evidencias manuales locales

Pruebas del 21 de octubre de 2026, con Airflow 3.3.2, Linux/ext4 y la imagen
`sha256:7f1d4f03341eaa3f5cf5ecb96e1ec326870380cdd2811bdb934aaebc78d9aa8f`.
Los identificadores permiten localizar la evidencia externa; no se incorporan
contraseñas, almacenes, fixtures operativos ni logs completos al repositorio.

| Prueba | Resultado observado |
|---|---|
| Real `2024-06`, `manual__real_2024-06_20261021T184830Z_fbde38ab` | Excel SBS y API BCRP reales; seis tareas exitosas, un intento por tarea; 81 comparaciones sin diferencias; versión verificada, 340 × 23 y diez P75 exactos. |
| Repetición, `manual__repeat_2024-06_20261021T185720Z_058d3024` | Nuevos candidatos y versión, datos equivalentes; los 174 archivos de la versión anterior, sus permisos y la evidencia previa quedaron intactos. |
| Excel ausente, `manual__missing_sbs_2024-06_20261021T190818Z_e68d8461` | Copia SBS sin `B-2362-2024-06.xls`; `ingest` falló con código CLI 1, cinco tareas `upstream_failed` con cero intentos; `LATEST` idéntico en bytes/hash. Sin consulta BCRP. |
| Cancelación IPC, `manual__cancel_ipc_20261021T195120Z_958e2df1` | Tarea real y subproceso/descendiente de prueba; API Airflow → `on_kill` → `cancelar`; grupo terminado, hijo esperado, PIDs desaparecidos y sin escrituras posteriores ni XCom de éxito. |
| Antes de `LATEST`, `manual__publish_cancel_before_20261021T201025Z_c89e3e7a` | Publicador real desde referencias; `LATEST` conservó bytes/hash y resolvió la base. Nueva versión completa huérfana verificada; recuperación CLI explícita publicó esa versión sin duplicarla. |
| Después de `LATEST`, `manual__publish_cancel_after_20261021T201107Z_a9674cd8` | El reemplazo nativo ya había ocurrido: Airflow terminó `failed`, pero `resolve` devolvió la versión nueva. Ambas versiones verificaron; recuperación explícita devolvió `already_current=true`, sin duplicados. |

Los casos IPC emplearon montajes y almacenes exclusivos de prueba, conservando
los archivos de la imagen. Cada cancelación tuvo un intento, sin XCom de éxito
ni retry. La preparación de los dos casos de publicación tuvo un DagRun fallido
por permisos del launcher y una colisión de socket del controlador sin nuevo
trigger; se conservaron y corrigieron solo los fixtures externos. Esos fallos
de preparación no se cuentan como cancelaciones validadas.

Las dos ingestas reales partieron de `initial`: repetir el DAG no demuestra un
replay acumulativo de 36 meses ni equivale a repetir `publish` del mismo candidato.
Las versiones nuevas pueden tener identificadores distintos con datos iguales.

### Concurrencia operativa observada

Prueba local aislada del 21 de octubre de 2026, proyecto
`historico-airflow-5bb0f8e705`, con almacenes nuevos en ext4 y la misma imagen
operativa indicada arriba. Usó referencias CSV, sin consultas BCRP ni ingesta.
Las barreras IPC coordinaron el avance; no se usaron pausas temporizadas para
decidir el orden de la carrera.

| Comprobación | Evidencia y resultado |
|---|---|
| Dos DagRuns manuales | `manual__serial_first_20261021T210345Z_3030bef6` y `manual__serial_second_20261021T210354Z_bba8eb44`: con `max_active_runs=1`, el segundo permaneció `queued`, sin intentos de tareas, mientras el primero estaba retenido. Ambos terminaron correctamente y sus tareas no se solaparon. Solo en esta instalación, `parallelism=2` y `max_active_tasks=2` evitaron que esos otros límites ocultaran el efecto. |
| Airflow frente a CLI | `manual__publication_race_20261021T210409Z_4425daa4`: candidatos distintos con la misma base capturada. El kernel mostró la CLI independiente esperando en `locks_lock_inode_wait` sobre el mismo inode de `.publish.lock`. Airflow publicó; la CLI recibió código 3, `BaseObsoleta`, sin cambiar `LATEST` ni crear otra versión. Quedaron base y ganadora, ambas verificadas. |
| Lector consistente | El objeto previamente resuelto conservó rutas, hashes y permisos de sus 167 archivos y un descriptor abierto de features durante la publicación. Una operación posterior resolvió la versión nueva; la operación anterior siguió usando la base. |

Se utilizaron **DAGs auxiliares reales** con `HistoricoOperator`, `AdaptadorCLI`
y publicador aprobados; no fueron dos recorridos completos de `historico_mensual`.
La CLI externa al DagRun se lanzó mediante `docker compose exec` en el mismo
contenedor scheduler. IPC dejó ganar a Airflow: **solo se probó ese orden de
victoria, sin estrés aleatorio**. No se modificó código de producción.

Logs, estados, XCom, identidades, bytes de `LATEST`, hashes y fixtures permanecen
fuera del repositorio, en `airflow-concurrency-097fc8t8/evidence/`; el resumen es
`summary.json`. También se conservó un fallo de preflight por avisos en stdout,
anterior a cualquier DagRun. Los tres DagRuns tuvieron un intento por tarea,
sin reintentos; ambos DAGs quedaron pausados. Referencias e instalaciones
anteriores permanecieron intactas.

## Visibilidad, durabilidad y pendientes

`os.replace` cambia atómicamente la identidad visible de `LATEST`. Cancelar
después de ese syscall puede dejar visible la versión nueva antes del `fsync`
del directorio. **Visibilidad no equivale a durabilidad confirmada.** En las
pruebas el publicador terminó por SIGKILL (`-9`), sin respuesta CLI de éxito;
no se dedujo un código 4 que el proceso no alcanzó a devolver. No fueron
experimentos de pérdida eléctrica.

Se preservaron primero bytes, hashes, inventarios, constancias y logs; después
se ejecutaron `resolve`, `verify --version` y, por separado, la recuperación
manual `publish --resume-version`. No se usó un retry del DAG para recuperarse
ni se borraron versiones o temporales.

La prueba de concurrencia anterior cubre serialización de DagRuns, exclusión
mutua, rechazo de base obsoleta y lectura consistente en el orden observado.
Quedan pendientes el orden inverso de victoria y el estrés aleatorio.
`max_active_runs=1` solo serializa DagRuns del mismo DAG; no sustituye `flock`
ni la comprobación de base frente a otros escritores. La prueba local no añade
DagRuns reales al CI, cuya cobertura sigue siendo build, golden master y SDK.
También quedan fuera de estas pruebas SIGKILL del propio TaskRunner, procesos
que abandonen su grupo y un replay acumulativo completo de los 36 meses.

## Validación de la Tarea 4D (`load_warehouse` como 7.ª tarea) — 04/12/2026

Validación real en Docker Compose con proyectos efímeros aislados (`-p` único),
fuentes SBS y API BCRP reales (`periodo="2024-06"`), `postgres-warehouse` sin
puertos expuestos (`{"5432/tcp":null}`) y evidencia guardada fuera del repositorio:

- **Corrida base (`-p historico-airflow-fe6a676c5f`, imagen `sha256:71a9c447...`, evidencia `../airflow-dag-4d-e2e-Cl49Sw/`):**
  - **Escenario 1 (éxito E2E, `manual__4d_s1_ok_2024-06`):** 7/7 tareas en `success`; `load_warehouse` en `1,244 s`, XCom de 3 claves (`already_loaded: false`), `1,404` hechos en PostgreSQL (`v-031b58...`).
  - **Escenario 2a (Clear solo de `load_warehouse`):** `success` en `1,662 s`, `already_loaded: true`, `1` sola fila en `etl_carga_version` para `v-031b58...`.
  - **Escenario 2b (segundo DagRun mismo mes, `manual__4d_s2b_repeat_2024-06`):** 7/7 tareas en `success`, avance a `v-44c243...` (`previous_warehouse_version_id = v-031b58...`, `filas_actualizadas: 0`, `filas_sin_cambio: 1,404`).
  - **Escenario 4 (hash erróneo `"0"*64` solo en XCom efímero, sin tocar almacén):** fallo inmediato en `1,288 s`, código CLI `1` antes de conectar a PostgreSQL → `AirflowFailException`, `0` reintentos, warehouse intacto.
  - **Hallazgos detectados en la primera corrida:** (1) `docker compose stop postgres-warehouse` produjo `failed to resolve host` en `psycopg` v3 (clasificado inicialmente como código `1`), y (2) ante `execution_timeout=5s` con `SIGKILL` directo, el backend PostgreSQL huérfano vivió `58,40 s` esperando `lock_timeout=60000ms` (aunque `LOADER_PROCS_COUNT=0` en `scheduler`).
- **Corrida tras corrección de ambos hallazgos (`-p historico-airflow-57b93950ac`, imagen `sha256:99db0d94...`, evidencia `../airflow-dag-4d-fix-e2e-pMxOFD/`):**
  - **Escenario 3 repetido (`manual__4d_fix_s3_wh_down_2024-06`, `docker compose stop postgres-warehouse`):** tareas 1–6 en `success`; `load_warehouse` recibió código `5` (`SQLSTATE 08001`, `transient: true`) y Airflow ejecutó `attempt=1.log` (`15:16:26Z`), `attempt=2.log` (`15:16:59Z`) y `attempt=3.log` (`15:17:31Z`) antes de terminar en `failed` (estado «publicado pero no cargado»). Al levantar `postgres-warehouse` y hacer Clear solo de `load_warehouse`, el intento posterior (`try_number` observado `4`) recuperó en `success` (`1,978 s`) cargando exactamente `v-ca3d6d6d...`.
  - **Escenario 5 repetido (`historico_mensual_timeout5s` en DAG temporal fuera del repo, `execution_timeout=5s`, `WAREHOUSE_LOCK_TIMEOUT_MS=60000` y advisory lock retenido):** Airflow disparó `AirflowTaskTimeout` a `15:20:53.648Z`; `AdaptadorCLI` envió `SIGTERM` y el handler del cargador invocó `conn.cancel()` saliendo con código `143` a `15:20:53.904Z` (`0,257 s`); el backend PostgreSQL **PID `442`** desapareció de `pg_stat_activity` en **`≤ 0,51 s`** (frente a `58,40 s` sin corrección), con `LOADER_PROCS_COUNT=0` en `scheduler` y carga normal posterior (`v-50058687...`) en `status: "loaded"`.
- **Seguridad y limpieza:** `grep` de contraseñas sobre los `34` + `19` archivos de logs de tareas y toda la evidencia externa devolvió `0` coincidencias; `diff -u` tras `down -v` confirmó contenedores y volúmenes preexistentes intactos.
- **Tiempos reales medidos en los 4 DagRuns completos (`2024-06`, SBS + BCRP reales):**
  `ingest` `1,401–5,673 s`, `verify_ingest` `0,697–0,971 s`, `rebuild` `1,073–1,416 s`, `verify_rebuild` `0,737–1,247 s`, `publish` `2,030–2,289 s`, `verify_version` `0,849–1,112 s`, `load_warehouse` `1,244–1,662 s`. La incorporación de `execution_timeout` en las 6 tareas previas queda como propuesta para un PR separado.
