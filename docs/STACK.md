# Stack Tecnológico y Arquitectura por Capas

Documento de referencia técnica del repositorio **Pipeline de Riesgo de Morosidad Bancaria en el Perú (2023–2025)**. Aquí se detalla cada tecnología, versión fijada, responsabilidad arquitectónica y justificación de ingeniería que sustenta el sistema descrito en el [README principal](../README.md).

---

## 1. Principios Rectores del Stack

1. **Reproducibilidad determinista bit a bit:** Separación explícita entre metadatos flexibles de paquete (`pyproject.toml` / `requirements.txt`) y un archivo de bloqueo estricto con hashes SHA-256 de ruedas binarias (`docker/airflow/pipeline.lock`) ejecutado sobre **CPython 3.14**.
2. **Separación Control Plane vs. Data Plane:** **Apache Airflow 3.3.2** orquesta el flujo desde su propio intérprete y su propia base de metadatos, mientras que el procesamiento ETL, la carga al Data Warehouse y los paquetes científicos viven aislados en `/opt/pipeline-venv` y persisten en una instancia dedicada de **PostgreSQL 16.15** (`postgres-warehouse`).
3. **Inmutabilidad y atomicidad antes de exponer datos:** Ningún consumidor analítico ni el Data Warehouse leen archivos en construcción; solo consumen versiones inmutables `v-<sha256>` verificadas criptográficamente y publicadas mediante reemplazo atómico (`os.replace` + `fsync`).
4. **Cero fuga temporal (*Anti-Leakage*) verificada por pruebas:** Tanto los rezagos de panel (`t-1`, `t-2`) como el umbral crítico de morosidad (percentil 75 por banco y cartera) se calculan exclusivamente dentro de la ventana de entrenamiento (`<= 2024-12`).

---

## 2. Matriz Ejecutiva del Stack

| Capa | Tecnología | Versión en Lock / Imagen | Módulos Clave | Rol en la Plataforma |
| :--- | :--- | :--- | :--- | :--- |
| **Lenguaje y Empaquetado** | CPython + `setuptools` | `3.14` / `>=69.0` | `pyproject.toml`, `requirements.txt` | Ejecución tipada moderna, instalación editable (`pip install -e .`) y *entry points* CLI (`historico-cli`, `warehouse-loader`, `warehouse-queries`). |
| **Bloqueo Reproducible** | `pip --require-hashes` | 33 wheels SHA-256 | `docker/airflow/pipeline.lock` | Elimina *dependency drift* entre desarrollo local, contenedores Docker y runners de GitHub Actions. |
| **Extracción y Armonización** | `pandas`, `openpyxl`, `xlrd`, `requests` | `3.0.5`, `3.1.5`, `2.0.2`, `2.34.2` | `src/data/sbs_extractor.py`, `src/data/bcrp_extractor.py` | Parsing dinámico por encabezados sobre 108 boletines Excel SBS y consumo de series macroeconómicas JSON de la API BCRP. |
| **Almacén Inmutable** | Python stdlib (`hashlib`, `fcntl`, `os`) | CPython `3.14` | `src/pipeline/` | Versionado inmutable `v-HASH`, manifiestos SHA-256, bloqueo `flock`, publicación atómica `LATEST` y recuperación explícita. |
| **Data Warehouse** | PostgreSQL + `psycopg` v3 | `16.15-bookworm` / `3.3.9` | `src/warehouse/` | Esquema estrella financiero aislado (`NUMERIC(18,6)`), `UPSERT` idempotente, reconciliación en SQL, vistas analíticas y consultas `READ ONLY`. |
| **Orquestación** | Apache Airflow | `3.3.2-python3.14` | `dags/historico_mensual.py`, `src/orquestacion/` | DAG manual de 7 tareas (`LocalExecutor`), invocación IPC por subproceso, reintentos selectivos y cancelación limpia de procesos/sesiones SQL. |
| **Infraestructura Local** | Docker Engine + Compose | Multi-contenedor `linux/amd64` | `docker/airflow/Dockerfile`, `compose.yml` | Red privada sin exposición del puerto financiero al host, sistema de archivos inmutable (`0444`/`0555`) y secretos fuera del repositorio. |
| **Machine Learning** | `scikit-learn`, `numpy`, `scipy`, `matplotlib` | `1.9.1`, `2.5.3`, `1.18.1`, `3.11.2` | `src/features/`, `src/models/` | Ingeniería de variables con rezagos, validación *out-of-time* (2023–2024 vs. 2025), clasificación, regresión lineal y triaje operativo. |
| **Calidad y CI/CD** | GitHub Actions, `pytest`, `Ruff` | `v7` / `9.1.1` / `0.17.1` | `.github/workflows/ci.yml`, `tests/`, `tests_airflow/` | 3 jobs paralelos en la nube verificando estilo, invariantes numéricos, PostgreSQL 16 real e imagen Docker de Airflow aislada de red. |

---

## 3. Desglose Técnico y Justificación por Capa

### 3.1 Lenguaje, Empaquetado y Bloqueo Criptográfico (`Python 3.14`)

- **Doble nivel de gestión de dependencias:**
  - `pyproject.toml` y `requirements.txt` declaran las dependencias directas de ejecución (`pandas`, `numpy`, `requests`, `openpyxl`, `xlrd`, `scikit-learn`, `matplotlib`, `psycopg`, `psycopg-binary`) separando las herramientas de desarrollo en el extra opcional `[dev]` (`pytest`, `ruff`).
  - `docker/airflow/pipeline.lock` fija las **33 dependencias exactas** (directas y transitivas) con hashes `sha256` verificados para `manylinux` x86_64 (`--require-hashes --only-binary=:all:`).
- **Incidente real que motivó este diseño:** Una actualización menor automática en CI (`pandas 3.1.x` frente a `3.0.5`) alteró en 1 ULP el redondeo en lectura de flotantes respecto al artefacto de referencia. Fijar `pipeline.lock` tanto en la imagen Docker como en los jobs de GitHub Actions garantizó reproducibilidad exacta en toda la cadena.
- **Comandos instalables (`[project.scripts]`):**
  - `historico-cli` → `src.pipeline.historico:main`
  - `warehouse-loader` → `src.warehouse.loader:main`
  - `warehouse-queries` → `src.warehouse.queries:main`

---

### 3.2 Extracción Resiliente y Compuertas de Calidad en Origen (`src/data/`)

- **Boletines financieros SBS (`openpyxl 3.1.5` / `xlrd 2.0.2`):**
  - Procesa **108 archivos Excel oficiales** (`36` meses continuos `2023-01..2025-12` × `3` reportes: **B-2334** Créditos Directos y Cartera Atrasada, **B-2362** Morosidad por Tipo de Crédito y **Tasas Activas MN**).
  - **Búsqueda dinámica por texto:** Los formatos regulatorios de la SBS desplazan filas, columnas y notas al pie entre meses. El extractor localiza entidades y carteras exclusivamente mediante coincidencia textual normalizada de encabezados, nunca por coordenadas fijas.
  - **Compuertas obligatorias:** `validar_integridad_temporal()` exige la presencia completa de los 36 meses sin huecos; cualquier estructura inesperada lanza `ValueError` inmediato (*fail-fast*, cero *fallbacks* silenciosos).
- **Series macroeconómicas BCRP (`requests 2.34.2`):**
  - Consume la API estadística oficial del Banco Central de Reserva del Perú para `PN01207PM` (tipo de cambio interbancario PEN/USD), `PD04722MM` (tasa de interés de referencia) y `PN01273PM` (inflación IPC 12 meses), estandarizando formatos ancho y largo (`108` registros mensuales).
- **Anclas históricas invariables:**
  - En cada reconstrucción y carga se verifica contra datos publicados por la SBS que la `Tasa Activa MN` de `Total Banca Múltiple` en `Consumo` sea exactamente **`49.82%` (`2023-01`)**, **`57.45%` (`2024-01`)** y **`60.43%` (`2025-01`)**, con **`0` valores nulos** en los `1,296` registros bancarios.

---

### 3.3 Almacén Histórico Inmutable y Publicación Atómica (`src/pipeline/`)

- **Estructura de almacenamiento:** Separa estrictamente candidatos en preparación (`candidates/<id>/`) de versiones inmutables publicadas (`versions/v-<sha256_16>/`).
- **Manifiesto y linaje:** Cada versión publicada sella los hashes SHA-256 de sus CSV (`sbs_consolidado_2023_2025.csv`, series BCRP y `dataset_ml_features.csv`), metadatos de filas/columnas, auditoría de umbrales P75 y referencia criptográfica a la versión base (`parent_version_id`).
- **Concurrencia y conmutación atómica:**
  - Serializa escritores mediante `fcntl.flock` (`publish.lock`).
  - Sincroniza archivos y directorios a disco (`os.fsync`) y actualiza el puntero `LATEST` mediante `os.replace` atómico sobre el mismo sistema de archivos, permitiendo que cualquier lector concurrente (`resolve`) vea siempre una instantánea íntegra.

---

### 3.4 Data Warehouse Financiero en PostgreSQL 16.15 (`src/warehouse/`)

- **Aislamiento de infraestructura:** Corre en el contenedor dedicado `postgres-warehouse` (`postgres:16.15-bookworm` fijado por digest SHA-256), en red privada interna sin mapear `5432` al host, separado físicamente del contenedor `postgres` que almacena los metadatos de Airflow.
- **Modelo dimensional (Esquema Estrella — 7 tablas):**
  - **Dimensiones (4):** `dim_banco` (5 bancos MVP + `Total Banca Múltiple` + pseudo-entidad `Macro`), `dim_fecha` (36 meses con atributos calendario), `dim_indicador` (6 indicadores financieros/macro) y `dim_tipo_credito` (`Consumo`, `Hipotecario`, `General`, `Macro`).
  - **Tabla de hechos:** `fact_indicador_financiero` con **precisión exacta `NUMERIC(18, 6)`** (evitando errores de representación binaria IEEE 754 en tasas y saldos), clave única compuesta `(banco_id, fecha_id, indicador_id, tipo_credito_id)` y 5 claves foráneas estrictas (`1,404` hechos = `1,296` SBS + `108` BCRP).
  - **Control y linaje (2):** `etl_carga_version` (historial de versiones cargadas, contadores de inserción/actualización/sin cambio y linaje causal doble) y `etl_warehouse_estado` (tabla de fila única `id = TRUE` con el puntero activo del almacén).
- **Garantías transaccionales del cargador (`src/warehouse/loader.py`):**
  1. Validación previa del `--expected-manifest-sha256` y cadena completa de ancestros **antes** de abrir conexión a PostgreSQL.
  2. Timeouts transaccionales acotados por sesión/transacción mediante `set_config(..., true)`: `lock_timeout = 30s`, `statement_timeout = 60s`, `idle_in_transaction_session_timeout = 60s` y `client_connection_check_interval = '5s'`.
  3. Exclusión mutua con `pg_advisory_xact_lock`, rechazo de versiones obsoletas o divergentes (código de salida `3`) e idempotencia real (`already_loaded: true` si la versión ya es la activa).
  4. `UPSERT` condicional (`WHERE valor IS DISTINCT FROM EXCLUDED.valor`) seguido de una **reconciliación SQL completa** (igualdad de cardinalidad, 0 nulos, 3 anclas históricas y diferencia simétrica de `(clave, valor)` igual a `0`) dentro de la misma transacción; cualquier discrepancia provoca `ROLLBACK` total.
- **Capa analítica de solo lectura (`src/warehouse/views.sql` y `queries.py`):**
  - **5 vistas SQL** (`vw_macro_mensual` con rezagos por calendario `INTERVAL '1 month'`, `vw_panel_bancario_mensual`, `vw_panel_5_bancos_mensual` y sus cruces `N:1` con macroeconomía garantizando cero multiplicación de filas).
  - **4 consultas analíticas (`Q1`–`Q4`)** ejecutadas bajo `SET TRANSACTION READ ONLY` (anclas y resumen estructural, evolución por entidad, ranking de brecha frente al sistema y correlaciones exploratorias con primeras diferencias).
- **Seguridad de credenciales (`src/warehouse/secretos.py`):** Módulo *stdlib-only* (importable también desde el intérprete de Airflow sin requerir `psycopg`) que redacta contraseñas en URIs PostgreSQL, parámetros `password=` (incluidos codificados en URL) y `PGPASSWORD` antes de emitir cualquier excepción o JSON de error.

---

### 3.5 Orquestación e Infraestructura en Contenedores (`Apache Airflow 3.3.2` + `Docker Compose`)

- **Arquitectura de doble entorno en `docker/airflow/Dockerfile`:**
  - Parte de `apache/airflow:3.3.2-python3.14` fijada por digest SHA-256, sin alterar su `ENTRYPOINT` ni mezclar librerías del pipeline en el entorno del orquestador.
  - Construye `/opt/pipeline-venv` aislado, fija permisos de solo lectura (`0444` en código/DAG y `0555` en directorios) y ejecuta en *build-time* tanto `pip check` en ambos entornos como el *golden master* (`validate.py`) y las pruebas SDK (`tests_airflow/`).
- **DAG `historico_mensual` (7 tareas secuenciales):**
  - Flujo: `ingest >> verify_ingest >> rebuild >> verify_rebuild >> publish >> verify_version >> load_warehouse`.
  - Ejecución manual controlada (`schedule=None`, `max_active_runs=1`) sobre periodos `YYYY-MM` validados (`2023-01..2025-12`).
  - Las primeras 6 tareas operan con `retries=0` (fallo determinista inmediato). La 7.ª tarea (`load_warehouse`) recibe `(version_id, manifest_sha256)` por XCom desde `verify_version` (nunca usa `LATEST` ni expone `--dsn` en `argv`) y configura `retries=2`, `retry_delay=30s` y `execution_timeout=180s`.
- **Clasificación inteligente de fallos y cancelación IPC (`AdaptadorCLI` + `HistoricoOperator`):**
  - Solo reintenta ante errores transitorios de infraestructura PostgreSQL/red (código `5`: `SQLSTATE` `08xxx`, `55P03`, `57P03`, `57014`, `25P03` o fallos DNS/socket de `libpq`). Los errores permanentes o de contrato (`28P01`, `3D000`, código `1`/`2`/`3`/`4`) disparan `AirflowFailException` sin agotar reintentos inútiles.
  - Ante cancelación o *timeout* de Airflow, `AdaptadorCLI` envía `SIGTERM` al grupo de procesos; el manejador de señales de `loader.py` ejecuta `conn.cancel()` contra PostgreSQL liberando bloqueos y sesiones activas en **`<= 0.51 s`** antes de escalar a `SIGKILL`.

---

### 3.6 Ingeniería de Variables, Machine Learning y Reglas de Negocio (`scikit-learn 1.9.1`)

- **Construcción del panel analítico (`src/features/build_features.py`):**
  - Pivotea los indicadores bancarios de las **5 entidades objetivo** (`BCP`, `BBVA`, `Interbank`, `Scotiabank`, `Mibanco`) en las carteras `Consumo` e `Hipotecario`, excluyendo explícitamente `Total Banca Múltiple` para impedir contaminación del agregado sistémico.
  - Genera rezagos `t-1` y `t-2` particionados estrictamente por `(banco_id, tipo_credito_id)`, produciendo **`340` observaciones limpias × `23` columnas** (`34` meses efectivos `2023-03..2025-12` × `10` series, `0` nulos).
- **Validación *Out-of-Time* y preprocesamiento (`src/models/train_models.py`):**
  - **Train:** `2023-03` a `2024-12` (`220` filas, `64.7%`). **Test:** `2025-01` a `2025-12` (`120` filas, `35.3%`).
  - Pipeline reproducible con `ColumnTransformer`: `StandardScaler` sobre variables numéricas rezagadas y `OneHotEncoder(drop='first')` sobre `banco_id` y `tipo_credito_id`, ajustado únicamente con `X_train`.
  - **Modelos evaluados:**
    - *Clasificación de regímenes de estrés (`riesgo_alto`):* **Regresión Logística** (`class_weight='balanced'`, ROC-AUC Test `0.8427`, Recall `83.87%`) frente a **KNN Classifier** (`k=5`, pesos por distancia, ROC-AUC Test `0.8373`, Accuracy `72.50%`, F1 `0.6024`).
    - *Regresión explicativa (`morosidad_t` continua):* **Regresión Lineal (OLS)** alcanzando **$R^2 = 0.9920$**, **MAE $= 0.1066\text{ pp}$** y **RMSE $= 0.1449\text{ pp}$** en Test 2025.
- **Capa de decisión operativa (`src/models/decision_rules.py`):**
  - Traduce las probabilidades fuera de muestra de la Regresión Logística en tres bandas accionables sobre los `120` casos de 2025: **Bajo** (`P < 0.35`, `18` casos con **`0` falsos negativos**), **Medio** (`0.35 <= P < 0.65`, `65` casos) y **Alto** (`P >= 0.65`, `37` casos).

---

### 3.7 Integración Continua y Verificación Automatizada (`.github/workflows/ci.yml`)

Cada `push` y `pull_request` ejecuta **3 jobs independientes en paralelo** sobre `ubuntu-latest`:

1. **`lint-and-test`:** Instala `pipeline.lock` con verificación de hashes SHA-256 en Python `3.14`, valida `pip check`, ejecuta `ruff check` sobre todo el árbol (`src`, `tests`, `dags`, `tests_airflow`, `docker/airflow`) y corre la suite `pytest tests/` (`434 passed, 20 skipped` sin motor PostgreSQL externo).
2. **`warehouse-postgres-tests`:** Levanta un *service container* oficial `postgres:16.15-bookworm` verificado por *healthcheck*, inicializa el esquema estrella y las 5 vistas (`python -m src.warehouse.db`) y ejecuta con `REQUIRE_WAREHOUSE_DB=1` las **53 pruebas del subsistema Warehouse** (restricciones DDL, precisión `NUMERIC(18,6)`, `UPSERT`, reconciliación, rollbacks ACID, timeouts transaccionales, bloqueos concurrentes, consultas `READ ONLY` y sanitización de secretos).
3. **`airflow-image-and-tests`:** Construye desde cero (`--no-cache`) la imagen Docker de Airflow 3.3.2 validando durante el build el *golden master* (`validate.py`, incluida la prueba de aislamiento de intérpretes) y ejecuta las **21 pruebas `unittest` del SDK de Airflow** dentro de un contenedor endurecido (`--network none --read-only --memory 1g --cpus 2`).

---

## 4. Documentación Específica por Subsistema

- [Contrato JSON de la CLI Histórica](cli_historico_json.md)
- [Adaptador IPC de Subprocesos (`AdaptadorCLI`)](adaptador_cli.md)
- [Especificación del Data Warehouse en PostgreSQL 16](warehouse_postgresql.md)
- [Contrato Operativo del DAG `historico_mensual`](dag_historico_mensual.md)
- [Evidencia de Validación End-to-End en Airflow y Compose](validacion_airflow.md)
- [Operación Local de Contenedores Airflow + Warehouse](../docker/airflow/README.md)
- [Decisiones de Infraestructura e Imagen Docker](../docker/airflow/infraestructura.md)
