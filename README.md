<div align="center">

# Pipeline de Riesgo de Morosidad Bancaria en el Perú (2023–2025)

**Plataforma End-to-End de Data Engineering y Machine Learning Predictivo**<br>
Ingesta resiliente de fuentes regulatorias oficiales (SBS y BCRP), almacén histórico inmutable, Data Warehouse en PostgreSQL 16, orquestación en Apache Airflow 3.3.2 y validación *out-of-time* con `scikit-learn`.

[![CI](https://github.com/Kchatron/Pipeline-riesgo-bancario/actions/workflows/ci.yml/badge.svg)](https://github.com/Kchatron/Pipeline-riesgo-bancario/actions/workflows/ci.yml)
![Python 3.14](https://img.shields.io/badge/Python-3.14-3776AB?logo=python&logoColor=white)
![Apache Airflow 3.3.2](https://img.shields.io/badge/Apache%20Airflow-3.3.2-017CEE?logo=apacheairflow&logoColor=white)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16.15-4169E1?logo=postgresql&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![scikit-learn](https://img.shields.io/badge/scikit--learn-1.9.1-F7931E?logo=scikitlearn&logoColor=white)
![Ruff](https://img.shields.io/badge/Ruff-0.17.1-261230?logo=ruff&logoColor=D7FF64)

[Contexto y Alcance](#1-por-qué-este-proyecto-y-cuál-es-su-alcance) · [Cifras Reales](#2-el-proyecto-en-cifras-reales) · [Arquitectura y ETL](#3-arquitectura-end-to-end-y-recorrido-del-pipeline) · [Machine Learning](#4-modelado-predictivo-y-reglas-de-decisión) · [CI/CD y Stack](#5-calidad-continua-cicd-y-stack-tecnológico) · [Ejecución Rápida](#6-guía-de-ejecución-rápida) · [Decisiones Clave](#7-decisiones-de-ingeniería-y-tradeoffs)

</div>

---

## 1. Por qué este proyecto y cuál es su alcance

Monitorear el deterioro crediticio en la banca peruana exige cruzar dos mundos que no hablan el mismo idioma técnico: los **boletines estadísticos Excel de la SBS** —cuya estructura de filas, encabezados y notas cambia entre meses— y las **series macroeconómicas del BCRP**.

Lo que nació como un reto académico para anticipar regímenes de estrés de morosidad fue rediseñado de punta a punta como una **plataforma de Ingeniería de Datos de nivel productivo**: extracción tolerante a cambios estructurales, publicación atómica de versiones inmutables, un Data Warehouse financiero aislado en PostgreSQL 16, orquestación contenedorizada en Apache Airflow 3.3.2 y pruebas automatizadas en la nube.

### Alcance funcional y reglas de dominio

- **Entidades evaluadas (5 Bancos MVP):** **BCP**, **BBVA**, **Interbank**, **Scotiabank** y **Mibanco**.
  - *Regla de diseño:* El agregado **`Total Banca Múltiple`** se conserva en la tabla de hechos y en PostgreSQL para validar anclas oficiales y comparar contra el sistema, pero se **excluye estrictamente** del dataset de Machine Learning para evitar sesgar a las entidades individuales. (Banco de la Nación y micro/pequeña empresa quedan fuera del alcance).
- **Segmentos crediticios:** **Consumo** e **Hipotecario**, seleccionados por su homogeneidad metodológica bajo normativa SBS.
- **Horizonte temporal:** **Enero 2023 – Diciembre 2025** (`36` cortes mensuales continuos sin huecos).
- **Fuentes primarias oficiales:**
  - **SBS (108 reportes Excel):** Boletín `B-2334` (Créditos Directos y Cartera Atrasada), Boletín `B-2362` (Morosidad por tipo de crédito) y reporte de `Tasas Activas Anuales en MN`.
  - **BCRP (API pública JSON):** Tipo de cambio interbancario PEN/USD (`PN01207PM`), Tasa de referencia de política monetaria (`PD04722MM`) e Inflación IPC 12 meses (`PN01273PM`).

---

## 2. El Proyecto en Cifras Reales

Todos los conteos, anclas regulatorias y métricas predictivas están protegidos por pruebas automatizadas en cada *commit*:

| Dimensión | Métrica Real Verificada | Significado Técnico y de Negocio |
| :--- | :--- | :--- |
| **Ingesta Regulatoria** | **108 Excels SBS + 3 series BCRP** | 36 meses × 3 reportes SBS (`1,296` registros) + `108` observaciones macroeconómicas con **0 valores nulos**. |
| **Anclas Oficiales SBS** | **49.82% · 57.45% · 60.43%** | Tasa Activa MN (`Total Banca Múltiple`, `Consumo`) validada exactamente en `2023-01`, `2024-01` y `2025-01`. |
| **Data Warehouse** | **1,404 hechos · `NUMERIC(18,6)`** | Esquema estrella en PostgreSQL 16 (`7` tablas, `5` vistas SQL y `4` consultas analíticas `READ ONLY`). |
| **Matriz Analítica ML** | **340 filas × 23 columnas** | 5 bancos × 2 carteras × 34 meses efectivos tras rezagos `t-1` y `t-2`; libre de *data leakage*. |
| **Desempeño en Test 2025** | **AUC 0.8427 (LogReg) · $R^2$ 0.9920** | Evaluación *out-of-time* pura sobre los 120 casos de 2025 (KNN `k=5` logra AUC `0.8373` y Accuracy `72.50%`). |
| **Orquestación y Calidad** | **DAG de 7 tareas · 454 + 21 tests** | Airflow 3.3.2 en Docker Compose y **3 jobs paralelos en GitHub Actions** con bloqueo SHA-256. |

---

## 3. Arquitectura End-to-End y Recorrido del Pipeline

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/architecture/architecture-dark.png">
  <img alt="Arquitectura End-to-End del Pipeline de Riesgo Bancario" src="docs/architecture/architecture.png" width="100%">
</picture>

El flujo de datos está dividido en **cuatro etapas desacopladas** para garantizar trazabilidad, atomicidad y cero corrupción silenciosa:

### Etapa 1 — Extracción Resiliente y Compuertas de Calidad (`src/data/`)
- **Cero posiciones fijas en Excel:** El extractor SBS inspecciona dinámicamente los encabezados por patrones de texto normalizado para absorber cambios mensuales de formato en los boletines oficiales.
- **Política *Fail-Fast*:** `validar_integridad_temporal()` exige los 36 periodos continuos y verifica las anclas históricas oficiales antes de aceptar la extracción; cualquier anomalía interrumpe el proceso con `ValueError` explícito.

### Etapa 2 — Transformación Anti-Leakage y Almacén Inmutable (`src/features/` + `src/pipeline/`)
- **Ingeniería de variables sin fuga temporal:** Construye rezagos `t-1` y `t-2` aislados por `(banco_id, tipo_credito_id)` y calcula el umbral crítico de morosidad (**percentil 75**) usando únicamente la historia de entrenamiento (`<= 2024-12`).
- **Publicación atómica `v-HASH` / `LATEST`:** Cada corrida sella sus artefactos y hashes SHA-256 en un directorio inmutable (`versions/v-<hash>/`), sincroniza a disco (`fsync`) y conmuta el puntero `LATEST` con `os.replace` bajo bloqueo exclusivo (`flock`), evitando lecturas parciales.

### Etapa 3 — Data Warehouse Financiero en PostgreSQL 16 (`src/warehouse/`)
- **Infraestructura aislada:** Corre en un servicio dedicado (`postgres-warehouse`) dentro de una red privada sin puertos expuestos al host y separado físicamente de la base de metadatos de Airflow.
- **Carga transaccional y reconciliación SQL:** Adquiere `pg_advisory_xact_lock`, aplica *timeouts* transaccionales acotados, ejecuta `UPSERT` idempotente sobre `fact_indicador_financiero` (`NUMERIC(18,6)`) y reconcilia en SQL que la diferencia simétrica entre la versión publicada y la tabla sea exactamente cero antes de confirmar el `COMMIT`.
- **Consumo analítico seguro:** Expone 5 vistas dimensionales (sin multiplicación de filas al cruzar con variables macroeconómicas) y 4 consultas ejecutadas estrictamente en `SET TRANSACTION READ ONLY`.

### Etapa 4 — Orquestación Productiva en Apache Airflow 3.3.2 (`dags/` + `src/orquestacion/`)
- **Doble entorno Python aislado:** La imagen Docker mantiene intacto el entorno de Airflow y ejecuta toda la lógica del pipeline mediante subprocesos IPC sobre `/opt/pipeline-venv` de solo lectura.
- **DAG `historico_mensual` (7 tareas):** Encadena `ingest >> verify_ingest >> rebuild >> verify_rebuild >> publish >> verify_version >> load_warehouse`. `load_warehouse` consume el par exacto `(version_id, manifest_sha256)` vía XCom, reintenta únicamente fallos transitorios de red/bloqueo (código `5`) y cancela limpiamente sesiones activas en PostgreSQL (`SIGTERM` → `conn.cancel()`) ante vencimientos de tiempo.

---

## 4. Modelado Predictivo y Reglas de Decisión

Al tratarse de series de tiempo en panel bancario, una partición aleatoria filtraría información futura en el entrenamiento. Todo el modelado en `scikit-learn` (`StandardScaler` + `OneHotEncoder` dentro de `ColumnTransformer`) respeta una **partición temporal estricta (*out-of-time*)**:

- **Entrenamiento (`Train`):** Marzo 2023 – Diciembre 2024 (`220` observaciones = 22 meses × 10 carteras, `64.7%`).
- **Prueba futura (`Test`):** Enero 2025 – Diciembre 2025 (`120` observaciones = 12 meses × 10 carteras, `35.3%`).

### 4.1 Clasificación de Regímenes de Estrés (`riesgo_alto`)

Predice si la morosidad del mes superará el percentil 75 histórico de esa entidad y cartera:

| Modelo (`scikit-learn`) | Rol | Accuracy (Test) | Precision (Clase 1) | Recall (Clase 1) | F1-Score | ROC-AUC (Test 2025) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Regresión Logística** | Baseline interpretable | 64.17% | 40.62% | **83.87%** | 0.5474 | **0.8427** |
| **KNN Classifier (`k=5`)** | No paramétrico | **72.50%** | **48.08%** | 80.65% | **0.6024** | 0.8373 |

- **Lectura técnica:** Ambos modelos superan **0.83 de ROC-AUC** y **80% de sensibilidad (*Recall*)** fuera de muestra sin fuga del umbral P75. **KNN (`k=5`)** ofrece el mejor balance global (F1 `0.6024`), mientras que la **Regresión Logística** maximiza la captura de alertas tempranas (`Recall 83.87%`, apenas 5 falsos negativos en todo 2025).

### 4.2 Regresión Lineal sobre `morosidad_t` Continua

Cuantifica la inercia de cartera y el impacto de las variables macroeconómicas sobre la tasa exacta de morosidad en 2025:

| Métrica Continua | Train (2023–2024) | Test Out-of-Time (2025) | Factores Explicativos Principales (Coeficientes Estandarizados / Dummy) |
| :--- | :---: | :---: | :--- |
| **$R^2$ Score** | 0.9712 | **0.9920** | `morosidad_lag1` (**+1.0515**): fuerte persistencia autorregresiva mensual. |
| **MAE** | 0.1221 pp | **0.1066 pp** | `banco_id_Mibanco` (**+0.1435**) y `tasa_referencia_lag1` (**+0.0710**): prima microfinanciera y presión monetaria. |
| **RMSE** | 0.1721 pp | **0.1449 pp** | `tipo_credito_id_Hipotecario` (**-0.1362**): mayor resiliencia estructural frente a consumo. |

### 4.3 Capa de Triaje Operativo (Test 2025, `N = 120`)

Las probabilidades de la Regresión Logística alimentan una capa determinista de reglas de negocio (`src/models/decision_rules.py`) que traduce las predicciones en acciones operativas auditables:

| Nivel de Riesgo | Corte de Probabilidad | Casos en 2025 | Eventos Reales de Estrés | Acción Operativa Sugerida |
| :---: | :---: | :---: | :---: | :--- |
| **Bajo** | `P < 0.35` | **18 (15.0%)** | **0 de 18 (0 FN)** | Aprobación automática y monitoreo estándar (banda segura sin falsos negativos). |
| **Medio** | `0.35 <= P < 0.65` | **65 (54.2%)** | 11 de 65 | Revisión preventiva de cartera, ajuste de tasa y garantías. |
| **Alto** | `P >= 0.65` | **37 (30.8%)** | 20 de 37 | Alerta temprana prioritaria y auditoría focalizada de exposición. |

### 4.4 Resultados Visuales en Test 2025

<p align="center">
  <img src="Graficas_Comparativas_Modelos/01_comparativa_metricas_clasificacion.png" alt="Comparativa de Métricas de Clasificación en Test 2025" width="49%">
  <img src="Graficas_Comparativas_Modelos/02_matrices_confusion.png" alt="Matrices de Confusión Out-of-Time 2025" width="49%">
</p>
<p align="center">
  <img src="Graficas_Comparativas_Modelos/04_regresion_lineal_pred_vs_real.png" alt="Regresión Lineal Morosidad Real vs Predicha en Test 2025" width="72%">
</p>

---

## 5. Calidad Continua (CI/CD) y Stack Tecnológico

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/architecture/cicd-dark.png">
  <img alt="Pipeline CI/CD en GitHub Actions con 3 Jobs Paralelos" src="docs/architecture/cicd.png" width="100%">
</picture>

Cada cambio pasa por **3 jobs paralelos en GitHub Actions** (`.github/workflows/ci.yml`): verificación de estilo e invariantes con hashes SHA-256 (`lint-and-test`), pruebas transaccionales contra un contenedor oficial de **PostgreSQL 16.15** (`warehouse-postgres-tests`) y construcción limpia de la imagen **Airflow 3.3.2** con validación *golden master* y pruebas SDK sin acceso a red (`airflow-image-and-tests`).

| Área | Tecnologías Principales | Responsabilidad en el Sistema |
| :--- | :--- | :--- |
| **Core y Empaquetado** | Python `3.14`, `setuptools`, `pipeline.lock` | Paquete instalable (`pipeline-riesgo-bancario`), 3 CLIs oficiales y 33 wheels fijados por SHA-256. |
| **ETL y Almacén** | `pandas 3.0.5`, `openpyxl`, `xlrd`, `requests` | Extracción dinámica SBS/BCRP, compuertas de calidad y versiones inmutables atómicas (`LATEST`). |
| **Data Warehouse** | PostgreSQL `16.15`, `psycopg 3.3.9`, SQL | Esquema estrella `NUMERIC(18,6)`, reconciliación exacta, `pg_advisory_xact_lock` y vistas `READ ONLY`. |
| **Orquestación** | Apache Airflow `3.3.2`, Docker Compose | DAG manual de 7 tareas, aislamiento de intérpretes, reintentos por `SQLSTATE` y secretos externos. |
| **ML y Calidad** | `scikit-learn 1.9.1`, `pytest 9.1.1`, `Ruff` | Validación *out-of-time*, capa de decisión operativa y 475 verificaciones automatizadas totales. |

> Para revisar versiones exactas, esquemas internos y justificación por herramienta, consulta **[docs/STACK.md](docs/STACK.md)**.

---

## 6. Guía de Ejecución Rápida

### Opción A — Ejecución Local Rápida (CLI + Tests + Machine Learning)

Ideal para inspeccionar el código, correr la suite de pruebas y reproducir los modelos en minutos (requiere **Python 3.11+**, recomendado `3.14`):

```bash
git clone https://github.com/Kchatron/Pipeline-riesgo-bancario.git
cd Pipeline-riesgo-bancario

python3 -m venv .venv
source .venv/bin/activate

# Instala el paquete en modo editable con herramientas de desarrollo y entry points CLI
pip install -e ".[dev]"

# 1. Verificar estilo e invariantes del pipeline (434 passed sin requerir PostgreSQL activo)
ruff check src tests dags tests_airflow docker/airflow
pytest tests/

# 2. Inicializar y verificar un almacén histórico inmutable de prueba
historico-cli init --store /tmp/demo-store --json
historico-cli verify --store /tmp/demo-store --candidate initial --json

# 3. Reproducir entrenamiento out-of-time, métricas y artefacto de decisiones 2025
python src/models/train_models.py
```

### Opción B — Plataforma Completa en Docker Compose (Airflow 3.3.2 + PostgreSQL 16)

Levanta el entorno productivo local con aislamiento de red, credenciales generadas fuera del repositorio (`0600`) y el Data Warehouse financiero:

```bash
# 1. Construir la imagen validada (ejecuta pip check, golden master y 21 tests SDK en el build)
docker build --platform linux/amd64 -f docker/airflow/Dockerfile -t historico-airflow:local .
IMAGE_ID="$(docker image inspect historico-airflow:local --format '{{.Id}}')"

# 2. Generar directorios y secretos fuera del repositorio
python3 docker/airflow/prepare_local.py --parent "$HOME/historico-runtime" --image-id "$IMAGE_ID"
ENV_FILE="$HOME/historico-runtime/historico-airflow/local.env"

# 3. Inicializar almacén inmutable, base financiera PostgreSQL 16 y servicios Airflow
docker compose --env-file "$ENV_FILE" -f docker/airflow/compose.yml --profile data run --rm data-init
docker compose --env-file "$ENV_FILE" -f docker/airflow/compose.yml --profile warehouse run --rm warehouse-init
docker compose --env-file "$ENV_FILE" -f docker/airflow/compose.yml up -d

# 4. Ejecutar consultas analíticas de solo lectura (Q1–Q4) sobre el Data Warehouse
docker compose --env-file "$ENV_FILE" -f docker/airflow/compose.yml --profile warehouse run --rm \
  warehouse-cli -m src.warehouse.queries --query all --json
```

> Guía paso a paso de disparo del DAG en `http://127.0.0.1:8080`, inspección y apagado limpio en **[docker/airflow/README.md](docker/airflow/README.md)**.

---

## 7. Decisiones de Ingeniería y Tradeoffs

- **Dos contenedores PostgreSQL separados (`postgres` vs. `postgres-warehouse`):** Mezclar los metadatos internos del orquestador con los hechos financieros acopla ciclos de vida, *backups* y permisos. Separarlos añade ~`512 MB` de RAM en Compose, pero replica el aislamiento real entre *Control Plane* y *Data Plane*.
- **Subproceso IPC (`/opt/pipeline-venv`) en lugar de mezclar librerías en Airflow:** Instalar `pandas 3.0.5`, `scikit-learn` y `psycopg` dentro del intérprete de Airflow suele romper restricciones internas del orquestador. Invocar la CLI por subproceso desacopla por completo ambas pilas y permite probar el pipeline sin levantar Airflow.
- **Almacén inmutable en archivos antes de PostgreSQL:** Publicar primero versiones `v-HASH` selladas con SHA-256 ofrece auditoría exacta de entradas de ML, *rollbacks* instantáneos y una fuente de verdad contra la cual reconciliar matemáticamente cada carga SQL.
- **DAG manual (`schedule=None`, `max_active_runs=1`) frente a cron abierto:** El estudio cubre la ventana cerrada `2023-01..2025-12` y las publicaciones regulatorias de la SBS no ocurren en un minuto fijo del calendario; el disparo controlado evita corridas vacías y garantiza repetibilidad determinista.

---

## 8. Estructura del Repositorio y Documentación Técnica

```text
├── .github/workflows/ci.yml        # CI/CD con 3 jobs paralelos (Lint/Pytest, PostgreSQL 16, Imagen Airflow)
├── dags/historico_mensual.py       # DAG manual de 7 tareas en Apache Airflow 3.3.2
├── docker/airflow/                 # Dockerfile fijado por digest, Compose, pipeline.lock y scripts seguros
├── docs/                           # Documentación de arquitectura, contratos JSON/IPC, DAG y Warehouse
│   ├── architecture/               # Diagramas End-to-End y CI/CD (fuentes HTML + PNGs claro/oscuro)
│   └── STACK.md                    # Desglose técnico detallado y justificación capa por capa
├── src/
│   ├── data/                       # Extractores resilientes SBS (Excel dinámico) y BCRP (API REST)
│   ├── features/                   # Panel 340×23, rezagos t-1/t-2 y umbral P75 sin fuga temporal
│   ├── pipeline/                   # CLI histórica transaccional, manifiestos SHA-256 y puntero LATEST
│   ├── warehouse/                  # Esquema estrella PostgreSQL 16, cargador ACID, vistas y secretos
│   ├── orquestacion/               # HistoricoOperator y AdaptadorCLI (IPC, redacción y cancelación)
│   └── models/                     # Entrenamiento out-of-time (scikit-learn) y reglas operativas
├── tests/                          # Suite de calidad de datos, anti-leakage, CLI, empaquetado y PG 16
├── tests_airflow/                  # Pruebas unitarias sobre el SDK real de Apache Airflow 3.3.2
├── Graficas_Comparativas_Modelos/  # Visualizaciones de evaluación exportadas a 300 DPI
└── pyproject.toml                  # Definición formal del paquete Python y entry points CLI
```

### Mapa de contratos y especificaciones en `docs/`

- **[Stack Tecnológico Detallado](docs/STACK.md)** — versiones fijadas, decisiones de diseño y arquitectura por capas.
- **[Data Warehouse en PostgreSQL 16](docs/warehouse_postgresql.md)** — modelo estrella, linaje causal, reconciliación SQL, timeouts y catálogo `SQLSTATE`.
- **[DAG `historico_mensual`](docs/dag_historico_mensual.md)** — contrato de las 7 tareas, XCom, política de reintentos y recuperación.
- **[Evidencia de Validación Airflow + Warehouse](docs/validacion_airflow.md)** — corridas reales E2E en Docker Compose y pruebas de fallo/timeout.
- **[Contrato JSON de la CLI](docs/cli_historico_json.md)** y **[Adaptador IPC (`AdaptadorCLI`)](docs/adaptador_cli.md)** — interfaz entre Airflow y el pipeline.
- **[Guía Operativa de Contenedores](docker/airflow/README.md)** y **[Diseño de Infraestructura Docker](docker/airflow/infraestructura.md)**.
