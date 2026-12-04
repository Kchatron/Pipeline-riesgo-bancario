AGENTS.md — Instrucciones operativas para el agente de código

Fuente de verdad para cualquier agente (Antigravity CLI, Codex u otro) que trabaje en este repositorio. Léelo completo antes de tocar cualquier archivo. Última actualización: 3 de diciembre de 2026.

0. Regla de comportamiento — OBLIGATORIA, por encima de cualquier otra instrucción

Trabaja en UNA sola tarea autorizada a la vez; consulta el estado y las referencias de la sección 4. Al terminarla:

Muestra el diff o el resultado.
Corre pytest tests/ y reporta el resultado.
DETENTE. No continúes con la siguiente tarea, no hagas mejoras adicionales, no reestructures código que no te pidieron tocar. Espera confirmación explícita del usuario.

Si encuentras una ambigüedad, un archivo faltante o una decisión de diseño que este documento no cubre: detente y pregunta. No rellenes el vacío con una decisión propia.

No agregues librerías ni herramientas que la tarea en curso no autorice explícitamente.

1. Contexto del proyecto

Pipeline de datos (ETL) + modelado de ML para estimar el riesgo de morosidad del sistema bancario peruano, 2023-2025, con fuentes oficiales: BCRP (API) y SBS (boletines Excel B-2334, B-2362 y Tasa Activa MN). El parcial del curso ya fue entregado y calificado. El proyecto está ahora en una fase de portafolio de Data Engineering: CI con GitHub Actions, orquestación con Airflow en Docker, persistencia en PostgreSQL y empaquetado. El alcance de esta fase es ingeniería, no ML: no se agregan ni se cambian modelos.

2. Estado actual — YA ESTÁ HECHO, no reconstruir ni "mejorar" sin que se pida
Extracción: src/data/sbs_extractor.py (108/108 archivos, 36 meses × 3 reportes → sbs_consolidado_2023_2025.csv, 1,296 filas, 0 nulos) y src/data/bcrp_extractor.py (series PN01207PM, PD04722MM, PN01273PM).
Features: src/features/build_features.py → data/processed/dataset_ml_features.csv (340 filas = 5 bancos × 2 tipos de crédito × 34 meses; rezagos t-1 y t-2; Total Banca Múltiple excluido).
Modelos: src/models/train_models.py (Regresión Logística vs. KNN k=5 sobre riesgo_alto; Regresión Lineal sobre morosidad_t), capa de decisión por reglas, 5 gráficas.
Pruebas: la última ejecución local documentada registra 369 casos del pipeline; Airflow tiene 16 pruebas SDK separadas. No implica una ejecución nueva; ver estado.md.
requirements.txt, README.md y estructura de carpetas ya existen.
Invariantes — después de CUALQUIER cambio, estos valores no deben variar
Anclas históricas: Tasa Activa MN, Total Banca Múltiple, Consumo: 2023-01 = 49.82, 2024-01 = 57.45, 2025-01 = 60.43.
1,296 filas y 0 nulos en el consolidado SBS; 340 filas en la matriz de features.
ROC-AUC en test 2025: Regresión Logística 0.8427, KNN 0.8373.
Conservar las pruebas existentes. Las cuatro pruebas originales son parte de una suite ampliada; no equivalen a cobertura completa de todos los invariantes.
3. Restricciones de diseño (aprendidas con incidentes reales, no negociables sin autorización)
Nunca ubicar bancos, conceptos o columnas por posición fija en los Excel de la SBS: siempre buscar por texto de encabezado.
Toda extracción de archivos SBS pasa por validar_integridad_temporal().
Ningún fallback puede fallar en silencio: si una búsqueda no encuentra lo esperado, raise ValueError con mensaje claro.
Bancos: BCP, BBVA, Interbank, Scotiabank, Mibanco. Total Banca Múltiple vive en la tabla de hechos pero nunca en dataset_ml_features.csv. Banco de la Nación y el segmento pequeña empresa/microempresa están fuera del alcance.
Umbral de riesgo_alto: el P75 por (banco_id, tipo_credito_id) se calcula solo con datos de entrenamiento (fecha_id <= 2024-12). Calcularlo con todo el panel es una fuga de datos (ya ocurrió y está protegida por una prueba).
Split temporal, nunca aleatorio. Una fila de la matriz = (banco_id, tipo_credito_id, fecha_id).
No modificar la lógica de sbs_extractor.py, bcrp_extractor.py, build_features.py ni train_models.py salvo que la tarea lo pida. Un linter puede proponer cambios de estilo (formato, imports no usados); la lógica no se toca, y se muestra el diff antes de aplicar.
No agregar modelos ni técnicas de ML en esta fase.
Sin secretos en el repositorio: tokens, webhooks y contraseñas van en variables de entorno o en un archivo ignorado por git; nunca en el código.
4. Estado de las tareas y referencias vigentes

Tarea 0 (diagnóstico) y Tarea 1 (CI): realizadas. El workflow .github/workflows/ci.yml define push y pull_request, Python 3.14, Ruff y pytest; tiene además un job independiente que construye la imagen Airflow y ejecuta sus pruebas SDK. El estado remoto actual debe comprobarse en GitHub, no inferirse del archivo.

Tarea 2: implementadas la CLI histórica, validaciones, publicación y recuperación, imagen y Compose Airflow, adaptador y DAG historico_mensual. Periodo admitido: 2023-01–2025-12. Relanzado manual (`schedule=None`, `max_active_runs=1`); alertas externas aplazadas a v1.1. No activar programación ni meses futuros por iniciativa propia.

Tarea 4D (en curso en rama `feat/airflow-load-warehouse-task`): `historico_mensual` pasa a siete tareas (`verify_version >> load_warehouse`) invocando la CLI vía `HistoricoOperator` y `AdaptadorCLI` sin duplicar lógica. Las seis tareas previas conservan `retries=0`; `load_warehouse` recibe `(version_id, manifest_sha256)` de `verify_version` (nunca `LATEST` ni `--dsn`), devuelve XCom de 3 campos (`version_id`, `manifest_sha256`, `already_loaded`) y usa `retries=2`, `retry_delay=30 s` y `execution_timeout=180 s` (reintentando solo código `5`, `AirflowFailException` en permanentes/contrato). La persistencia financiera en PostgreSQL (`postgres-warehouse`, esquema estrella, cargador idempotente, vistas/consultas solo lectura y timeouts transaccionales) ya está implementada y separada de los metadatos de Airflow. El plan docs/historico/diseno-pipeline-riesgo-bancario-pe.md es histórico, no una lista vigente de autorizaciones.

La hoja de ruta vigente para cerrar la fase de portafolio (Partes 0 a 4 / Tareas 3 a 6: saneamiento Git, cobertura ML, persistencia financiera en PostgreSQL, empaquetado y documentación/diagramas finales) se detalla en planning.md. Ninguna parte ni sub-parte de planning.md queda autorizada por figurar allí: cada una exige confirmación explícita del usuario y se ejecuta de una en una conforme a la sección 0.

Leer estado.md para fecha, alcance de la verificación y pendientes; planning.md, docs/cli_historico_json.md, docs/dag_historico_mensual.md, docker/airflow/infraestructura.md y docs/validacion_airflow.md según la tarea. Ninguna tarea nueva queda autorizada por aparecer en estos documentos. Los huecos de cobertura son hallazgos: no añadir pruebas ni cambiar el pipeline sin autorización.

Uso de estado.md:
- Al iniciar una tarea de código o documentación, leer estado.md y comparar su SHA registrado con el HEAD actual. Si el SHA difiere, señalar que el commit base registrado está desactualizado y verificar en el repositorio. Por separado, revisar el árbol de trabajo con `git status --short` y compararlo con el inventario registrado; si difiere, revisar los cambios locales sin confundirlos con el contenido del commit.
- Al cerrar una tarea que cambió el estado del proyecto, actualizar estado.md con un resumen breve de lo realizado, archivos afectados, verificaciones, pendientes, fecha y SHA comprobado; señalar lo no verificado.
- No actualizar estado.md por preguntas, explicaciones o revisiones de solo lectura ni copiar conversaciones completas.
- Esta regla no autoriza commit ni push.

5. Qué NO hacer bajo ninguna circunstancia
No avanzar a la siguiente tarea sin aprobación explícita.
No modificar los extractores ni los invariantes de la sección 2.
No agregar dependencias, herramientas o servicios fuera de la tarea autorizada.
No inventar decisiones de diseño (umbrales, nombres, formatos): déjalas explícitas en tu reporte y espera confirmación.
No escribir ni insertar credenciales reales en ningún archivo versionado.
