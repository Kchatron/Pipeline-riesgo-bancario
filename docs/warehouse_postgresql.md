# Persistencia Financiera en PostgreSQL: Esquema, Migración, Linaje y Reconciliación

Este documento especifica el diseño operativo e invariantes del Data Warehouse financiero en PostgreSQL 16 (`src/warehouse/`), separado de la base de metadatos de Airflow.

---

## 1. Modelo de Datos y Semántica de Versiones

El esquema estrella (`src/warehouse/schema.sql`) consta de **7 tablas**:

- **Dimensiones (4):** `dim_banco` (5 bancos MVP, `Total Banca Múltiple` y miembro explícito `Macro`), `dim_fecha` (`YYYY-MM` + `DATE` primer día del mes), `dim_indicador` (3 SBS + 3 BCRP) y `dim_tipo_credito` (`Consumo`, `Hipotecario`, `Macro`).
- **Tabla de hechos (`fact_indicador_financiero`):**
  - Grano único garantizado por `CONSTRAINT uq_fact_indicador_grano UNIQUE (banco_id, fecha_id, indicador_id, tipo_credito_id)` y `valor NUMERIC(18, 6) NOT NULL`.
  - `version_id` registra **la versión inmutable (`v-HASH`) que insertó originalmente el hecho o que modificó efectivamente su `valor`** (`ON CONFLICT ... DO UPDATE ... WHERE fact_indicador_financiero.valor IS DISTINCT FROM EXCLUDED.valor`).
  - Si una versión posterior trae el mismo valor para una clave, esa fila no se reescribe ni altera su `version_id` o `actualizado_en`. Si cambia el valor de $k$ celdas, solo esas $k$ filas actualizan `valor`, `version_id` y `actualizado_en`.
- **Registro auditable de cargas (`etl_carga_version`):**
  - Guarda por separado:
    1. `previous_warehouse_version_id`: la versión que estaba activa en el warehouse justo antes de aplicar esta carga (`NULL` en la primera carga). Tiene FK hacia `etl_carga_version(version_id)`.
    2. `publication_base_version_id` y `publication_base_manifest_sha256`: la base directa declarada en el `manifest.json` del paquete en disco (`NULL` en la versión raíz). No exige FK en SQL porque el warehouse puede avanzar válidamente de `v1` a `v3` aunque la versión intermedia `v2` solo exista publicada en disco (`/store/historico/versions/v2`).
  - Registra además el desglose exacto `filas_insertadas + filas_actualizadas + filas_sin_cambio = filas_totales`.
- **Puntero de estado activo (`etl_warehouse_estado`):**
  - Tabla de fila única (`id = TRUE`) con `current_version_id` y `current_manifest_sha256` (homólogo en SQL a `LATEST` en disco).

---

## 2. Migración en Línea desde el Esquema Inicial (Sin Recrear Tablas)

`src/warehouse/schema.sql` aplica una **migración aditiva e idempotente en línea**, sin `DROP TABLE` ni recreación de tablas existentes:

1. `ALTER TABLE etl_carga_version ADD COLUMN IF NOT EXISTS` agrega `previous_warehouse_version_id`, `publication_base_version_id`, `publication_base_manifest_sha256`, `filas_insertadas`, `filas_actualizadas` y `filas_sin_cambio`.
2. Para cualquier carga previa anterior a la migración (donde los tres contadores nuevos valían `0` con `filas_totales > 0`), rellena `filas_insertadas = filas_totales`.
3. Registra en `pg_constraint` (solo si aún no existen) la FK `fk_etl_carga_prev_wh` y los `CHECK` de formato SHA-256, paridad nula de `publication_base_*` y suma exacta `chk_etl_carga_desglose`.
4. Crea `etl_warehouse_estado` si no existe y, cuando está vacía pero `etl_carga_version` ya contiene cargas previas, inicializa automáticamente el puntero único con la última carga registrada (`ORDER BY carga_id DESC LIMIT 1`).
5. `fact_indicador_financiero.version_id` ya existía con `NOT NULL` y FK a `etl_carga_version(version_id)`, por lo que todos los hechos existentes conservan su identidad y trazabilidad intactas.

---

## 3. Control de Concurrencia, Orden Causal y Fallo Cerrado

1. **Verificación previa al contacto con la BD (`--expected-manifest-sha256`):**
   - Si se proporciona `--expected-manifest-sha256`, `loader.py` verifica el paquete en disco y compara los 64 caracteres hexadecimales del `manifest.json` **antes** de abrir conexión o iniciar transacción en PostgreSQL. Si difiere, aborta con código `1` sin tocar la base.
2. **Timeouts transaccionales (`set_config(..., true)`) y bloqueo:**
   - Como **primera instrucción** dentro de cada transacción explícita en `loader.py` (carga y `verify`) y `db.py` (`inicializar_esquema` y `verify`) —antes de adquirir el advisory lock—, se aplican `lock_timeout`, `statement_timeout` e `idle_in_transaction_session_timeout` con `set_config(..., true)` (alcance estrictamente local a la transacción; `queries.py` queda fuera de este mecanismo).
   - Son configurables mediante variables de entorno enteras en milisegundos (`> 0` y `<= 3_600_000` ms; rechaza vacío, `NaN`, flotantes, booleanos, `<= 0` y valores por encima del tope):
     - `WAREHOUSE_LOCK_TIMEOUT_MS` (default **`30000`** = 30 s)
     - `WAREHOUSE_STATEMENT_TIMEOUT_MS` (default **`60000`** = 60 s)
     - `WAREHOUSE_IDLE_IN_TX_TIMEOUT_MS` (default **`60000`** = 60 s)
   - Tras aplicar los timeouts, el cargador adquiere `pg_advisory_xact_lock(hashtext('riesgo_bancario.warehouse.load'))` y **recién después** lee `etl_warehouse_estado` (`FOR UPDATE`). Dos cargas simultáneas quedan serializadas sin condiciones de carrera y acotadas por `lock_timeout`.
3. **Validación de cadena de ancestros (`publication_base`):**
   - El cargador recorre la cadena `publication_base` en `/store/historico/versions/` verificando la integridad completa de cada ancestro. **Si falta el directorio o `manifest.json` de cualquier ancestro, o su hash no coincide, falla cerrado (código `1`).**
   - Si `current_version_id == version_id`: reconcilia contenido y responde de forma idempotente (`already_loaded: true`, código `0`).
   - Si `current_version_id` figura en los ancestros verificados de `version_id`: avance causal válido.
   - Si `version_id` es más antigua que `current_version_id` o pertenece a una rama divergente: rechaza con `VersionWarehouseObsoleta` (**código CLI `3`**) sin modificar datos.

---

## 4. Compuerta Post-Carga de Reconciliación de Contenido y Ventana 2023–2025

Antes de confirmar (`COMMIT`) la transacción, `verificar_reconciliacion_sql()` carga el lote esperado en una tabla temporal `ON COMMIT DROP` y comprueba en SQL:

1. **Conjunto de claves idéntico (`EXCEPT` en ambas direcciones = `0`):** garantiza que no falten claves de la versión ni queden claves sobrantes previas en `fact_indicador_financiero` (dado que `UPSERT` no elimina filas).
2. **Diferencia simétrica de `(clave, valor)` igual a `0`:** garantiza igualdad numérica exacta en `NUMERIC(18, 6)` para todas las celdas entre la versión publicada y el warehouse.
3. **Invariantes y dependencia de ventana temporal:**
   - `0` nulos y las 3 anclas históricas SBS (`Total Banca Múltiple`, `Consumo`, `Tasa Activa MN`: `2023-01 = 49.82`, `2024-01 = 57.45`, `2025-01 = 60.43`, tolerancia `0.05`).
   - **Nota sobre conteos fijos (`1,296` SBS y `108` BCRP = `1,404` totales):** estos valores dependen explícitamente de la **ventana histórica cerrada `2023-01` a `2025-12` (36 meses)** definida en el alcance actual del proyecto. Si en una iteración futura se habilitan meses `>= 2026-01`, estos conteos deberán calcularse en función de los periodos incluidos en el manifiesto publicado.

Cualquier desviación lanza `ValueError` dentro del bloque transaccional y provoca `ROLLBACK` total.

---

## 5. Clasificación de Errores PostgreSQL (`SQLSTATE`), Reintentos y Secretos

| Código CLI | Categoría | Ejemplos (`SQLSTATE` / origen) | Política de reintentos |
|---:|---|---|---|
| `0` | Éxito | `loaded`, `already-loaded`, `verified` | No aplica |
| `1` | Permanente / Compuerta | Auth fallida (`28P01`, `28000`), BD inexistente (`3D000`), violación de integridad (`23xxx`), reconciliación/anclas fallidas, `--expected-manifest-sha256` distinto, ancestro faltante, DSN ausente | **Sin reintentos** |
| `2` | Argumentos CLI | Error de sintaxis en `argparse` | **Sin reintentos** |
| `3` | Versión obsoleta / divergente | `VersionWarehouseObsoleta` | **Sin reintentos** |
| `5` | Transitorio de conexión/transporte/timeout | Conexión rechazada o caída (`08000`, `08001`, `08003`, `08004`, `08006`, `Connection refused`, `failed to resolve host`, `Name or service not known`, `Broken pipe`, `Connection reset`), servidor iniciando/apagándose (`57P01`, `57P02`, `57P03`), saturación/bloqueo/timeouts (`53300`, `40001`, `40P01`, `55P03`, `57014`, `25P03`) | **Único caso reintentable por el orquestador** |

**Política de reintentos, cancelación (`SIGTERM`) y salida JSON de error:**
- La CLI (`loader.py` y `db.py`) ejecuta exactamente **1 intento** por invocación; el orquestador externo (Airflow) es la única capa responsable de decidir si reintenta ante código `5` (sin capa de reintentos interna en la CLI).
- **Nota sobre errores DNS (`failed to resolve host` / `Name or service not known`):** en Docker Compose un servicio detenido elimina temporalmente su entrada DNS, por lo que estos mensajes se clasifican como `08001` transitorio (código `5`). Como consecuencia explícita, un hostname mal escrito también se reintentará antes de fallar (costo acotado: `2` reintentos en Airflow, `~60 s`).
- **Cancelación limpia (`SIGTERM`):** `loader.py` fija `client_connection_check_interval = '5s'` a nivel de sesión (`set_config(..., false)`, sin alterar `compose.yml` ni el servidor) e instala un handler mínimo de `SIGTERM` que llama a `conn.cancel()` (`CancelRequest` nativo) y cierra la conexión limpiamente (código `143`, `sqlstate: "57014"`). `AdaptadorCLI` envía `SIGTERM` al grupo de procesos, espera `5 s` de gracia y solo escala a `SIGKILL` si no termina.
- **Procedimiento ante código `3` tras otra carga:** si el Clear de `load_warehouse` de un `DagRun` antiguo falla con código `3` (`VersionWarehouseObsoleta` → `AirflowFailException`), significa que un `DagRun` posterior ya avanzó `etl_warehouse_estado`. Confirmar el estado vigente con `python -m src.warehouse.loader verify --json`, no forzar la recarga de la versión obsoleta y continuar desde la versión más reciente.
- En modo `--json`, ante error `stdout` permanece vacío (sin XCom) y `stderr` emite un JSON estructurado (`schema_version`, `operation`, `status: "error"`, `exit_code`, `transient`, `sqlstate`, `error`).
- **Protección de credenciales:** `src/warehouse/secretos.py` (módulo puro `stdlib`, reutilizado por `db.py` y `adaptador_cli.py`) redacta cualquier URI `postgresql://usuario:***@...`, pares `password=***` y el valor literal o URL-decoded de la contraseña extraída de `WAREHOUSE_DSN` / `PGPASSWORD` antes de escribir en `stderr`, `stdout`, JSON o excepciones.

---

## 6. Vistas Analíticas y Garantía Anti-Fan-Out (`src/warehouse/views.sql`)

Todas las vistas se despliegan con `CREATE OR REPLACE VIEW` (sin `DROP VIEW`) durante `inicializar_esquema()`:

| Vista | Grano | Filas (ventana 2023–2025) | Notas de diseño |
|---|---|---:|---|
| `vw_macro_mensual` | `(fecha_id)` | **36** | Pivotea las 3 series BCRP (`es_macro = TRUE`). Rezagos `*_lag1` y primeras diferencias `delta_*` calculados **por calendario exacto** (`(fecha - INTERVAL '1 month')::date`), nunca por `LAG()` ciego sobre filas del panel. |
| `vw_panel_bancario_mensual` | `(fecha_id, banco_id, tipo_credito_id)` | **432** | Pivotea los 3 indicadores SBS (`es_macro = FALSE`), conservando los 5 bancos MVP y `Total Banca Múltiple` (`es_agregado_sistema`). Reconciliación: `432 × 3 = 1,296` celdas no nulas (`+ 108` celdas macro = `1,404`). |
| `vw_panel_5_bancos_mensual` | `(fecha_id, banco_id, tipo_credito_id)` | **360** | Filtra `es_agregado_sistema = FALSE`: exclusivamente los 5 bancos individuales MVP (`BCP`, `BBVA`, `Interbank`, `Scotiabank`, `Mibanco`). |
| `vw_panel_bancario_macro_mensual` | `(fecha_id, banco_id, tipo_credito_id)` | **432** | `JOIN` estrictamente `N:1` entre `vw_panel_bancario_mensual` y `vw_macro_mensual` por `fecha_id` (**cero multiplicación de filas**). |
| `vw_panel_5_bancos_macro_mensual` | `(fecha_id, banco_id, tipo_credito_id)` | **360** | `JOIN` estrictamente `N:1` entre `vw_panel_5_bancos_mensual` y `vw_macro_mensual` por `fecha_id`. |

---

## 7. Consultas Analíticas de Solo Lectura (`src/warehouse/queries.py`) y Notas Metodológicas

Todas las consultas se ejecutan dentro de una transacción PostgreSQL explícitamente de solo lectura (`SET TRANSACTION READ ONLY`):

- **Q1 (`anclas_sistema` — Nivel 1):** consulta sobre `Total Banca Múltiple` / `Consumo` en `2023-01`, `2024-01` y `2025-01`. Distingue explícitamente las **3 anclas verificadas de Tasa Activa MN** (`49.82`, `57.45`, `60.43`) frente a los **valores del CSV aprobado** de Morosidad y Créditos Directos.
- **Q2 (`resumen_bancos_cartera` — Nivel 1):** resumen de 36 meses por `(banco_id, tipo_credito_id)` sobre `vw_panel_5_bancos_mensual` (`10` grupos, `360` observaciones; excluye `Total Banca Múltiple` y `Macro`).
- **Q3 (`brecha_vs_sistema` — Nivel 1):** brecha mensual en puntos porcentuales de cada uno de los 5 bancos MVP frente a `Total Banca Múltiple` (`360` filas en total; `10` por mes filtrado).
- **Q4 (`relacion_morosidad_macro` — Nivel 2):** correlaciones de Pearson (niveles y primeras diferencias por calendario, contemporáneas y rezago $t-1$) calculadas **agregadas por cartera** (`6` filas) e **intra-banco** (`30` filas) sobre `vw_panel_5_bancos_macro_mensual` (excluyendo `Total Banca Múltiple`), reportando el tamaño muestral `N` y **sin p-valores**.

### Advertencias metodológicas obligatorias
1. **Asimetría temporal de Tasa Activa MN:** El reporte SBS de tasas activas en moneda nacional corresponde a una **ventana móvil de 30 días** con corte a inicio de mes, mientras `Morosidad` (`B-2362`), `Créditos Directos` (`B-2334`) y las series BCRP reflejan cierre o promedio mensual calendario.
2. **Lenguaje de relación, no causalidad:** Q4 reporta únicamente asociación lineal observada; no implica causalidad.
3. **Alcance exploratorio de Q4:** Q4 opera sobre la **muestra completa 2023–2025** con fines descriptivos/exploratorios. **No se utiliza para seleccionar features, calibrar umbrales P75 ni entrenar modelos ML** (que respetan el split temporal *out-of-time* `<= 2024-12` / `>= 2025-01`).

---

## 8. Evidencia de Validación Punta a Punta en Docker Compose (03/12/2026)

Ejecutada sobre un proyecto aislado único (`-p historico-airflow-d8ee6c17e9`) en `ext4` externo al repositorio, sin tocar `dags/` ni `src/orquestacion/` y usando únicamente la CLI (`warehouse-init` y `warehouse-cli` bajo `profiles: [warehouse]`):

- **Imagen validada construida:** `historico-airflow:warehouse-24b`, ID `sha256:bfc82b36882b83b3c450dbc9d80026183f74693fabef1d198e6168ba4635d390` (`3,913,307,662` bytes lógicos); ambos `pip check`, `validate.py` golden master y `16/16` pruebas SDK Airflow (`0.157 s`) pasaron en el build.
- **Disco antes → después (`/` ext4 `/dev/nvme0n1p5`):** `18 GiB → 17 GiB` libres (`docker system df` imágenes: `23 / 9.86 GB → 24 / 10.55 GB`).
- **Aislamiento de red y credenciales:** `docker inspect` confirmó `{"5432/tcp":null}` en `postgres-warehouse` (cero puertos publicados al host); `WAREHOUSE_DSN` inyectado exclusivamente vía `secrets/warehouse-client.env` (`0600`) fuera del repositorio, nunca en argumentos `--dsn`.
- **Flujo comprobado:**
  1. `data-init` (`network_mode: none`): `init` + `verify initial` OK (`manifest_sha256: 62aea591...`).
  2. Publicación de `v1` (`v-78480bd2...`) y repetición `v2` (`v-e2f0232e...`, `publication_base = v1`).
  3. `warehouse-init`: `completo: true` (7 tablas, 5 vistas, `UNIQUE`, 5 FKs).
  4. `loader load` con `--version` y `--expected-manifest-sha256`: `v1` cargada (`1,404` hechos, `diferencia_simetrica_contenido: 0`), repetición de `v1` idempotente (`already-loaded`), avance a `v2` (`filas_actualizadas: 0`, `current_version_id: v2`) y rechazo con **código `3`** al intentar recargar `v1`.
  5. `queries --query all --json`: 3 anclas verificadas (`49.820000`, `57.450000`, `60.430000`), `10` filas Q2, `10` filas Q3 (`2025-12`), `6` filas por cartera y `30` intra-banco en Q4 (`incluye_p_valores: false`).
  6. Reinicio de `postgres-warehouse` y `loader verify --store /store/historico --version v2 --json`: `status: "verified"`, `1,404` hechos, `diferencia_simetrica_contenido: 0`.
- **Limpieza verificada:** antes de `down -v` se listaron contenedores y volúmenes del proyecto único (`historico-airflow-d8ee6c17e9-postgres-warehouse-1` y `historico-airflow-d8ee6c17e9_warehouse-data`). Tras `down -v` del proyecto único, `diff -u` confirmó que los `66` contenedores y `18` volúmenes preexistentes del host quedaron intactos. Comandos y salidas completas conservados fuera de Git en `../warehouse-e2e-24b-VIryDF/`.
