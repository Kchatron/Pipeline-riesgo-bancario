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
2. **Bloqueo transaccional y lectura del puntero:**
   - Dentro de `with conn.transaction():`, el cargador adquiere primero `pg_advisory_xact_lock(hashtext('riesgo_bancario.warehouse.load'))` y **recién después** lee `etl_warehouse_estado` (`FOR UPDATE`). Dos cargas simultáneas quedan serializadas sin condiciones de carrera.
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
| `5` | Transitorio de conexión/transporte | Conexión rechazada o caída (`08000`, `08001`, `08003`, `08004`, `08006`, `Connection refused`), servidor iniciando/apagándose (`57P01`, `57P02`, `57P03`), saturación/bloqueo temporal (`53300`, `40001`, `40P01`, `55P03`) | **Único caso reintentable** (`ejecutar_con_reintentos`) |

**Protección de credenciales:** `sanitizar_secreto()` redacta cualquier URI `postgresql://usuario:***@...`, pares `password=***` y el valor literal o URL-decoded de la contraseña extraída de `WAREHOUSE_DSN` / `PGPASSWORD` antes de escribir en `stderr`, `stdout`, JSON o excepciones.
