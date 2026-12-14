# 0044 — Bronze valida sus fuentes al cargarlas: una fuente inválida es un fallo determinista

**Estado:** Aceptada
**Fecha:** 2026-12-11

## Contexto

El contrato de la ADR 0041 depende de que cada fallo de datos o de
configuración llegue como una excepción conocida
(`DETERMINISTIC_ERRORS`). Así la task sale con código 3 y Airflow no la
reintenta. Cualquier otra excepción sale con código 1 y se reintenta.

En la auditoría de casos borde de la Fase 6 apareció un hueco en la
entrada del pipeline. `load_sources` lee cada CSV con `pl.read_csv` y no
comprueba nada más, así que un problema en la fuente llega como una
excepción de Python o de Polars que no está en la lista:

| Fuente | Excepción hoy | Código |
| --- | --- | --- |
| CSV inexistente | `FileNotFoundError` | 1 |
| CSV sin encabezado (vacío) | `NoDataError` de Polars | 1 |
| Falta una columna que Bronze usa (p. ej. `order_purchase_timestamp`) | `ColumnNotFoundError` de Polars (comprobado el 2026-12-11) | 1 |
| Una columna se llama como una de linaje (p. ej. `ingested_at`) | `ValueError` de `add_lineage` | 1 |

Con `retries: 2` y `retry_delay_minutes: 5`, cada uno de estos casos se
reintenta dos veces: la alerta llega unos 10 minutos tarde y los tres
intentos fallan igual. Ningún test lo veía porque ninguno le quita
columnas o archivos a la fuente.

Bronze es *schema-on-read* (ADR 0011): guarda todas las columnas como
texto y deja el contrato de columnas y tipos a Silver, que ya falla
(código 3) si falta una columna del contrato. Aun así, para rutear, Bronze
necesita algunas columnas desde el primer momento.

## Decisión

- **`load_sources` valida cada CSV** antes de rutear nada y reúne en un
  solo error todos los problemas de todas las tablas, al estilo del
  reporte de Silver (ADR 0023):
  - el archivo existe y se puede leer como CSV con encabezado;
  - trae las columnas que Bronze usa para rutear;
  - ninguna columna se llama como una de linaje (`LINEAGE_COLUMNS`).
- **Columnas requeridas por tabla**, en `medallion/bronze/tables.py`, junto
  al catálogo:

  | Tabla | Columnas que Bronze usa |
  | --- | --- |
  | `orders` | `order_id` y las cuatro anclas de `ORDER_EVENT_ANCHORS` |
  | `order_items`, `order_payments` | `order_id` |
  | `order_reviews` | `review_creation_date` |
  | Tablas de referencia | ninguna: snapshot completo |

- **Un error nuevo de Bronze** (`SourceError`) para estos casos. Se agrega a
  `DETERMINISTIC_ERRORS` en `medallion/orchestration.py`, así que la task
  sale con código 3 y no se reintenta. En `bronze-replay` escapa con su
  traza, como los demás errores de Bronze, pero con un mensaje que nombra
  la tabla y la columna.
- **Las columnas extra se aceptan:** Bronze las guarda como texto, igual
  que las demás. Silver toma solo las columnas de su contrato.
- **Las columnas del contrato que Bronze no usa no se validan aquí:** sigue
  haciéndolo Silver.
- Las comprobaciones que ya existen en `add_lineage` y en el hash se
  quedan como protección contra errores de programación.

## Alternativas consideradas

- **Dejarlo como está:** el pipeline igual termina fallando. Pero se
  reintenta un error que nunca se va a corregir solo, la alerta llega
  tarde y el contrato 0/3 de la ADR 0041 deja de cumplir lo que promete en
  la entrada del pipeline.
- **Rechazar también las columnas extra:** detecta cualquier cambio de
  esquema en la fuente, pero contradice el *schema-on-read* de la ADR 0011.
  Además frenaría el pipeline por una columna que nadie usa y obligaría a
  mantener en Bronze la lista completa de columnas de cada fuente, que hoy
  solo existe en el contrato de Silver.
- **Validar en Bronze todas las columnas del contrato:** detecta antes la
  columna faltante, pero duplica el contrato de Silver en dos lugares que se
  pueden desfasar, y Silver ya la detecta con código 3.

## Por qué

Una fuente inválida no se corrige sola: si reintentar da el mismo error, el
fallo es determinista por definición, y el contrato de la ADR 0041 tiene
que reconocerlo como tal. Validar en la entrada, con un error propio,
convierte excepciones de librería (de Polars, del sistema de archivos) en
un mensaje del pipeline que dice qué tabla y qué columna fallaron. Validar
solo lo que Bronze usa mantiene el reparto de la ADR 0011: Bronze necesita
poder ubicar las filas en el tiempo, y lo demás es contrato de Silver.

## Consecuencias

- Una fuente inválida detiene el calendario de inmediato y con un mensaje
  claro, sin reintentos ni 10 minutos de espera.
- Una columna nueva en un CSV fuente pasa por Bronze en silencio. Solo se
  nota si alguien la busca en Bronze: Silver la ignora. Es aceptable porque
  Bronze guarda la fuente tal cual.
- La lista de columnas requeridas tiene que seguir al código de ruteo: si
  una regla nueva de `routing.py` usa otra columna, hay que agregarla en
  `tables.py`.
- `DETERMINISTIC_ERRORS` crece a seis excepciones.
- Tests (criterio 1 de la Fase 6):
  - unitarios de `bronze/ingest` para cada caso: archivo inexistente, CSV
    sin encabezado, columna requerida faltante y columna de linaje, más un
    CSV con columnas extra que llegan intactas a Bronze;
  - uno de `test_orchestration` que comprueba el código 3 de punta a punta.
