# 0043 — Bronze escribe la partición de cada día aunque esté vacía, y Silver(D) la exige

**Estado:** Aceptada — supera parcialmente a la
[0015](0015-bronze-escritura-atomica-por-archivo.md) (día sin datos: ya no se
borra la partición) y a la [0017](0017-silver-reconstruccion-completa-a-la-fecha.md)
(qué cuenta como "Bronze no ingerido"; la reconstrucción completa sigue vigente)
**Fecha:** 2026-12-06

## Contexto

El replay completo de la Fase 5 en Airflow (criterio 9) falló en su primera
corrida: `silver(2016-09-04)` terminó con código 3 por
`Bronze no tiene particiones de 'order_reviews'`. La primera review de
Olist es del 2016-10-02, así que bajo el calendario diario fallaban los
primeros 28 días.

Chocaban dos reglas que por separado eran correctas:

- **ADR 0015:** un día sin datos no genera partición. Si existía una, se
  borra.
- **ADR 0017 (y `silver/read.py`):** una tabla de eventos sin *ninguna*
  partición es un error, porque significa "Bronze no se ingirió", no "vacía".

En la Fase 3, Silver se probó después de un `bronze-replay` de todo el
rango: las particiones de octubre ya existían y la comprobación pasaba. Con
Airflow, Bronze(D) solo llega hasta D. La propia ADR 0017 dejaba anotado
que Silver no distingue "día sin datos" de "día no ingerido" y delegaba esa
garantía en la dependencia entre tareas de Airflow. El replay muestra que
esa garantía no alcanza para el primer tramo del calendario.

Los tests no lo detectaron porque todos los fixtures ingieren el rango
completo antes de construir Silver, y en el fixture de Airflow todas las
tablas tienen filas desde el primer día.

## Decisión

- **Bronze:** `write_partition` escribe siempre la partición
  `<tabla>/dia_simulado=D/part-0.parquet`, también con cero filas. El
  archivo vacío conserva el esquema del batch (las columnas de la fuente,
  como texto, y las de linaje). Reprocesar un día que se quedó sin filas
  reemplaza la partición por una vacía en lugar de borrarla.
- **Silver:** `read_event_table(D)` exige que exista la partición D de cada
  tabla de eventos. Si falta, el error es "Bronze(D) no corrió"
  (`StorageError`, código 3 en Airflow, sin reintento). Las particiones
  vacías se leen como cualquier otra y no aportan filas.
- `TableResult.action == "empty"` sigue significando "el día no tuvo filas";
  ahora implica que se escribió la partición vacía.

## Alternativas consideradas

- **Silver tolera la ausencia:** una tabla sin particiones se lee como
  vacía, con el esquema del contrato de Bronze. Es el cambio más chico,
  pero pierde la detección de "tabla nunca ingerida" y obliga a mantener en
  código un esquema de Bronze que hoy no existe (Bronze es *schema-on-read*,
  ADR 0011).
- **Marcador de ingesta por día** (`_ingested/dia=D`): Bronze lo escribe al
  terminar el día y Silver lo exige. Detecta "Bronze no corrió", pero agrega
  un artefacto nuevo al layout y también necesita el esquema en código para
  las tablas sin particiones.

## Por qué

La partición vacía hace explícito en los datos lo que antes se deducía de
su ausencia: "Bronze(D) corrió y no hubo filas" queda distinto de "Bronze(D)
no corrió". Con eso, Silver(D) puede comprobar lo que realmente necesita,
que Bronze llegó hasta D, en vez de algo más débil (que la tabla tenga
alguna partición, de cualquier día). Esto cierra un hueco que existía
también antes de Airflow: si Bronze(D) no corría, Silver(D) se construía en
silencio con los datos hasta D-1. El esquema viaja en el propio archivo, así
que no hace falta definirlo en código.

## Consecuencias

- Bronze completo pasa de 2,581 a 3,101 archivos (774 días × 4 tablas de
  eventos más 5 snapshots). Los archivos vacíos pesan unos pocos KB.
- Un Bronze escrito antes de esta ADR no tiene particiones vacías:
  Silver(D) falla en cualquier día en que alguna tabla no tuvo filas. Hay
  que regenerarlo con `bronze-replay` (ADR 0010: todo se regenera).
- `silver-build --dia D` con un D fuera del rango ingerido en Bronze es un
  error, cuando antes daba un Silver vacío o con datos de días anteriores.
  El fixture de integración ingiere un día antes y dos después del rango de
  la fuente para que los tests de propiedades sigan recorriendo esos días.
- Tests: `test_day_by_day_with_bronze_only_up_to_the_day` corre Bronze(D) y
  enseguida Silver(D) día por día, como el calendario de Airflow, y falla
  sin este cambio con el mismo error del replay. Los unitarios de
  `bronze/storage`, `bronze/ingest` y `silver/read` cubren la partición
  vacía, su esquema y la partición faltante.
