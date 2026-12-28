# Plan por Fases — Pipeline de Data Engineering E-commerce (Portafolio, Proyecto 3)

> Documento vivo. Se actualiza al cierre de cada fase con lo realmente decidido
> (no solo lo planeado). Si una decisión cambia a mitad de camino, se registra
> aquí el motivo — eso también es parte de lo que un evaluador técnico quiere ver.
>
> Las convenciones de trabajo del repo (git, tooling, tests) están en
> `CLAUDE.md` en la raíz del proyecto — léelo antes de retomar cualquier fase.

## Cómo vamos a trabajar

Por cada fase: primero diseño y discusión (yo explico el concepto y las
alternativas, decidimos juntos), después código. No se escribe código de una
fase hasta que el diseño de esa fase esté cerrado. Al final de cada fase hay
una revisión conjunta antes de avanzar a la siguiente — un "code review"
pedagógico, no solo un checklist técnico.

## Principios rectores (aplican a todas las fases)

1. **Diseño antes que código.** Los esquemas y contratos de datos se definen
   en un documento antes de escribir la primera línea de transformación.
2. **Lógica de transformación desacoplada de Airflow.** Bronze/Silver se
   implementan como funciones Python puras con Polars (reciben datos,
   devuelven datos), testeables con pytest sin levantar Airflow; Gold se
   implementa como un proyecto dbt sobre DuckDB (ADR 0007). Airflow solo
   orquesta — los `@task` son envoltorios delgados que lanzan, en un venv
   aparte del de Airflow, un punto de entrada de `src/` que llama a esas
   funciones o a `gold-build`, que envuelve `dbt build` (ADR 0027, 0041).
   Esto es estándar en la industria
   porque permite testear la lógica de negocio en segundos, no en minutos
   con un scheduler corriendo.
3. **Fail-fast real.** Ninguna capa avanza a la siguiente si la validación
   falla. Sin "seguir con warnings".
4. **Idempotencia.** Reprocesar una fecha ya procesada no duplica ni corrompe.
5. **Config externalizada.** Nada de rutas o parámetros hardcodeados; todo en
   YAML/`.env`.
6. **Decisiones documentadas.** Cada decisión de diseño no trivial se
   registra como una ADR independiente en `docs/decisions/` (una por
   archivo, numeración secuencial). Ver índice al final de este documento.

## Fases

### Fase 0 — Fundamentos y entorno de trabajo

**Objetivo pedagógico:** entender la anatomía de un proyecto de datos
productivo (vs. un notebook) y las diferencias clave entre Polars y pandas
(lazy evaluation, query plan, `collect()`).

**Entregables:**

- Estructura definitiva de carpetas (`src/`, `dags/`, `config/`, `tests/`, `docs/`).
- `pyproject.toml` con `uv`, dependencias base (polars, pandera, duckdb, pytest).
- Dataset Olist descargado y explorado (script/notebook exploratorio — **no**
  forma parte del pipeline final, es solo para entender las tablas y sus
  relaciones).
- Esqueleto de `docker-compose.yml` (Airflow webserver + scheduler + su
  metastore Postgres).

**Criterio de "hecho":** `docker compose up` levanta el Airflow UI, y puedes
explicar en tus palabras el modelo relacional de Olist (qué tabla es el
grano de un pedido, cómo se conectan pagos/reviews/items).

---

### Fase 1 — Diseño de datos y contratos (sin código de pipeline)

**Objetivo:** definir el "contrato" de cada capa antes de tocar código de
transformación. Esta es la fase más importante para demostrar pensamiento de
arquitecto, no solo capacidad de escribir código.

**Entregables:**

- `docs/schemas.md`: columnas, tipos, PK/FK de bronze/silver/gold.
- Estrategia de replay cronológico definida por escrito (qué timestamp de
  Olist determina el "día de llegada simulada", y qué pasa cuando un pedido
  cambia de estado en un día distinto al de su ingesta inicial).
- Reglas de calidad no negociables por transición de capa (lista explícita
  de qué dispara fail-fast).
- Diseño del SCD2 simplificado para el historial de estados de pedido.
- Diagrama ER del modelo Gold (star schema).

**Criterio de "hecho":** documento de diseño revisado por ambos, sin
ambigüedades, antes de escribir una función de transformación.

---

### Fase 2 — Capa Bronze: ingesta y simulación de llegada incremental

**Entregables:** módulo Python puro que, dada una "fecha simulada", ingesta
el subconjunto correspondiente de Olist a bronze, particionado por fecha,
con metadata de linaje (`ingested_at`, `source_file`, `batch_hash`).

**Aprendizaje:** particionado de datos, metadata de linaje, diseño idempotente.

**Criterio de "hecho":** correr el proceso para 3 fechas simuladas distintas
hace crecer bronze incrementalmente sin duplicar ni corromper datos previos;
reprocesar una fecha ya corrida da el mismo resultado (idempotencia probada,
no solo asumida).

---

### Fase 3 — Validación y capa Silver

**Entregables:** esquemas Pandera (bronze→silver), limpieza y normalización,
implementación real del SCD2 de estados de pedido, fail-fast real
(excepción controlada que detiene el DAG).

**Aprendizaje:** validación declarativa de datos, SCD2 en la práctica (no
solo en teoría).

**Diseño cerrado (2026-09-25):** Silver se reconstruye completo "a la fecha
D" (ADR 0017) y enmascara los eventos que todavía no ocurrieron (0018); el
SCD2 se ordena por etapa con `valid_from` que nunca retrocede (0019); las
reviews que llegan antes que su pedido esperan hasta 120 días (0020); el
contrato se ajustó con datos medidos (0021: PK de reviews, cuotas `>= 0`,
códigos postales como texto); montos en `Decimal(18,2)` (0022); todas las
fallas en una `SilverValidationError` (0023); un archivo por tabla con
manifiesto al final (0024); coordenadas fuera de Brasil descartadas antes
de promediar (0025). Contratos completos en `docs/schemas.md`,
secciones 3 a 5.

**Criterio de "hecho":** propiedades probadas, no asumidas:

1. `silver_build(D)` produce todas las tablas validadas con Pandera para
   cualquier D, y no escribe nada si algo falla.
2. Idempotencia: correr D dos veces da un contenido idéntico.
3. Sin datos del futuro: para varios D, Silver(D) no contiene ningún
   evento ni timestamp posterior a D.
4. Coherencia en el tiempo: si D1 < D2, el historial SCD2 de D1 es el
   comienzo del de D2 (solo cambia la fila vigente y se cierran sus
   `valid_to`).
5. Fail-fast probado: cada tipo de regla dispara `SilverValidationError`
   con un reporte correcto.
6. Reviews adelantadas: una pendiente aparece cuando llega su pedido, y
   una vencida frena el pipeline.
7. Corrida real conciliada: Silver del último día coincide con la fuente
   (99,441 pedidos, 112,650 items, 103,886 pagos, 99,224 reviews, 0
   pendientes), con el tiempo de corrida medido.
8. ruff, mypy, pre-commit y CI en verde; ADRs escritos; `schemas.md`
   actualizado; apuntes de la fase.

Diferido a la Fase 5: persistir el reporte de validación en JSON (ADR
0023).

**Cerrada (2026-09-25):** los 8 puntos se cumplieron. Corrida real en
`docs/schemas.md`, sección 3 ("Corrida real verificada").

---

### Fase 4 — Capa Gold: modelado dimensional

**Entregables:** proyecto dbt Core + `dbt-duckdb` (ADR 0007) que construye
`fct_pedidos`, `fct_pagos`, `dim_cliente`, `dim_producto`, `dim_vendedor`,
`dim_tiempo`, `dim_estado_pedido` en DuckDB leyendo Silver (Parquet) como
*sources*; validación silver→gold como tests de dbt (reglas de la sección 4
de `docs/schemas.md`).

> Cambio respecto del plan original (2026-09-23): la validación silver→gold
> era con Pandera y Gold se construía con Polars. Se pasó a dbt para cubrir
> el modelado dimensional con la herramienta estándar de la industria — ver
> ADR 0007.

**Aprendizaje:** construcción de star schema real, dbt (modelos, `ref()`,
sources, tests, docs y linaje), estrategias de materialización y carga
(tabla completa vs. incremental/merge) en DuckDB.

**Diseño cerrado (2026-09-28):**

- **Proyecto dbt:** vive en `dbt/`, con capas staging → intermediate →
  marts y dbt en un grupo de dependencias `gold` (ADR 0026).
- **Ejecución:** dbt se corre solo a través de `gold-build --dia D` y
  `gold-dbt`, que toman las rutas de `pipeline.yaml` y las pasan como
  variables de entorno sin valor por defecto. `gold-build` además verifica
  el manifiesto de Silver. Esta decisión supera parcialmente a la ADR 0007
  (ADR 0027).
- **Publicación:** Gold se construye sobre una copia y se publica
  reemplazando el archivo, con la tabla `_gold_build` y una guarda contra
  ir hacia atrás (ADR 0028).
- **Materialización:** dimensiones completas y hechos incrementales con
  marca de agua `_visible_desde` (ADR 0029).
- **Modelado:**
  - `dim_cliente` es SCD2 de persona, con `cliente_sk` como hash (ADR
    0030).
  - Estado del pedido combinado, con 6 estados (ADR 0031).
  - Calendario fijo 2016–2020 con feriados (ADR 0032).
  - `fct_pedidos` es un accumulating snapshot (ADR 0033).
  - `fct_reviews` con una tabla puente a los pedidos (ADR 0034).
  - Coordenadas como atributos (ADR 0035).
- **Tests:** `dbt_utils`, contratos en los marts, unit tests de dbt y un
  fixture propio de Gold (ADR 0036).

Contrato completo en `docs/schemas.md`, sección 6.

**Criterio de "hecho":** propiedades probadas, no asumidas:

1. **Construcción:** `gold-build --dia D` corre `dbt build` y deja Gold en
   D con todos los tests en verde, para varios D (inicio, medio y último
   día del rango).
2. **Guardas previas:** si falta el manifiesto de Silver, si su `as_of` no
   es D, si Gold está en un día posterior a D sin `--full-refresh`, o si la
   ruta de Gold no es local, el comando falla **sin tocar Gold**.
3. **Atomicidad:** con un test que falla a propósito, Gold queda idéntico
   al anterior (mismo contenido y misma `_gold_build`) y no quedan
   temporales.
4. **Idempotencia:** correr D dos veces da el mismo contenido, salvo
   `built_at`.
5. **Equivalencia:** incremental día a día == full refresh en el mismo D,
   en todas las tablas. Se prueba con el fixture de Gold recorriendo cada
   día en la CI, y con una ventana real de unos 30 días, documentada.
   Prueba también la estabilidad de `cliente_sk`.
6. **Sin datos del futuro:** Gold(D) no tiene ninguna fecha de evento
   posterior a D. Excepción explícita: las fechas que son promesas
   (entrega estimada, límite de envío).
7. **Reglas Silver→Gold y del modelado, como tests de dbt** (sección 4 de
   `docs/schemas.md`):
   - FKs de todos los hechos, incluidas las fechas role-playing.
   - Grano único.
   - Medidas en rango.
   - Rangos SCD2 sin solape y una versión vigente por persona.
   - Cada hecho apunta a la versión vigente a su fecha.
   - Solo los 6 estados.
8. **Fail-fast probado:** por cada tipo de regla (FK, grano, rango), un
   Silver corrompido a propósito en el fixture hace fallar `gold-build`.
9. **Contratos y unit tests:** marts con contrato aplicado; un unit test
   con nombre por cada caso de las ADRs 0030 y 0031.
10. **Corrida real conciliada:**
    - Conteos iguales a Silver (112,650 líneas, 103,886 pagos, 98,410
      reviews y 99,224 filas en el puente).
    - Sumas de `price`, `freight_value` y `payment_value` idénticas a
      Silver.
    - Los KPIs medidos en el diseño se reproducen (12.56 días promedio
      por pedido, 6.8% de entregas tardías por día calendario —8.1% con
      timestamps antes de la ADR 0039—, score promedio de 4.0888).
    - Tiempo de full refresh, tiempo por día incremental y tamaño del
      `.duckdb`, medidos.
11. **Cierre:**
    - ruff, mypy, pre-commit y CI en verde (la CI con `dbt deps` y los
      tests de Gold).
    - `gold-dbt docs generate` sin errores, con cada modelo y columna de
      los marts documentados.
    - ADRs escritas, `schemas.md` actualizado, README y apuntes de la
      fase.

**Cerrada (2026-11-15):** los 11 puntos se cumplieron. El fixture de
Gold (`tests/integration/gold/`) recorre 12 días con incremental y full
refresh en cada uno, y la ventana real compara ambos sobre Olist completo
(`scripts/gold_ventana_real.py`). Corrida real y ventana en
`docs/schemas.md`, sección 6 ("Corrida real verificada").

Lo que encontraron las pruebas con dbt real, que los tests con un dbt
simulado no podían ver:

- **dbt en el mismo proceso:** dbt-duckdb deja `warehouse.duckdb` abierto
  después de `dbtRunner`, y un segundo `gold_build` en el mismo proceso no
  podía abrirlo. dbt pasó a correr en un proceso hijo (ADR 0037).
- **Marca de agua sobre una tabla vacía:** si un hecho incremental quedaba
  vacío el primer día (una review que espera a su pedido), `max()` daba
  `NULL`, `x > NULL` nunca es verdadero, y el hecho no volvía a cargar nada.
  Se corrigió con la macro `marca_de_agua()` (`coalesce` a una fecha
  mínima), que implementa la ADR 0029 sin cambiar la decisión.

La CI pasó de ~20 s a ~6.5 min: cada `gold_build` del fixture corre dbt.

---

### Fase 5 — Orquestación completa con Airflow

**Entregables:** DAG(s) que envuelven las funciones puras de las fases 2–3
y el `dbt build` de la fase 4 como tasks, dependencias entre capas,
política de reintentos, manejo de fallos (y sensores si el diseño de Fase 1
los justifica). Puntos a resolver: aislar las dependencias de dbt de las de
Airflow, y serializar las escrituras a `warehouse.duckdb` (un solo escritor
— ADR 0005, 0007).

**Aprendizaje:** Airflow real — operators, dependencias entre tasks, retries,
backfill. Si seguimos el principio de desacoplar lógica (ver principio #2),
esta fase es "conectar", no "reescribir".

**Diseño cerrado (2026-11-25):**

- **Calendario:** un DAG `medallion_diario`, `bronze(D) → silver(D) →
  gold(D)`, `@daily` con `catchup` entre `orchestration.start_date` y
  `end_date` de `pipeline.yaml`. Volver a correr un día pasado rebobina y
  vuelve a avanzar (*Clear + Future*), con full refresh automático de Gold
  cuando D no es posterior a su `as_of` (ADR 0040).
- **Orden y un solo escritor:** `max_active_runs=1`, `depends_on_past` y
  `wait_for_downstream`. Un fallo detiene el calendario. Con Airflow
  activo, Airflow es el único escritor de su `storage.root` (ADR 0040).
- **Aislamiento:** imagen propia con el pipeline en un venv aparte,
  instalado con `uv sync --locked`. Las tasks lanzan un punto de entrada
  de `src/` y el DAG no importa `medallion` (ADR 0041).
- **Fallos:** contrato por código de salida, 0 éxito, 3 determinista (sin
  reintento) y cualquier otro con reintentos. `retries` y
  `retry_delay_minutes` en `pipeline.yaml` (ADR 0041).
- **Sensores y alertas:** sin sensores. Correo por SMTP al fallar
  definitivamente, activado por despliegue con un flag más secretos en
  `.env` (ADR 0042).

**Criterio de "hecho":** propiedades probadas, no asumidas:

1. **Imagen:** imagen propia con el pipeline en un venv instalado con `uv
   sync --locked`, separado del entorno de Airflow; el compose la usa.
2. **DAG:** `medallion_diario` con `@daily`, `catchup`, `bronze → silver
   → gold`, `max_active_runs=1`, `depends_on_past` y `wait_for_downstream`.
3. **Contrato de fallos:** códigos 0/3/otro, con `AirflowFailException`
   para el 3. Reintentos, fechas y alertas en `pipeline.yaml`, sin valores
   por defecto, y fechas verificadas contra `source_day_range()`.
4. **Full refresh automático** de Gold cuando D no es posterior a su
   `as_of`, probado con pytest sin Airflow.
5. **Cada corrida deja el pipeline en su día:** después de cada corrida D
   de un rango, Silver y Gold tienen `as_of = D`.
6. **Fallos probados:** un fallo determinista no se reintenta y detiene
   los días siguientes; uno transitorio sí se reintenta.
7. **Rebobinar:** *Clear + Future* de un día pasado deja Gold igual que
   una corrida limpia hasta el mismo día.
8. **Alertas:** con las alertas activas, un fallo definitivo envía un
   correo (probado con un SMTP simulado). Con las alertas activas y un
   secreto faltante, el DAG no carga. Desactivadas, no se envía nada.
9. **Replay completo** de Olist con catchup, registrado en `docs/`
   (duración y resultado).
10. **Cierre:** CI en verde, incluido un job dentro de la imagen
    (`DagBag` y `airflow dags test`). ADRs, `plan-fases.md`, `.env.example`
    y README actualizados.

**Cerrada (2026-12-07):** los 10 puntos se cumplieron, revisados en
conjunto. Se aceptaron dos matices. Uno: el criterio 10 se cumple con
`airflow dags backfill` en lugar de `airflow dags test` (motivo abajo). Dos:
"desactivadas, no se envía nada" (criterio 8) se prueba por construcción.
Con las alertas apagadas el DAG no asocia `on_failure_callback`, lo que
`check_dag.py` verifica en la imagen, y sin callback no hay código que
envíe un correo. Ningún escenario observa el SMTP simulado con las alertas
apagadas: costaría un escenario más en el job `airflow` para ver lo mismo.
Los criterios 5 a 8
se prueban en Airflow real dentro de la imagen (`tests/airflow/`, job
`airflow` de la CI) con el fixture de Gold. En lugar de `airflow dags test`
(criterio 10), el job usa `DagBag` y `airflow dags backfill`: a diferencia
de `dags test`, respeta `depends_on_past` y el orden entre días, que es lo
que los escenarios prueban.

**Replay completo en Airflow (criterio 9):** catchup de los 774 días de
Olist con `docker-compose.replay.yml` (raíz aparte en `data-airflow/`,
`data/raw` de solo lectura), en Docker Desktop sobre Windows, el
2026-12-06:

- 774 corridas en `success`, de 2016-09-04 a 2018-10-17, sin un solo
  reintento (2,322 intentos = 774 × 3 tasks).
- 6 h 09 min de punta a punta: 27.7 s por corrida en promedio, que crecen
  con Gold de 18 s (primeros 100 días) a 34 s (últimos 100). La más lenta,
  94 s (2018-04-17).
- Silver y Gold terminan con `as_of = 2018-10-17`, y Gold es idéntico, tabla
  por tabla y fila por fila (`compare_warehouses`), al `data/gold` de
  referencia construido con full refresh.
- Bronze: 3,101 archivos (73 MB), con las particiones vacías de la ADR
  0043; Silver, 31 MB; Gold, 57 MB.

Lo que encontró el replay, que los escenarios con el fixture no podían ver:

- **Particiones vacías:** el primer intento falló en `silver(2016-09-04)`.
  `order_reviews` no tiene filas hasta el 2016-10-02, Bronze no escribía
  particiones vacías, y Silver tomaba "ninguna partición" por "Bronze no
  ingerido". En la Fase 3 no se vio porque Silver se probó después de
  ingerir todo el rango, y el fixture de Airflow tiene todas las tablas
  desde el primer día. Bronze escribe ahora la partición de cada día aunque
  esté vacía y Silver(D) exige la de D (ADR 0043); un test nuevo corre
  Bronze(D) y Silver(D) día por día con Bronze solo hasta D.

---

### Fase 6 — Testing automatizado

**Entregables:** suite pytest para la lógica de bronze/silver/gold, con
casos borde explícitos: batch vacío, duplicados, columnas faltantes, tipos
inválidos, disparo de fail-fast.

**Aprendizaje:** testing de pipelines de datos con fixtures pequeños
(DataFrames Polars sintéticos), no "que corra sin error".

**Punto de partida (auditoría del 2026-12-11):** las fases 2 a 5 ya
dejaron unos 216 tests, y casi todos los casos borde del entregable tienen
el suyo. Cruzando caso por capa aparecieron dos huecos. El primero es
real: si un CSV fuente no existe o le falta una columna que Bronze usa,
Polars lanza `FileNotFoundError` o `ColumnNotFoundError`. Ninguna de las
dos está en `DETERMINISTIC_ERRORS`, así que la task sale con código 1 y
Airflow la reintenta como si fuera transitoria: dos reintentos y diez
minutos de retraso en la alerta, para un error de datos (ADR 0041). Lo
mismo pasa con un CSV sin encabezado o con una columna que choca con las
de linaje. El segundo hueco es de forma: el hecho vacío en Gold (el bug de la marca de
agua de la Fase 4) solo está cubierto de manera implícita por el fixture,
sin un test con nombre propio.

**Diseño cerrado (2026-12-11):**

- **Fuentes de Bronze validadas al cargarlas:** `load_sources` comprueba
  cada CSV antes de rutear nada:
  - que exista y se pueda leer como CSV con encabezado;
  - que traiga las columnas que Bronze usa (por tabla, en `tables.py`):
    `order_id` y las anclas en `orders`, `order_id` en las hijas y
    `review_creation_date` en `order_reviews`;
  - que ninguna columna se llame como una de linaje.

  Si algo falla, lanza un error nuevo de Bronze que entra en
  `DETERMINISTIC_ERRORS`, y la task sale con código 3. Las **columnas
  extra se aceptan** y llegan a Bronze sin tocar: Bronze es schema-on-read
  (ADR 0011). Las columnas del contrato que Bronze no usa las valida Silver,
  que ya falla si falta alguna (ADR 0044).
- **Matriz de casos borde en `docs/testing.md`:** casos (batch vacío,
  duplicados, columnas faltantes, tipos inválidos, disparo de fail-fast)
  por capa (Bronze, Silver, Gold y orquestación). Cada celda enlaza al test
  que lo prueba, o explica por qué el caso no aplica en esa capa.
- **Tests explícitos para los huecos:** fuente inexistente, ilegible,
  sin una columna requerida y con una columna de linaje, cada una con
  código 3 de punta a punta; columnas extra que llegan intactas; un hecho
  vacío en Gold que no bloquea las cargas incrementales siguientes.
- **Cobertura con `pytest-cov`, sin umbral:** la CI la reporta (líneas sin
  cubrir incluidas) para encontrar código sin probar. No hay mínimo: un
  umbral invita a escribir tests de relleno, que es lo contrario del
  aprendizaje de esta fase.

**Criterio de "hecho":** propiedades probadas, no asumidas:

1. **Fuentes inválidas:** archivo inexistente, CSV ilegible o sin
   encabezado, columna requerida faltante y columna de linaje terminan en el
   error nuevo de Bronze y en código 3 de `medallion.orchestration`. Cada caso
   tiene su test, y un CSV con columnas extra se ingiere con esas columnas
   intactas.
2. **Hecho vacío en Gold:** un test con nombre propio muestra que una carga
   incremental sobre un hecho sin filas no bloquea las siguientes y da lo
   mismo que el full refresh.
3. **Matriz:** `docs/testing.md` cubre los cinco casos por capa, y un test
   verifica que cada test que la matriz cita existe en la suite, para que la
   tabla no se desactualice en silencio.
4. **Cobertura:** la CI reporta la cobertura de `src/` y `dags/`; la cifra
   de cierre y las zonas sin cubrir que se aceptan, con su motivo, quedan
   registradas aquí.
5. **Cierre:** CI en verde, ADR, `plan-fases.md`, README (estado y
   sección de tests) y CLAUDE.md actualizados.

**Avance al 2026-12-11** (rama `feat/fase-6-testing`, mergeada después en
el PR #16):

- Hechos: criterio 1 (ADR 0044, `SourceError`, código 3 probado de punta a
  punta con los CSV reales), criterio 2 (test del hecho vacío, visto en rojo
  con la macro `marca_de_agua` rota) y criterio 3 (`docs/testing.md` y
  `tests/docs/`, visto en rojo con una cita rota). README y CLAUDE.md ya
  tienen la cobertura y la matriz; el estado de la fase sigue en "Siguiente"
  hasta la revisión conjunta.
- Suite completa: 337 tests en verde y 4 omitidos (los de Airflow).
- Cobertura medida (criterio 4): **92 %** con ramas (994 sentencias, 194
  ramas; 23 de 32 archivos al 100 %). Las zonas sin cubrir, en tres grupos:
  1. **Aceptables** (falta registrarlas como tales): `dags/medallion_diario.py`
     al 0 % (importa Airflow; lo cubren `check_dag.py` y el job `airflow`),
     los `if __name__ == "__main__"`, la salida por pantalla de `gold-build`,
     `gold-dbt` y `feriados`, y guardas contra errores de programación
     (`bronze/ingest.py:110`, `gold/build.py:64`, `silver/build.py:122`).
  2. **Cubiertas solo en Airflow:** `run_bronze` y `run_silver` de
     `orchestration.py` con éxito (lo prueba el job `airflow`).
  3. **Hallazgo real:** las ramas de `gold/compare.py` que *reportan*
     diferencias (esquemas o filas distintos) nunca se ejecutaron. Todas las
     pruebas de equivalencia incremental == full refresh dependen de ese
     comparador, y nada muestra que detecte una diferencia.

**Cobertura de cierre (2026-12-14, rama `feat/fase-6-cierre`):**

- El hallazgo del grupo 3 se resolvió con `tests/unit/gold/test_compare.py`:
  dos `.duckdb` chicos con una fila distinta, una fila duplicada en un solo
  lado, un esquema distinto (columna extra, renombrada o de otro tipo) y una
  tabla en un solo lado. Cada caso aparece en el reporte, y la metadata
  (`_gold_build`) y las vistas no cuentan. Se vio en rojo rompiendo el
  comparador de tres maneras: `EXCEPT ALL` en un solo sentido, `EXCEPT` sin
  `ALL` y sin comparar esquemas. `compare.py` quedó al 100 %.
- Suite completa: 345 tests en verde y 4 omitidos (los de Airflow).
- **Cifra de cierre: 93 %** con ramas (994 sentencias, 194 ramas; 24 de 32
  archivos al 100 %).
- **Zonas sin cubrir que se aceptan**, con su motivo:
  1. `dags/medallion_diario.py` (0 %): importa Airflow, que no está en el
     entorno de la suite. Lo cubren `check_dag.py` y el job `airflow`.
  2. `if __name__ == "__main__"` de `bronze/replay.py`, `silver/build.py`,
     `gold/build.py`, `gold/feriados.py` y `orchestration.py`: solo delegan
     en `main()`, que tiene sus tests (salvo los dos puntos siguientes).
  3. Salida por pantalla y herramientas de desarrollo: el resumen de éxito
     de `gold-build` (`gold/build.py:211-215`), el camino de éxito de
     `gold-dbt` (`gold/dbt.py:79-82`) y `main` de `feriados`
     (`gold/feriados.py:50-54`), que regenera un seed versionado. Probarlos
     solo comprobaría `print`; la lógica que llaman tiene sus propios tests.
  4. Guardas contra errores de programación, que ningún dato puede activar:
     una tabla de eventos sin regla de ruteo (`bronze/ingest.py:110`), un
     `_gold_build` sin filas (`gold/build.py:64`) y un `built_at` sin zona
     horaria (`silver/build.py:122`).
  5. `run_bronze` y `run_silver` de `orchestration.py` con éxito
     (líneas 60-62 y 66-67): los ejecuta Airflow y los prueba el job
     `airflow`, no la suite local.

**Cerrada (2026-12-14):** los 5 puntos se cumplieron, revisados en
conjunto. Las fuentes inválidas terminan en `SourceError` y código 3
(ADR 0044), el hecho vacío en Gold tiene su test con nombre propio, la
matriz de `docs/testing.md` está verificada por `tests/docs/` y la cobertura
de cierre es del 93 %, con las zonas sin cubrir aceptadas arriba. La CI quedó
en verde (jobs `quality` y `airflow`) y el trabajo entró a `main` en los
PRs #16 y #17. El único hallazgo de la medición de cobertura (el
comparador de Gold, cuyas ramas que reportan diferencias nunca se habían
ejecutado) se resolvió con un test antes de cerrar.

Queda fuera del repo: los apuntes de la fase en
`ecommerce-medallion-pipeline-apuntes/`. En la laptop del trabajo solo
están los de las fases 0 a 3; los de 4 y 5 deberían estar en la PC de casa.

**Notas para después:**

- Un CSV con dos columnas del mismo nombre no falla: Polars renombra la
  segunda a `<col>_duplicated_0` y Bronze la guarda así. No se trató en la
  ADR 0044; Silver solo toma las columnas de su contrato.
- En la laptop del trabajo, el primer recorrido del fixture de Gold tardó
  24 min y la suite completa 12 min, frente a ~7 min en la PC de casa.
  Sospecha: el antivirus corporativo revisa los archivos que dbt escribe.
  Vale como hallazgo de la Fase 7.
- Fase 7 propuesta en la laptop del trabajo, que hace de "máquina limpia":
  clonar en una carpeta nueva y seguir el README al pie de la letra,
  anotando cada tropiezo; confirmar que se puede usar Docker Desktop. La
  Fase 8 en la PC de casa, donde están los datos del replay para las
  capturas.

---

### Fase 7 — Contenerización y reproducibilidad end-to-end

**Entregables:** `docker-compose.yml` final, validado corriendo el pipeline
completo desde cero; variables de entorno documentadas; healthchecks.

**Aprendizaje:** reproducibilidad real — que otra persona pueda clonar el
repo y levantarlo sin ayuda tuya.

**Ensayo desde cero (2026-12-14):** en la laptop del trabajo se clonó `main`
(`ecdcd19`) en una carpeta nueva y se siguió el README al pie de la letra,
con los 9 CSV de Olist copiados en `data/raw/` en lugar de bajarlos de
Kaggle. La caché de uv estaba caliente, así que `uv sync` no mide una
máquina virgen. No había ninguna imagen `medallion-airflow`, así que el
build fue real.

| Paso | Resultado | Tiempo |
| --- | --- | --- |
| `git clone` + `uv sync --all-groups` | Bien | 2 s + 15 s |
| `bronze-replay --desde 2016-09-04 --hasta 2016-10-10` | Escribe Bronze, pero sale con código 1 (tropiezo 2) | 49 s |
| `silver-build --dia 2016-10-10` | Bien | 10 s |
| `gold-dbt deps` + `gold-build --dia 2016-10-10` | Bien, 130 nodos de dbt en PASS | 25 s + 34 s |
| `docker compose build` | Bien, imagen de 3.8 GB | 130 s |
| `docker compose up -d` | `airflow-init` termina con 0; Postgres y webserver healthy | 18 s |
| DAG `medallion_diario`, con `data/` vacío | Carga sin errores y arranca pausado; despausado, 10 corridas en `success` sin reintentos | 18–32 s por día |

Tropiezos:

1. **Nombre del proyecto de Compose.** Sale del nombre de la carpeta. Un
   clon con el nombre por defecto, en una máquina donde ya corrió el stack,
   reusa el volumen de Postgres anterior (`ecommerce-medallion-pipeline_postgres-db-volume`):
   Airflow no arranca de cero. En el ensayo se evitó clonando con otro nombre.
2. **Bug: `bronze-replay` sale con código 1 con la salida redirigida.** El
   resumen final (`replay.py:96`) imprime una `→`. En Windows, con stdout
   hacia un pipe o un archivo, Python usa cp1252 y lanza `UnicodeEncodeError`
   después de escribir los datos. En una consola interactiva no pasa. Es el
   único `print` de `src/` con un carácter fuera de cp1252.
3. **Bug: la imagen no usa el uv fijado.** `apache/airflow:2.10.4` trae uv
   0.4.29 en `/home/airflow/.local/bin`, que va antes en el `PATH` que el
   `/usr/local/bin/uv` 0.12.3 que copia el `Dockerfile`. El build corre con
   el uv viejo, que no reconoce `[tool.uv.build-backend]` y avisa que no
   puede leer `pyproject.toml`. Funcionó, pero la versión fijada no es la
   que corre.
4. **Pausar el DAG deja la corrida en curso a medias.** La task siguiente
   queda en `scheduled` hasta despausar (comportamiento de Airflow 2). No
   está en la sección de operación del README.
5. **Menor:** el primer `gold-build`, sin un Gold anterior, imprime
   "publicado (incremental)".

**Diseño cerrado (2026-12-14):**

- **Validación desde cero = rango corto + equivalencia.** Un clon limpio,
  con la caché de uv vacía (`UV_CACHE_DIR` apuntando a una carpeta nueva),
  sigue el README. Airflow corre `airflow dags backfill` de 2016-09-04 a
  2017-01-31 (~150 días, ~1 h). El backfill tiene rango explícito, así que
  no hay que pausar a mano. Al final, el Gold que dejó Airflow tiene que ser
  igual (`compare_warehouses`) al de un `gold-build --full-refresh` del
  mismo día sobre el mismo Silver. El replay completo de 774 días ya se hizo
  en la Fase 5 y no se repite.
- **Compose sin `name:` fijo.** El choque del tropiezo 1 solo aparece con
  dos copias en la misma máquina. El README explica cómo arrancar Airflow de
  cero (`docker compose down -v`).
- **Arreglos:**
  - El resumen de `bronze-replay` sin caracteres fuera de cp1252, con un
    test que corre el CLI en un subproceso con `PYTHONIOENCODING=cp1252`.
  - El `Dockerfile` usa `/usr/local/bin/uv` con la ruta completa y falla si
    la versión no es la fijada.
  - Healthcheck del scheduler (`/health` en el puerto 8974, Airflow 2.10).
  - El primer `gold-build` sin Gold anterior se anuncia "desde cero, sin
    Gold anterior", no "incremental".
- **Variables de entorno en una tabla del README:** variable, quién la lee,
  si es obligatoria y para qué. `.env.example` queda como plantilla. Las
  internas (`MEDALLION_SILVER_URI`, `MEDALLION_GOLD_DB`, `PIPELINE_HOME`)
  quedan documentadas en el código.
- **Dataset verificable:** el README lista el SHA-256 de cada uno de los 9
  CSV, con un comando de una línea para comprobarlos y el comando opcional
  de la CLI de Kaggle para bajarlos. No hay código nuevo en el pipeline.
- **Operación:** el README explica que pausar el DAG deja la corrida en
  curso a medias hasta despausar.

**Criterio de "hecho":**

1. **Ensayo final desde cero:** clon limpio con la caché de uv vacía,
   siguiendo solo el README. Build, `up -d` con los cuatro servicios en
   orden (`airflow-init` termina con 0; Postgres, webserver y scheduler
   healthy), backfill de 2016-09-04 a 2017-01-31 con todas las corridas en
   `success`, y Gold de Airflow == full refresh del mismo día. La bitácora,
   con sus tiempos, queda registrada aquí.
2. **Bugs del ensayo:** `bronze-replay` termina con 0 con la salida
   redirigida en cp1252 (con su test), y el build usa el uv fijado (lo
   verifica el propio `Dockerfile`).
3. **Healthchecks:** los servicios largos (Postgres, webserver y scheduler)
   tienen el suyo, y el ensayo los ve en `healthy`.
4. **Documentación:** el README tiene la tabla de variables de entorno, los
   checksums del dataset, cómo empezar de cero y qué pasa al pausar el DAG.
5. **Cierre:** CI en verde, ADR, `plan-fases.md`, README y CLAUDE.md
   actualizados.

**Ensayo final (2026-12-14):** clon limpio de `feat/fase-7-reproducibilidad`
(`37675e2`) en una carpeta nueva, siguiendo solo el README. La caché de uv y
los Python de uv apuntaban a carpetas vacías (`UV_CACHE_DIR`,
`UV_PYTHON_INSTALL_DIR`), y la imagen se construyó sin caché de build. Los 9
CSV se copiaron en `data/raw/` (el comando de Kaggle no se probó) y se
verificaron con el bloque de checksums del README.

| Paso | Resultado | Tiempo |
| --- | --- | --- |
| `git clone` | Bien | 2 s |
| `uv sync --all-groups` | Bien; baja CPython 3.12.13 | 123 s |
| Checksums del README | Los 9 CSV en `OK` | — |
| `docker compose build` | Bien, imagen de 3.81 GB; el chequeo del uv fijado pasa | 112 s |
| `docker compose up -d` | `airflow-init` termina con 0; Postgres healthy a los 19 s, webserver a los 49 s y scheduler a los 50 s; el DAG carga sin errores | 18 s |
| `airflow dags backfill` 2016-09-04 a 2017-01-31 | 150 de 150 corridas en `success`; 450 tasks, 0 fallidas | 5273 s (~35 s por día) |
| `gold-build --dia 2017-01-31 --full-refresh` | Bien, anunciado como "full refresh" | 65 s |
| `compare_warehouses` (Gold de Airflow vs full refresh) | `[]`: 11 tablas y 42 660 filas iguales | — |

Una sola tarea pidió un reintento: `silver` del 2016-12-14 falló con
`OSError: Cannot allocate memory` al leer Bronze con Polars. Salió con
código 1, Airflow la reintentó a los 5 min como pide la ADR 0041 y pasó.
Docker tenía 16 GB y 16 CPU. Fue presión de memoria transitoria, no un
fallo determinista.

**Cerrada (2026-12-14):** los 5 puntos se cumplieron. El ensayo final
siguió solo el README, de un clon limpio a un Gold de Airflow idéntico al
full refresh. Se arreglaron los dos bugs del primer ensayo (cp1252 en
`bronze-replay`, con su test, y el uv fijado, con su verificación en el
propio `Dockerfile`). Los tres servicios largos tienen healthcheck y
llegaron a `healthy`. El README documenta las variables de entorno, los
checksums, cómo empezar de cero y qué pasa al pausar el DAG. La decisión
quedó en la ADR 0045 y `CLAUDE.md` pide repetir el ensayo al tocar el
compose, el `Dockerfile` o el README.

**Notas para después:**

- El comando de Kaggle del README no se probó: en la laptop del trabajo no
  hay credenciales. Vale probarlo en la PC de casa.
- El `OSError` de memoria de Silver no se repitió en las 149 corridas
  restantes. Si vuelve a aparecer, hay que medir el pico de memoria de
  `read_bronze` (lee todas las particiones hasta el día D).

---

### Fase 8 — Documentación y narrativa de portafolio

**Entregables:** README completo (arquitectura, decisiones técnicas con su
porqué, diagrama, cómo correrlo, capturas del Airflow UI y de consultas
sobre Gold).

**Aprendizaje:** comunicar trabajo técnico a un evaluador que tiene 5
minutos para decidir si le interesa tu perfil.

**Diseño cerrado (2026-12-19):**

- **README con la estructura estándar del portafolio**, la misma de
  `telco-churn-mlops`: problema, qué hace, qué no hace, arquitectura,
  stack, estructura, estado, cómo ejecutarlo, roadmap, créditos, caso de
  estudio y licencia. Sin el aviso de "en desarrollo". La arquitectura pasa
  a un diagrama Mermaid y se agrega un bloque "En cifras".
- **"Cómo ejecutarlo" se reduce a un inicio rápido** (clonar, instalar,
  datos, Airflow) con un enlace a `docs/operacion.md`, que recibe todo lo
  demás tal cual: replay, Silver, Gold, tests, Airflow, variables de
  entorno y cómo empezar de cero.
- **Consultas de negocio sobre Gold** en `docs/consultas/`, una por
  archivo `.sql` en SQL plano de DuckDB, ejecutable sobre
  `warehouse.duckdb` sin dbt. `docs/consultas/README.md` muestra cada
  pregunta, su SQL, el resultado en texto sobre el Gold del replay completo
  (2018-10-17) y su captura. Un test las corre sobre el Gold del fixture,
  para que un cambio en los marts no las rompa en silencio.
- **Caso de estudio** en `docs/CASE_STUDY.md`, con la estructura del de
  `telco-churn-mlops` ("De un vistazo", contexto, enfoque, una sección por
  capa, retos técnicos, resultados), más una sección sobre cómo se trabajó
  con Claude Code (ADR 0038: CLAUDE.md, reglas, skills y hooks; mentoría y
  decisiones en ADRs). Imágenes en `docs/assets/case-study/`, adonde se
  mueve también la captura de la vista Grid.
- **Enlaces verificados:** un test en `tests/docs/` comprueba que los
  enlaces relativos de `README.md` y `docs/` apuntan a archivos que
  existen, porque mover secciones y capturas es justo lo que los rompe.
- Todo en español.

**Criterio de "hecho":**

1. **README:** sigue la estructura estándar, sin el aviso de "en
   desarrollo", con el diagrama Mermaid, "En cifras", el inicio rápido con
   enlace a `docs/operacion.md` y la sección "Caso de estudio"; la Fase 8
   figura como completada.
2. **Operación:** `docs/operacion.md` tiene todo lo que salió del README, y
   el test de enlaces pasa (visto en rojo con un enlace roto).
3. **Consultas:** cada `.sql` de `docs/consultas/` tiene su resultado en
   texto y su captura, y el test que las corre sobre el fixture pasa.
4. **Caso de estudio:** completo, con la sección de Claude Code y las
   capturas (vista Grid de Airflow, CI y consultas).
5. **Cierre:** CI en verde, `plan-fases.md` y CLAUDE.md actualizados, y
   revisión conjunta.

**Avance al 2026-12-19** (rama `docs/fase-8-documentacion`):

- Hechos sin las capturas: README reestructurado (criterio 1),
  `docs/operacion.md` con el test de enlaces (`tests/docs/test_enlaces.py`,
  119 enlaces y 28 anclas; visto en rojo con un ancla rota en el README),
  las cinco consultas con sus resultados (`scripts/consultas_gold.py` sobre
  `data-airflow/`) y su test, y el caso de estudio. El inicio rápido del
  README se probó en un clon limpio (sin Docker): de `uv sync` a Gold y las
  consultas en 72 s.
- sqlfmt (pre-commit y CI) cubre también `docs/consultas/`.
- Una confusión durante la fase: `print()` de una relación de DuckDB en
  Python mostró 0 filas para la consulta 5, que con `fetchall()` devuelve
  18. Era la vista previa, no la consulta; por eso los resultados salen del
  script, que usa `fetchall()`.
- Falta: las capturas (las cinco consultas y un run de la CI), el replay del
  ensayo con Docker si se considera necesario por el cambio del README, y el
  cierre.

**Cerrada (2026-12-28):** se cumplieron los 5 puntos.

- **Capturas:** las cinco consultas se tomaron en DBeaver, en solo lectura
  sobre el Gold del replay completo, y están enlazadas en
  `docs/consultas/README.md`.
- **Caso de estudio:** suma la vista Grid y la vista Graph de Airflow, el
  linaje de dbt, un run de la CI, los contenedores en Docker Desktop y la
  consulta de reseñas.
- **Estándar entre proyectos:** las capturas siguen el nombre
  `screenshot-*` de `telco-churn-mlops`, y el README ya tenía sus mismas
  secciones.
- **Portafolio:** el caso de estudio de `dereckmendez.com` pasó de borrador
  a publicado, con las mismas capturas.
- **Ensayo con Docker:** no se repitió, por decisión conjunta. El cambio del
  README fue de estructura y documentación, no del compose ni del
  `Dockerfile`. El inicio rápido se probó en un clon limpio, y el stack de
  Airflow se vio sano al tomar las capturas.

**Nota para después:** si se toca el inicio rápido del README o
`docs/operacion.md`, el ensayo desde cero vuelve a ser obligatorio
(`CLAUDE.md`).

---

## Decisiones abiertas — resueltas en Fase 1

1. **Granularidad del replay:** diaria (confirmado). El timestamp que
   ancla el "día de llegada" de un pedido es `order_purchase_timestamp`
   (único sin nulos en el 100% de los pedidos). Las actualizaciones de
   estado en días posteriores generan un **nuevo registro** en Bronze ese
   día (re-emisión de la fila cruda, nunca upsert) — diseño completo en el
   ADR 0004 y en `docs/schemas.md`.

Ver `docs/schemas.md` para el documento de contratos completo (schemas de
las 3 capas, reglas de fail-fast, diseño SCD2, diagrama ER de Gold) —
cierre de la Fase 1.

## Stack tecnológico y flujo de datos (definido 2026-09-23, antes de Fase 2)

Cada herramienta cumple un rol; ninguna se solapa con otra.

| Rol | Herramienta | ADR |
| --- | --- | --- |
| Almacenamiento Bronze/Silver | Parquet plano (Bronze particionado por `dia_simulado`) | 0005, 0006 |
| Almacenamiento Gold (consumo) | DuckDB (`warehouse.duckdb`) | 0005 |
| Raíz de almacenamiento | Configurable: local por defecto; Azurite / Azure Blob opcionales | 0008 |
| Transformación Bronze/Silver | Polars (funciones puras en `src/`) | 0002, 0007 |
| Calidad Bronze→Silver | Pandera | 0001, 0003 |
| Transformación y calidad Silver→Gold | dbt Core + `dbt-duckdb` (modelos + tests), ejecutado vía `gold-build` | 0007, 0026, 0027, 0036 |
| Orquestación | Apache Airflow (Azure Data Factory documentado como alternativa) | 0009 |
| Metastore de Airflow | Postgres (solo estado de Airflow, nunca datos del pipeline) | 0005 |
| Empaquetado / reproducibilidad | Docker Compose | — |

```text
data/raw/*.csv  (Olist, inmutable)
   │  Airflow → bronze_ingest(dia_simulado)          [Polars]
   ▼
data/bronze/<tabla>/dia_simulado=YYYY-MM-DD/*.parquet  (+ linaje)
   │  Airflow → silver_build                          [Polars + Pandera, fail-fast]
   ▼
data/silver/<tabla>/*.parquet
   │  Airflow → gold-build (dbt build)                [dbt-duckdb, tests = fail-fast]
   ▼
data/gold/warehouse.duckdb  (star schema: dim_* / fct_*)
   │
   ▼
Consumo: SQL, notebooks, BI
```

## Índice de decisiones de arquitectura (ADR)

Cada decisión de diseño no trivial vive como archivo independiente en
`docs/decisions/`. Este índice se actualiza a medida que se agregan nuevas.

| # | Título | Estado |
| --- | --- | --- |
| [0001](0001-fail-fast-hard-stop-total.md) | Semántica de fail-fast: hard stop total | Aceptada |
| [0002](0002-desacople-logica-transformacion-airflow.md) | Desacoplar la lógica de transformación de Airflow | Aceptada — parcialmente superada por 0007 (Gold) y 0041 (invocación desde el DAG) |
| [0003](0003-alcance-fail-fast-normalizacion-vs-hard-stop.md) | Alcance del fail-fast: violaciones estructurales vs. normalización | Aceptada — parcialmente superada por 0021 (ejemplo de reviews) |
| [0004](0004-bronze-append-only-reemision-por-evento.md) | Bronze append-only con re-emisión por evento | Aceptada |
| [0005](0005-almacenamiento-por-capa-parquet-duckdb.md) | Almacenamiento por capa: Parquet en Bronze/Silver, DuckDB en Gold | Aceptada |
| [0006](0006-parquet-plano-vs-delta-lake.md) | Parquet plano en lugar de Delta Lake / Iceberg | Aceptada |
| [0007](0007-polars-bronze-silver-dbt-gold.md) | Polars en Bronze/Silver, dbt (dbt-duckdb) en Gold | Aceptada — parcialmente superada por 0027 (invocación de dbt y tests de Gold) |
| [0008](0008-almacenamiento-configurable-local-azurite-azure.md) | Almacenamiento configurable: local, Azurite o Azure Blob | Aceptada |
| [0009](0009-airflow-como-orquestador-vs-adf.md) | Airflow como orquestador (ADF como alternativa) | Aceptada |
| [0010](0010-sin-dvc-versionamiento-datos.md) | No usar DVC para versionar datos | Aceptada |
| [0011](0011-bronze-schema-on-read-todo-texto.md) | Bronze schema-on-read: columnas fuente como texto | Aceptada |
| [0012](0012-idempotencia-bronze-reemplazo-atomico-particion.md) | Idempotencia en Bronze: reemplazo atómico de la partición | Aceptada — parcialmente superada por 0015 (mecanismo de escritura) |
| [0013](0013-batch-hash-contenido-canonico.md) | `batch_hash`: SHA-256 del contenido canónico del batch | Aceptada — parcialmente superada por 0014 (serialización) |
| [0014](0014-batch-hash-codificacion-prefijo-longitud.md) | `batch_hash`: codificación canónica con prefijo de longitud | Aceptada |
| [0015](0015-bronze-escritura-atomica-por-archivo.md) | Escritura atómica en Bronze: reemplazo de archivo desde staging | Aceptada — parcialmente superada por 0043 (día sin datos) |
| [0016](0016-proyecto-instalable-paquete-medallion.md) | Proyecto instalable como paquete `medallion` | Aceptada |
| [0017](0017-silver-reconstruccion-completa-a-la-fecha.md) | Silver se reconstruye completo "a la fecha D" | Aceptada — parcialmente superada por 0043 (exige la partición D) |
| [0018](0018-silver-enmascarado-por-llegada.md) | Silver enmascara los eventos que todavía no ocurrieron | Aceptada |
| [0019](0019-scd2-orden-por-etapa-valid-from-monotonico.md) | SCD2: orden por etapa y `valid_from` que nunca retrocede | Aceptada |
| [0020](0020-early-arriving-reviews-plazo-de-gracia.md) | Reviews adelantadas: plazo de gracia y luego fail-fast | Aceptada |
| [0021](0021-ajustes-contrato-silver-datos-medidos.md) | Ajustes al contrato de Silver a partir de datos medidos | Aceptada |
| [0022](0022-montos-decimal.md) | Montos como `Decimal(18,2)` | Aceptada |
| [0023](0023-silver-validacion-excepcion-reporte.md) | Validación de Silver: todas las fallas en una `SilverValidationError` | Aceptada |
| [0024](0024-silver-escritura-manifiesto.md) | Escritura de Silver: un archivo por tabla y un manifiesto | Aceptada |
| [0025](0025-geolocalizacion-descartar-coordenadas-fuera-de-brasil.md) | Geolocalización: descartar coordenadas fuera de Brasil | Aceptada |
| [0026](0026-gold-proyecto-dbt-capas-dependencias.md) | Proyecto dbt de Gold: ubicación, capas y dependencias | Aceptada |
| [0027](0027-gold-dbt-via-comando-env-var-manifiesto.md) | dbt vía `gold-build` / `gold-dbt`: rutas por `env_var` y manifiesto de Silver | Aceptada — parcialmente superada por 0037 (invocación de dbt) |
| [0028](0028-gold-escritura-atomica-copia-reemplazo.md) | Escritura atómica de Gold: copia y reemplazo del archivo | Aceptada |
| [0029](0029-gold-materializacion-dims-completas-hechos-incrementales.md) | Materialización: dimensiones completas, hechos incrementales | Aceptada |
| [0030](0030-dim-cliente-scd2-persona-clave-hash.md) | `dim_cliente` como SCD2 de persona, con `cliente_sk` como hash | Aceptada |
| [0031](0031-estado-pedido-combinado-dim-estado-pedido.md) | Estado del pedido combinado y `dim_estado_pedido` con 6 estados | Aceptada |
| [0032](0032-dim-tiempo-calendario-fijo-feriados.md) | `dim_tiempo`: calendario fijo 2016–2020 con feriados | Aceptada |
| [0033](0033-fct-pedidos-accumulating-snapshot.md) | `fct_pedidos` como accumulating snapshot | Aceptada — parcialmente superada por 0039 (retraso por día calendario) |
| [0034](0034-reviews-fct-reviews-puente-pedidos.md) | Reviews: `fct_reviews` más una tabla puente | Aceptada |
| [0035](0035-coordenadas-atributos-sin-dim-ubicacion.md) | Coordenadas como atributos, sin `dim_ubicacion` | Aceptada |
| [0036](0036-gold-estrategia-de-tests.md) | Estrategia de tests de Gold | Aceptada |
| [0037](0037-dbt-en-proceso-hijo.md) | dbt en un proceso hijo, no con `dbtRunner` | Aceptada |
| [0038](0038-contexto-de-agentes-ia.md) | Contexto para agentes de IA: qué carga siempre, qué bajo demanda y qué se hace cumplir | Aceptada |
| [0039](0039-entrega-tardia-por-dia-calendario.md) | Entrega tardía y retraso medidos en días calendario | Aceptada |
| [0040](0040-airflow-calendario-diario-y-reproceso.md) | Airflow como calendario diario: una corrida por día y reproceso hacia adelante | Aceptada |
| [0041](0041-airflow-venv-aislado-contrato-codigos-salida.md) | Pipeline en un venv aparte de Airflow, con un contrato por código de salida | Aceptada |
| [0042](0042-airflow-sin-sensores-alertas-por-correo.md) | Sin sensores; alertas por correo activadas por despliegue | Aceptada |
| [0043](0043-bronze-particion-vacia-silver-exige-dia.md) | Bronze escribe la partición de cada día aunque esté vacía, y Silver(D) la exige | Aceptada |
| [0044](0044-bronze-valida-fuentes-al-cargarlas.md) | Bronze valida sus fuentes al cargarlas: una fuente inválida es un fallo determinista | Aceptada |
| [0045](0045-reproducibilidad-ensayo-desde-cero-checksums.md) | Reproducibilidad: el repo se valida con un ensayo desde cero y el dataset se verifica por checksums | Aceptada |
