# E-commerce Medallion Pipeline — Caso de estudio

Pipeline de Data Engineering end-to-end que simula dos años de pedidos de un
e-commerce llegando día a día y los procesa en tres capas (Bronze, Silver y
Gold) hasta un modelo dimensional listo para análisis. Lo orquesta Airflow,
y cada decisión de diseño quedó registrada antes de implementarse.

**Repositorio:** [github.com/ayorick23/ecommerce-medallion-pipeline](https://github.com/ayorick23/ecommerce-medallion-pipeline)

## De un vistazo

| Métrica | Valor |
| --- | --- |
| Días simulados de llegada | 774 (2016-09-04 → 2018-10-17) |
| Corridas diarias en Airflow | 774 en `success`, sin reintentos (6 h 09 min) |
| Pedidos procesados | 99,441, con 392,856 eventos de estado |
| Gold incremental vs full refresh | Idénticos, fila por fila |
| Tests | 354 de pytest (93 % de cobertura), 4 escenarios en Airflow real, 97 tests de datos y 11 unit tests de dbt |
| Decisiones de arquitectura | 45 ADRs |

---

## Contexto y problema de negocio

Un e-commerce recibe cada día pedidos, pagos y reseñas, y cada pedido cambia
de estado con el tiempo: comprado, aprobado, despachado, entregado. El
equipo de análisis necesita responder preguntas de ventas, tiempos de entrega
y satisfacción, y necesita que las respuestas sean **confiables**: que un
reproceso no duplique ventas, que un dato roto no llegue a un reporte, y que
cualquier cifra se pueda rastrear hasta el archivo que la originó.

El dataset público de [Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
(~100 mil pedidos reales de Brasil, 9 tablas) es una foto estática tomada al
final. El proyecto la convierte en un flujo: un *replay* hace que cada pedido
"llegue" el día de su compra y vuelva a llegar cada día en que cambia de
estado, como lo vería un pipeline en producción.

## Enfoque de la solución

```mermaid
flowchart LR
    raw[("CSV de Olist<br/>inmutables")] --> bronze
    subgraph airflow["Airflow: una corrida por día simulado D"]
        direction LR
        bronze["Bronze(D)<br/>copia fiel + linaje"] --> silver["Silver(D)<br/>validado, a la fecha D"] --> gold["Gold(D)<br/>star schema con dbt"]
    end
    gold --> consumo["SQL, notebooks, BI"]
```

Tres principios guiaron el diseño:

1. **Cada capa tiene un solo trabajo.** Bronze no corrige nada, Silver no
   modela y Gold no valida tipos. Así, cada problema tiene un único lugar
   donde arreglarse.
2. **Fallar es mejor que propagar.** Una violación estructural detiene el
   pipeline completo, sin escribir nada a medias (ADR 0001). No hay modo
   "seguir con warnings".
3. **Toda decisión no trivial se escribe antes de implementarse.** Las 45
   ADRs registran qué se decidió, qué alternativas se descartaron y por qué.
   Cuando una decisión cambió, una ADR nueva superó a la anterior: el
   historial no se reescribe.

El trabajo se organizó en 9 fases, cada una con un criterio de "hecho"
verificable y una revisión conjunta antes de avanzar
([`plan-fases.md`](decisions/plan-fases.md)).

## Bronze: la llegada día a día

Bronze guarda por día una copia fiel de lo que llegó: todo como texto
(*schema-on-read*, ADR 0011), particionado por `dia_simulado` y con linaje
por fila (`ingested_at`, `source_file` y un `batch_hash` SHA-256 del
contenido). Reprocesar un día reemplaza su partición de forma atómica,
escribiendo primero en un área de staging (ADR 0015). Un reproceso nunca
duplica filas ni deja archivos a medio escribir.

Las fuentes se validan al cargarlas (ADR 0044). Un CSV inexistente, sin
encabezado o sin una columna requerida es un fallo determinista, y Airflow no
lo reintenta: reintentar un error de datos solo demora la alerta.

## Silver: una foto confiable a la fecha D

Silver no se actualiza con merges: se **reconstruye completo "a la fecha D"**
desde Bronze (ADR 0017), sin estado entre corridas, y oculta todo evento
posterior a D aunque la fuente ya lo traiga (ADR 0018). Reconstruir Silver al
2017-06-11 da exactamente lo que se sabía ese día, sin *data leakage*.

Ahí viven las reglas de negocio con más matices:

- **Historial de estados como SCD2**, con una sola versión vigente en cada
  instante. El 1.4 % de los pedidos (1,382) trae timestamps fuera del orden
  lógico, por ejemplo despachado antes de aprobado. En lugar de descartarlos
  o detener el pipeline, el SCD2 ordena por etapa y no deja que
  `valid_from` retroceda (ADR 0019).
- **Montos en `Decimal(18,2)`**, con un chequeo de formato que evita el
  truncado silencioso (ADR 0022).
- **Reseñas que llegan antes que su pedido** esperan hasta 120 días. Después
  son huérfanas y detienen el pipeline (ADR 0020).

Todo se valida con Pandera y chequeos de claves foráneas antes de escribir.
Ante cualquier violación, una sola excepción lista **todas** las fallas y no
se escribe nada (ADR 0023).

## Gold: modelo dimensional con dbt

Gold es un star schema en DuckDB construido con dbt: tres hechos
(`fct_pedidos`, `fct_pagos` y `fct_reviews` con su tabla puente) y cinco
dimensiones. Las decisiones de modelado que más pesan:

- **`fct_pedidos` como *accumulating snapshot*** (ADR 0033): una fila por
  producto del pedido, que se actualiza a medida que el pedido avanza.
- **`dim_cliente` como SCD2 de persona** (ADR 0030): cada venta queda en la
  dirección de su momento. Si la tabla guardara solo la dirección actual, las
  ventas de quien se muda cambiarían de región retroactivamente
  ([consulta 5](consultas/README.md#5-qué-cambiaría-si-dim_cliente-guardara-solo-la-dirección-actual)).
- **Dimensiones completas y hechos incrementales con marca de agua**
  (ADR 0029). La garantía se prueba en lugar de suponerse: el Gold
  incremental día a día es idéntico al full refresh en cada día del fixture
  de pruebas, y también en el replay completo.

Gold se construye sobre una copia del warehouse y se publica de forma
atómica solo si pasan los 97 tests de datos y los 11 unit tests de dbt
(ADR 0028). Si un test falla, Gold queda como estaba.

![Grafo de linaje de dbt: las fuentes de Silver y los seeds pasan por staging e intermediate hasta las dimensiones y los hechos, con los tests singulares al final](assets/case-study/screenshot-dbt-lineage.png)

El linaje completo del proyecto dbt: cada fuente de Silver entra por su
modelo de staging, los intermedios resuelven el estado de cada pedido y las
direcciones de cada cliente, y los tests singulares cuelgan de los marts que
verifican.

## Orquestación con Airflow

Un DAG, `medallion_diario`, corre `bronze(D) → silver(D) → gold(D)` una vez
por día simulado, con un solo escritor y cada día solo si el anterior terminó
bien (ADR 0040). El pipeline corre en un entorno virtual aparte del de
Airflow, dentro de una imagen propia, y le comunica el resultado por código
de salida (ADR 0041):

- **Código 3:** fallo por datos o configuración. No se reintenta y detiene el
  calendario en ese día, sin saltarlo.
- **Cualquier otro código distinto de 0:** fallo transitorio. Se reintenta.

El replay completo corrió los 774 días en Airflow sin un solo reintento, y
su Gold final resultó idéntico al construido con full refresh.

![Vista Graph del DAG medallion_diario en el último día del replay (2018-10-17): bronze, silver y gold en success](assets/case-study/screenshot-airflow-graph.png)

![Vista Grid de Airflow después del replay completo: las tasks bronze, silver y gold de cada día en success](assets/case-study/screenshot-airflow-grid.png)

Las últimas 365 corridas del replay (el máximo que muestra la vista Grid),
todas en verde: la duración se mantiene estable en torno a 33 segundos por
día aunque la historia acumulada crezca.

## Testing y CI

La suite prueba **propiedades** del pipeline, no solo que "corra sin error".
Por ejemplo, recorre cada día del rango y comprueba que ningún evento
posterior a D aparezca en Silver(D), o que el incremental sea igual al full
refresh. Una matriz de casos borde por capa ([`testing.md`](testing.md))
indica qué test cubre cada caso (batch vacío, duplicados, columnas
faltantes, tipos inválidos, disparo de fail-fast), y un test verifica que
cada cita de la matriz exista.

La CI de GitHub Actions corre en cada push: lint, formato, type-checking
estricto, formato del SQL de dbt, la suite con cobertura y los escenarios en
Airflow real dentro de la imagen (fallos, reintentos, reprocesos y alertas).

![Run de la CI en GitHub Actions al mergear la Fase 8: los jobs quality y airflow en verde](assets/case-study/screenshot-github-actions-ci.png)

Un run real de la CI: `quality` (lint, formato, type-checking y la suite de
pytest) en 6 minutos y `airflow`, que levanta la imagen y corre los
escenarios en Airflow real, en 16 minutos.

## Contenerización y reproducibilidad

Airflow corre con Docker Compose (LocalExecutor y Postgres como metastore)
sobre una imagen propia, `medallion-airflow:local`, que instala el pipeline
en su propio entorno virtual con `uv sync --locked`: las versiones que corren
en Airflow son exactamente las del lockfile.

Un repo que solo corre en la máquina de su autor no está terminado. La Fase 7
se cerró con un **ensayo desde cero** (ADR 0045): un clon limpio, con las
cachés de uv vacías y la imagen construida sin caché, siguiendo solo la
documentación. El backfill de 150 días en Airflow terminó con 150 corridas en
`success`, y su Gold fue idéntico al full refresh: 11 tablas y 42,660 filas.
Los CSV de entrada se verifican con checksums SHA-256, porque un archivo
distinto con las mismas columnas pasaría la validación y daría otras cifras.

![Docker Desktop con el proyecto medallion-replay: el webserver y el scheduler de Airflow (imagen propia medallion-airflow:local) y Postgres en ejecución](assets/case-study/screenshot-docker-containers.png)

## Qué responde Gold

Cinco preguntas de negocio, cada una en SQL plano sobre el warehouse, con sus
resultados sobre el replay completo en [`consultas/`](consultas/README.md).
La más clara: **el cliente castiga el retraso con fuerza**. Un pedido a
tiempo recibe una nota promedio de 4.29; con 1 a 3 días de retraso, 3.29; y
con más de una semana, la mayoría de las reseñas son de una estrella.

![La consulta 3 en DBeaver sobre el Gold del replay completo: nota promedio y porcentaje de reseñas de una estrella según los días de retraso de la entrega](assets/consultas/03_resenas_segun_retraso.png)

| Retraso | Reseñas | Nota promedio | % de una estrella |
| --- | --- | --- | --- |
| A tiempo | 89,303 | 4.29 | 6.6 |
| 1 a 3 días | 1,856 | 3.29 | 25.2 |
| 4 a 7 días | 1,755 | 2.10 | 58.5 |
| 8 a 14 días | 1,451 | 1.68 | 70.4 |
| Más de 14 días | 1,340 | 1.72 | 68.9 |

Las entregas tardías no se reparten por igual: el promedio nacional es de
6.8 %, pero el norte y el nordeste lo duplican. En Maranhão llega tarde uno
de cada seis pedidos.

## Retos técnicos y cómo se resolvieron

Los problemas más valiosos no fueron los previstos, sino los que encontraron
las pruebas. Cada uno con su diagnóstico, no solo con su arreglo:

**1. Un bug que solo apareció en el replay completo.** El primer intento del
replay en Airflow falló el primer día: Olist no tiene reseñas hasta el
2016-10-02, Bronze no escribía particiones vacías y Silver tomaba "ninguna
partición" por "Bronze no ingerido". Los tests no lo veían porque Silver
siempre se había probado después de ingerir todo el rango, y el fixture tenía
datos en todas las tablas desde el primer día. Ahora Bronze escribe la
partición de cada día aunque esté vacía, Silver(D) exige la de D
(ADR 0043), y un test nuevo corre Bronze y Silver día por día con Bronze
solo hasta D.

**2. Una marca de agua que bloqueaba un hecho para siempre.** Si un hecho
incremental quedaba vacío el primer día (una reseña que espera a su
pedido), `max(_visible_desde)` daba `NULL`. Como `x > NULL` nunca es
verdadero, el hecho no volvía a cargar nada. Se corrigió con una macro
(`marca_de_agua()`) que cae a una fecha mínima, y quedó un test con nombre
propio que lo cubre.

**3. Un comparador que nunca había detectado una diferencia.** Todas las
pruebas de "incremental == full refresh" dependían de un comparador de
warehouses. La medición de cobertura mostró que sus ramas que *reportan*
diferencias nunca se habían ejecutado: nada probaba que pudiera fallar. Se
agregaron tests con warehouses que difieren en una fila, en un duplicado, en
el esquema y en las tablas, y se rompió el comparador a propósito de tres
maneras para ver cada test en rojo.

**4. dbt en el mismo proceso.** dbt-duckdb dejaba `warehouse.duckdb`
abierto después de la primera corrida, y una segunda construcción en el mismo
proceso no podía abrirlo. dbt pasó a correr en un proceso hijo (ADR 0037).

**5. Lo que encontró el ensayo desde cero.** Seguir la documentación al pie
de la letra en otra máquina destapó dos bugs:

- `bronze-replay` terminaba con código 1 con la salida redirigida en
  Windows, por un carácter fuera de cp1252 en el resumen.
- La imagen de Airflow construía con una versión vieja de uv que venía en la
  imagen base, no con la versión fijada.

Ninguno se veía en la máquina de desarrollo. Ambos tienen hoy su test o su
verificación en el propio `Dockerfile`.

## Cómo se trabajó con Claude Code

El proyecto se construyó con Claude Code como asistente, en un esquema de
mentoría: primero el diseño y la discusión, después el código. Las
decisiones de arquitectura se tomaron en conjunto y quedaron como ADRs.
Claude proponía alternativas, implementaba y probaba. Ninguna decisión entró
al repo sin revisión, y cada fase se cerró con una revisión conjunta de su
criterio de "hecho".

Con el tiempo, el contexto del agente se volvió una pieza de ingeniería más,
con su propia ADR (0038). El detonante fue concreto. El trabajo de una
fase, hecho desde otra máquina, quedó en una rama remota sin mergear, y se
rehízo semanas después sin saberlo. Además, reglas como "nunca commitear
sobre `main`" eran solo texto que el modelo podía pasar por alto. La solución
aplica al contexto del agente el mismo criterio que el resto del proyecto:

- **Lo que no puede fallar se hace cumplir, no se pide.** Un hook
  (`.claude/hooks/guardia_git.py`, con sus propios tests) bloquea commits
  sobre `main`, push a `main` y `--no-verify` antes de que el comando se
  ejecute, y le explica al agente por qué. Los permisos del equipo niegan
  `git push --force`, leer `.env` y escribir en `data/raw/`.
- **Una sola fuente de verdad, versionada.** El estado del proyecto se
  deriva de git, de los PRs y del plan por fases, no de la memoria del
  agente. La skill `/retomar` lo reconstruye al empezar cada sesión. Esa
  skill encontró la rama olvidada en su primera prueba, y es lo que permitió
  alternar entre dos máquinas: las fases 6 y 7 se hicieron en una y esta
  documentación en la otra.
- **El contexto se carga cuando hace falta.** `CLAUDE.md` tiene solo lo que
  aplica siempre (~70 líneas). Las convenciones de dbt viven en
  `.claude/rules/dbt-gold.md` y cargan solo al tocar archivos de Gold. Los
  procedimientos, como crear una ADR con su numeración e índice, son skills
  que se invocan.

La lección: un agente rinde en un proyecto largo cuando su contexto se
mantiene como código, versionado y revisado en PRs. Las reglas críticas se
verifican con herramientas, igual que el formato con pre-commit o los datos
con los tests de dbt.

## Resultados y aprendizajes

El resultado es un pipeline donde cada número de un reporte se puede
rastrear hasta el archivo fuente y la corrida que lo produjo. Cualquier día
se puede reprocesar con el mismo resultado, y un dato roto detiene todo
antes de llegar a Gold. Las garantías importantes (idempotencia, ausencia de
*data leakage*, incremental igual a full refresh, reproducibilidad desde
cero) están probadas, no supuestas.

Lo que me llevo:

- **Probar el pipeline completo temprano.** El bug de las particiones vacías
  existía desde la Fase 3 y solo apareció en la Fase 5, con el primer replay
  de punta a punta. Un replay completo en cada fase lo habría encontrado
  antes.
- **Probar los tests.** Un comparador que nunca falló no demuestra nada. Ver
  cada test en rojo al menos una vez, rompiendo el código a propósito, pasó
  a ser una práctica del proyecto.
- **La documentación también es código.** La matriz de casos borde, los
  enlaces y las consultas de negocio tienen tests que fallan si quedan
  desactualizados.

Como siguiente paso quedaría Silver incremental. Reconstruirlo completo cada
día es simple y fácil de probar, pero su costo crece con la historia, y en el
ensayo desde cero hubo un fallo transitorio de memoria al leer Bronze. Con
el volumen de Olist no hace falta; con uno mayor, sería la primera
optimización.
