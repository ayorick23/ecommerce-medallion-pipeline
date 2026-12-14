# E-commerce Medallion Pipeline: Pipeline de Data Engineering con arquitectura Bronze/Silver/Gold

[![CI](https://github.com/ayorick23/ecommerce-medallion-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ayorick23/ecommerce-medallion-pipeline/actions/workflows/ci.yml)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue)](https://www.python.org)
[![uv](https://img.shields.io/badge/managed%20with-uv-de5fe9)](https://docs.astral.sh/uv/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

> 🚧 **Proyecto en desarrollo activo.** Este README se actualiza al cierre de cada fase del roadmap.

Pipeline de Data Engineering end-to-end sobre el dataset público de e-commerce de [Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (~100 mil pedidos reales de Brasil, 2016-2018). Simula que dos años de datos llegan **día a día**, como en un sistema real, y los procesa en tres capas: **Bronze** (copia fiel y trazable de la fuente), **Silver** (datos validados y limpios) y **Gold** (modelo dimensional listo para análisis).

El objetivo no es solo mover datos de un lado a otro, sino demostrar las prácticas que hacen confiable a un pipeline en producción: reprocesos idempotentes, linaje a nivel de fila, validación que detiene el pipeline ante datos rotos, modelado dimensional y cada decisión de diseño documentada como ADR.

## Tabla de contenidos

- [E-commerce Medallion Pipeline: Pipeline de Data Engineering con arquitectura Bronze/Silver/Gold](#e-commerce-medallion-pipeline-pipeline-de-data-engineering-con-arquitectura-bronzesilvergold)
  - [Tabla de contenidos](#tabla-de-contenidos)
  - [Problema de negocio](#problema-de-negocio)
  - [Qué hace el pipeline](#qué-hace-el-pipeline)
  - [Qué no hace (por diseño)](#qué-no-hace-por-diseño)
  - [Arquitectura](#arquitectura)
  - [Stack tecnológico](#stack-tecnológico)
  - [Estructura del repositorio](#estructura-del-repositorio)
  - [Estado del proyecto](#estado-del-proyecto)
  - [Cómo ejecutarlo](#cómo-ejecutarlo)
    - [Replay de Bronze](#replay-de-bronze)
    - [Construir Silver](#construir-silver)
    - [Construir Gold](#construir-gold)
    - [Tests y calidad de código](#tests-y-calidad-de-código)
    - [Airflow: el pipeline día a día](#airflow-el-pipeline-día-a-día)
    - [Variables de entorno](#variables-de-entorno)
  - [Roadmap y decisiones de arquitectura](#roadmap-y-decisiones-de-arquitectura)
  - [Fuentes de datos y créditos](#fuentes-de-datos-y-créditos)
  - [Licencia](#licencia)

## Problema de negocio

Un e-commerce recibe cada día pedidos, pagos y reseñas, y cada pedido cambia de estado con el tiempo (comprado, aprobado, despachado, entregado). El equipo de análisis necesita responder preguntas de ventas, tiempos de entrega y satisfacción sobre un modelo **confiable**. Eso exige un pipeline que:

1. procese cada día de forma incremental, sin duplicar lo ya cargado;
2. se pueda **reprocesar** cualquier día (una corrección en la fuente, un bug arreglado) y obtener el mismo resultado;
3. se **detenga** ante datos estructuralmente rotos, en lugar de propagarlos a los reportes;
4. permita rastrear cualquier número de un reporte hasta el archivo fuente y la corrida que lo produjo.

## Qué hace el pipeline

- ✅ **Simula la llegada diaria de los datos:** un replay recorre los 774 días del dataset; cada pedido "llega" de nuevo cada día en que cambia de estado (ADR 0004).
- ✅ **Bronze:** guarda por día una copia fiel de lo que llegó (todo como texto, sin corregir nada), particionada por `dia_simulado`, con linaje por fila (`ingested_at`, `source_file`, `batch_hash`). Reprocesar un día reemplaza su partición de forma atómica: nunca duplica ni deja archivos a medio escribir.
- ✅ **Silver:** reconstruye "a la fecha D" una foto limpia y tipada de todo lo que se sabía al cierre de ese día, **sin filtrar información del futuro** (ADR 0017, 0018). Incluye el historial de estados de cada pedido como SCD2 (una versión vigente por instante, aun con timestamps de la fuente fuera de orden, ADR 0019), montos exactos en `Decimal(18,2)` y reviews que llegan antes que su pedido esperando con un plazo de gracia (ADR 0020). Todo se valida con Pandera y chequeos de FK antes de escribir: ante cualquier violación, una sola `SilverValidationError` con todas las fallas y **nada escrito** (ADR 0023).
- ✅ **Gold:** star schema en DuckDB construido con dbt (`fct_pedidos`, `fct_pagos`, `fct_reviews` con su tabla puente, y `dim_cliente` SCD2, `dim_producto`, `dim_vendedor`, `dim_tiempo`, `dim_estado_pedido`). Dimensiones completas y hechos incrementales con marca de agua (ADR 0029), contratos en los marts, 97 tests de datos y 11 unit tests de dbt. Se construye sobre una copia y se publica de forma atómica: si un test falla, Gold queda como estaba (ADR 0028). Probado que el incremental día a día es idéntico al full refresh (ADR 0036).
- ✅ **Orquestación:** un DAG de Airflow, `medallion_diario`, corre `bronze(D) → silver(D) → gold(D)` una vez por día simulado, en orden y con un solo escritor, con catchup sobre los 774 días (ADR 0040). El pipeline corre en un venv aparte del de Airflow, dentro de una imagen propia, y comunica el resultado por código de salida: un fallo por datos no se reintenta y detiene el calendario, uno transitorio sí se reintenta (ADR 0041). Alertas por correo opcionales (ADR 0042). Volver a correr un día pasado rebobina Gold y vuelve a avanzar.

## Qué no hace (por diseño)

Decisiones deliberadas de alcance, no limitaciones por descuido:

- No procesa en streaming: la granularidad es un lote diario, que es lo que el caso de uso necesita.
- No corrige datos en Bronze: Bronze es la copia fiel de la fuente; limpiar y tipar es trabajo de Silver (ADR 0011).
- No actualiza Silver con merges incrementales: lo reconstruye completo a la fecha D, sin estado entre corridas (ADR 0017). El patrón incremental se aplica en Gold, con dbt.
- No sigue adelante "con warnings": una violación estructural detiene el pipeline (ADR 0001, 0003).
- No usa Delta Lake ni Iceberg: Parquet plano, con la idempotencia y la atomicidad garantizadas por el propio pipeline (ADR 0006, 0012, 0015).
- No versiona datos con DVC: la fuente es estática y cada capa se regenera con un replay (ADR 0010).
- No escribe en la nube por defecto: el almacenamiento es local; Azure Blob está contemplado como opción (ADR 0008).

## Arquitectura

```text
data/raw/*.csv  (Olist, inmutable)
   │  bronze-replay / Airflow → ingest_day(dia_simulado)     [Polars]
   ▼
data/bronze/<tabla>/dia_simulado=AAAA-MM-DD/part-0.parquet   (+ linaje)
   │  silver-build / Airflow → silver_build(D)               [Polars + Pandera, fail-fast]
   ▼
data/silver/<tabla>/part-0.parquet   (+ _manifest.json de la corrida)
   │  Airflow → dbt build                                     [dbt-duckdb, tests = fail-fast]
   ▼
data/gold/warehouse.duckdb  (star schema: dim_* / fct_*)
   │
   ▼
Consumo: SQL, notebooks, BI
```

La lógica de cada capa vive en funciones Python puras (paquete `medallion`) o en el proyecto dbt, **desacoplada de Airflow**: se testea con pytest en segundos, sin levantar un scheduler, y Airflow solo orquesta (ADR 0002, 0007).

## Stack tecnológico

| Categoría                            | Herramienta                                                      |
| ------------------------------------ | ---------------------------------------------------------------- |
| Transformación Bronze/Silver         | Polars                                                           |
| Validación Bronze→Silver             | Pandera                                                          |
| Transformación y calidad Silver→Gold | dbt Core + dbt-duckdb                                            |
| Almacenamiento                       | Parquet (Bronze/Silver), DuckDB (Gold)                           |
| Orquestación                         | Apache Airflow (Azure Data Factory documentado como alternativa) |
| Metastore de Airflow                 | Postgres                                                         |
| Testing                              | Pytest                                                           |
| Calidad de código                    | Ruff, MyPy (strict), pre-commit                                  |
| CI                                   | GitHub Actions                                                   |
| Empaquetado                          | uv                                                               |
| Contenedores                         | Docker, Docker Compose                                           |

## Estructura del repositorio

```text
ecommerce-medallion-pipeline/
├── src/medallion/
│   ├── common/            # configuración externalizada, escritura atómica
│   ├── bronze/            # ruteo por día, linaje, batch_hash, replay
│   ├── silver/            # tipos, SCD2, enmascarado a la fecha D, Pandera, silver-build
│   └── gold/              # gold-build / gold-dbt: invocan dbt, publican Gold atómicamente
├── dbt/                   # proyecto dbt: staging → intermediate → marts, seeds, tests
├── tests/
│   ├── unit/              # espejo de las capas de src/medallion/
│   ├── integration/       # flujos completos (CSV → Bronze → Silver → Gold) y propiedades por día
│   ├── airflow/           # escenarios en Airflow real, dentro de la imagen (fallos, reintentos, rebobinar, alertas)
│   └── docs/              # que la matriz de docs/testing.md cite tests que existen
├── config/                # pipeline.yaml: almacenamiento, archivos fuente, plazo de gracia
├── dags/                  # DAG medallion_diario y su lógica pura (medallion_dag/, sin importar medallion)
├── data/                  # raw/ bronze/ silver/ gold/ — fuera de git
├── scripts/               # gold_ventana_real.py: incremental vs full refresh sobre datos reales
├── notebooks/             # solo exploración (no forma parte del pipeline)
├── docs/
│   ├── schemas.md         # contratos de datos de las 3 capas
│   ├── testing.md         # estrategia de tests y matriz de casos borde por capa
│   └── decisions/         # plan por fases y ADRs
├── .claude/               # contexto de Claude Code: reglas, skills, permisos y hooks (ADR 0038)
├── .github/workflows/     # CI
├── Dockerfile             # Airflow + el pipeline en un venv aparte (uv sync --locked)
├── docker-compose.yml     # Airflow (LocalExecutor) + Postgres
├── docker-compose.replay.yml  # override para el replay completo en data-airflow/
├── pyproject.toml
├── uv.lock
├── LICENSE
└── README.md
```

## Estado del proyecto

| Fase                                           | Estado         |
| ---------------------------------------------- | -------------- |
| 0. Fundamentos y entorno de trabajo            | ✅ Completado  |
| 1. Diseño de datos y contratos                 | ✅ Completado  |
| 2. Capa Bronze: ingesta y llegada incremental  | ✅ Completado  |
| 3. Validación y capa Silver                    | ✅ Completado  |
| 4. Capa Gold: modelado dimensional (dbt)       | ✅ Completado  |
| 5. Orquestación con Airflow                    | ✅ Completado  |
| 6. Testing automatizado                        | ✅ Completado  |
| 7. Contenerización y reproducibilidad          | 🔜 Siguiente   |
| 8. Documentación y narrativa de portafolio     | ⏳ Pendiente   |

## Cómo ejecutarlo

Requiere [uv](https://docs.astral.sh/uv/) (instala Python 3.12 automáticamente) y, para Airflow, Docker.

```bash
# clonar el repo
git clone https://github.com/ayorick23/ecommerce-medallion-pipeline.git
cd ecommerce-medallion-pipeline

# instalar dependencias y el paquete del proyecto (medallion)
uv sync --all-groups
```

**Dataset:** descargar los 9 CSV de [Olist en Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) en `data/raw/`, con sus nombres originales (el mapeo tabla → archivo está en [`config/pipeline.yaml`](config/pipeline.yaml)). Los datos no se versionan.

```bash
# opcional: bajarlos con la CLI de Kaggle (pide un token de API en ~/.kaggle/kaggle.json)
uvx kaggle datasets download -d olistbr/brazilian-ecommerce -p data/raw --unzip

# comprobar que son los mismos archivos con los que se midieron las cifras de este README
sha256sum -c <<'EOF'
983a422239e1712ded753b3bf9ecf47dc73f144d306029dcfa99e70a226883d2  data/raw/olist_customers_dataset.csv
b514f6fc991b9566aeba02aa5d67e2c3630f034b60a0e05aa0d082a3b66d88d6  data/raw/olist_geolocation_dataset.csv
0bc4d068c4fe38cbb01bd90e8746e3c613fe7b4baef75fab7b0e329701c3e279  data/raw/olist_order_items_dataset.csv
4f713964f2815dbbaa40b9488268c55aac3627bfce5aa96cf58d1f3616de3cc0  data/raw/olist_order_payments_dataset.csv
012b61c7593e34f51fa614efdf802b9c7056ce6aae5307ddb93236e7cfc797d7  data/raw/olist_order_reviews_dataset.csv
8df58ef3d2d7e9944010f7beecd9b75367f5588ec6e3c91cec19ae3345ef9ecf  data/raw/olist_orders_dataset.csv
3e6569628a17fbc75fd206ee357b59e20364b9afa90f5b6cd5b4d624c58aa9cc  data/raw/olist_products_dataset.csv
1f643d2b950373b85735e7794b20986f528d7a000432e7c6f9bcbb44d0846a0e  data/raw/olist_sellers_dataset.csv
a81f0d1f27b27e7293f761bc79e3ce8f348ee39c4b3ed3e49bde38f478586278  data/raw/product_category_name_translation.csv
EOF
```

Cada archivo tiene que dar `OK` (en macOS, `shasum -a 256 -c` en lugar de `sha256sum -c`). Bronze valida la estructura de cada CSV al cargarlo (ADR 0044), pero no su versión: un CSV distinto con las mismas columnas pasaría y daría otras cifras.

### Replay de Bronze

```bash
# todo el rango de la fuente (2016-09-04 → 2018-10-17, ~12 min)
uv run bronze-replay

# un rango acotado
uv run bronze-replay --desde 2017-11-23 --hasta 2017-11-25

# con otra configuración
uv run bronze-replay --config ruta/a/pipeline.yaml
```

El replay es idempotente: se puede volver a correr cualquier rango y Bronze queda igual (salvo `ingested_at`). Imprime una línea por día con las filas escritas por tabla:

```text
2017-11-24  orders=1686 order_items=1366 order_payments=1214 order_reviews=270
```

La raíz de almacenamiento y el archivo de configuración también se pueden cambiar con las variables de entorno `PIPELINE_STORAGE_ROOT` y `PIPELINE_CONFIG`.

Para leer una tabla de Bronze (Polars reconstruye `dia_simulado` desde las carpetas):

```python
import polars as pl

orders = pl.read_parquet("data/bronze/orders", hive_partitioning=True)
```

**Bronze en números** (replay completo verificado contra la fuente): 774 días, 308,454 filas de `orders` (una por pedido y día con eventos), 112,650 de `order_items`, 103,886 de `order_payments`, 99,224 de `order_reviews` y 5 snapshots de referencia; 3,101 archivos Parquet (una partición por tabla y día, vacía si ese día no hubo filas, ADR 0043) y ~73 MB frente a ~126 MB de CSV.

### Construir Silver

Con Bronze ya ingerido:

```bash
# Silver tal como se conocía al cierre de un día (el último del dataset, ~2 s)
uv run silver-build --dia 2018-10-17

# cualquier día intermedio: los eventos posteriores a esa fecha quedan ocultos
uv run silver-build --dia 2018-06-11 --config ruta/a/pipeline.yaml
```

Imprime las filas por tabla y las reviews que esperan a su pedido. Si algún dato viola el contrato, no escribe nada, termina con código 1 y lista todas las fallas:

```text
Silver no pasó la validación: 1 fallas; no se escribió nada.
- order_payments [payment_installments] medida_imposible: 1 filas (ej.: '-1')
```

Cada corrida deja `data/silver/_manifest.json` (fecha D, filas por tabla, días de Bronze leídos); si falta, Silver quedó incompleto y no se debe leer. Silver se lee directamente con Polars o DuckDB:

```python
import duckdb

duckdb.sql("select sum(payment_value) from 'data/silver/order_payments/part-0.parquet'")
```

**Silver en números** (último día, verificado contra la fuente): 99,441 pedidos, 392,856 eventos de estado en el SCD2, 112,650 items, 103,886 pagos, 99,224 reviews y 5 tablas de referencia; 31 MB, 0 fallas de validación, y reconstruir el mismo día da archivos idénticos byte a byte. Contratos completos en [`docs/schemas.md`](docs/schemas.md), secciones 3 a 5.

### Construir Gold

Con Silver construido al mismo día D:

```bash
uv run gold-dbt deps                          # una vez por clon: paquetes de dbt (dbt_utils)

uv run gold-build --dia 2018-10-17            # incremental desde el Gold anterior
uv run gold-build --dia 2018-10-17 --full-refresh   # desde cero (obligatorio para ir hacia atrás)
uv run gold-dbt docs generate                 # documentación y linaje de dbt
```

`gold-build` verifica que el manifiesto de Silver sea del día D, corre `dbt build` (modelos, tests y unit tests) sobre una copia de `data/gold/warehouse.duckdb` y solo la publica si todo pasa. `gold-dbt` pasa cualquier comando a dbt con las rutas de `pipeline.yaml`, sin guardas: es para desarrollo.

```sql
-- data/gold/warehouse.duckdb
select as_of, built_at, full_refresh from _gold_build;   -- a qué día corresponde Gold
select estado, count(distinct order_id) as pedidos from fct_pedidos group by estado;
```

**Gold en números** (último día, conciliado contra Silver): 112,650 líneas de pedido, 103,886 pagos, 98,410 reviews y 99,224 vínculos review–pedido; sumas de `price`, `freight_value` y `payment_value` idénticas al centavo; 12.56 días promedio a la entrega, 6.8% de entregas tardías (por día calendario, ADR 0039) y score promedio de 4.0888. Contrato completo en [`docs/schemas.md`](docs/schemas.md), sección 6.

### Tests y calidad de código

```bash
uv run pytest                 # suite completa (unit + integration)
uv run pytest --cov           # la misma suite, con reporte de cobertura
uv run ruff check .           # lint
uv run ruff format --check .  # formato
uv run sqlfmt --check dbt     # formato del SQL de dbt
uv run mypy src dags tests .claude/hooks  # type-check (strict)

uv run pre-commit install     # una vez por clon: corre ruff y mypy antes de cada commit
```

Los mismos checks corren en CI (`.github/workflows/ci.yml`) en cada push y en cada PR contra `main`, con la cobertura reportada (sin umbral mínimo).

La suite tiene 345 tests (más 4 que corren el DAG en Airflow real y se omiten sin la imagen) con un 93 % de cobertura de líneas y ramas; lo que queda sin cubrir está inventariado, con su motivo, en el cierre de la Fase 6 de [`plan-fases.md`](docs/decisions/plan-fases.md).

Qué caso borde (batch vacío, duplicados, columnas faltantes, tipos inválidos, fail-fast) prueba cada test, capa por capa: [`docs/testing.md`](docs/testing.md).

### Airflow: el pipeline día a día

```bash
cp .env.example .env          # opcional: usuario de la UI, UID en Linux, alertas
docker compose build          # imagen propia: Airflow + el pipeline en /opt/medallion/.venv
docker compose up -d          # Airflow (LocalExecutor) + Postgres; UI en http://localhost:8080
```

Con `docker compose ps`, Postgres, el webserver y el scheduler tienen que llegar a `healthy`; `airflow-init` prepara la base, crea el usuario de la UI y termina.

Cada día simulado es una corrida de tres tasks, y las corridas van de a una (`max_active_runs=1`). Entre días, cada task espera a la misma task del día anterior (`depends_on_past`) y también a las que dependen de ella (`wait_for_downstream`): `bronze(D+1)` no arranca hasta que `silver(D)` terminó bien. Por eso un fallo por datos detiene el calendario en ese día, sin saltarlo.

```mermaid
flowchart LR
    subgraph d1["D = 2017-03-14"]
        direction TB
        b1[bronze] --> s1[silver] --> g1[gold]
    end
    subgraph d2["D + 1"]
        direction TB
        b2[bronze] --> s2[silver] --> g2[gold]
    end
    subgraph d3["D + 2"]
        direction TB
        b3[bronze] --> s3["silver<br/>código 3: failed,<br/>sin reintento"] --> g3["gold<br/>upstream_failed"]
    end
    subgraph d4["D + 3"]
        direction TB
        b4["bronze<br/>no arranca"]
    end

    d1 -. espera .-> d2 -. espera .-> d3 -. "silver(D+2) falló" .-x d4

    classDef ok fill:#d3f2d9,stroke:#2e7d32,color:#1b3d20
    classDef fail fill:#fbd5d5,stroke:#c62828,color:#4a1010
    classDef blocked fill:#ececec,stroke:#9e9e9e,color:#424242,stroke-dasharray:4 3
    classDef day fill:none,stroke:#9e9e9e
    class b1,s1,g1,b2,s2,g2,b3 ok
    class s3 fail
    class g3,b4 blocked
    class d1,d2,d3,d4 day
```

Cada columna es una corrida, como en la vista Grid de Airflow. Las flechas continuas son el orden dentro de un día; las punteadas, la espera al día anterior. Arreglado el dato o el código, *Clear* de la task fallida retoma el calendario desde ahí.

El DAG `medallion_diario` arranca pausado. Al despausarlo, hace catchup desde `orchestration.start_date` hasta `end_date` de [`config/pipeline.yaml`](config/pipeline.yaml): una corrida por día, `bronze → silver → gold`, de a una por vez y cada día solo si el anterior terminó bien. `dags/`, `config/` y `data/` se montan desde el repo; el código del pipeline va dentro de la imagen, así que después de cambiar `src/` o `dbt/` hay que volver a correr `docker compose build`.

- **Fallos:** cada task lanza `python -m medallion.orchestration <capa> <día>` en el venv del pipeline. Código 0 es éxito; 3 es un fallo por datos o configuración (`AirflowFailException`, sin reintento) y detiene los días siguientes; cualquier otro se reintenta según `retries` y `retry_delay_minutes`.
- **Reprocesar un día pasado:** en la UI, *Clear* de la corrida con *Future*. Gold se reconstruye con full refresh cuando D no es posterior a su `as_of`, y los días siguientes vuelven a correr en orden.
- **Alertas:** con `PIPELINE_ALERTS_ENABLED=true` y el SMTP en `.env` (ver [`.env.example`](.env.example)), un fallo definitivo manda un correo. Si están activas y falta un secreto, el DAG no carga.
- **Pausar el DAG** detiene también la corrida en curso: su task siguiente queda en `scheduled` y sigue al despausar. Para correr un rango acotado sin pausar a mano: `docker compose exec airflow-scheduler airflow dags backfill -s 2016-09-04 -e 2017-01-31 medallion_diario`.
- **Empezar de cero:** `docker compose down -v` borra los contenedores y la base de metadatos de Airflow (corridas, estados e historial); `data/` no se toca. Para que también el pipeline arranque de cero, vaciar `data/bronze`, `data/silver` y `data/gold` (nunca `data/raw`). Compose nombra el proyecto y su volumen de Postgres por la carpeta del clon: dos clones con la misma carpeta en una máquina comparten la base de Airflow.
- **Un solo escritor:** con Airflow activo, Airflow es el único que escribe en `data/`; no corras `bronze-replay`, `silver-build` ni `gold-build` sobre la misma raíz al mismo tiempo.

**Replay completo en Airflow**, sin tocar `data/`: el override monta `data-airflow/` como raíz y `data/raw` en solo lectura.

```bash
docker compose -p medallion-replay -f docker-compose.yml -f docker-compose.replay.yml up -d
docker compose -p medallion-replay -f docker-compose.yml -f docker-compose.replay.yml     exec airflow-scheduler airflow dags unpause medallion_diario
```

**Replay completo en números** (2026-12-06, Docker Desktop sobre Windows): 774 corridas en `success` sin un solo reintento, en 6 h 09 min (de 18 s por día al principio a 34 s al final, a medida que crece Gold). Silver y Gold terminan en el último día, y Gold es idéntico, fila por fila, al construido con full refresh. El replay encontró además un bug que los tests no veían: el primer día de Olist no tiene reviews y Silver lo tomaba por "Bronze no ingerido" (ADR 0043).

![Vista Grid de Airflow después del replay: las tasks bronze, silver y gold de cada día en success](docs/img/airflow-grid-replay.png)

### Variables de entorno

Ninguna es obligatoria para correr el pipeline: los parámetros viven en [`config/pipeline.yaml`](config/pipeline.yaml). `docker compose` lee `.env` si existe (plantilla en [`.env.example`](.env.example)) y lo pasa a los contenedores.

| Variable | La lee | Si no está definida | Para qué |
| --- | --- | --- | --- |
| `PIPELINE_CONFIG` | Los comandos del pipeline y el DAG | `config/pipeline.yaml` (en la imagen, `/opt/medallion/config/pipeline.yaml`) | Usar otro YAML de configuración |
| `PIPELINE_STORAGE_ROOT` | Los comandos del pipeline | Manda `storage.root` del YAML | Cambiar la raíz de almacenamiento de las capas |
| `AIRFLOW_UID` | `docker compose` | `50000` | UID de los contenedores; en Linux, `id -u`, para que los archivos de `data/` y `logs/` sean tuyos |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | `airflow-init` | `admin` / `admin` | Usuario de la UI de Airflow |
| `PIPELINE_ALERTS_ENABLED` | El DAG | Manda `orchestration.alerts.enabled` del YAML (`false`) | `true` o `false`: alertas por correo (ADR 0042) |
| `PIPELINE_ALERT_EMAIL` | El DAG | Obligatoria con alertas activas: si falta, el DAG no carga | Destinatario de las alertas |
| `AIRFLOW__SMTP__SMTP_HOST`, `_PORT`, `_USER`, `_PASSWORD`, `_MAIL_FROM` | Airflow | Obligatorias con alertas activas: si falta alguna, el DAG no carga | Servidor de correo de las alertas |
| `MEDALLION_AIRFLOW_IMAGE` | `tests/airflow/` | Esos tests se omiten | Imagen de Airflow contra la que corren los escenarios |

## Roadmap y decisiones de arquitectura

El roadmap son las 9 fases de la tabla de "Estado del proyecto", detalladas en [`docs/decisions/plan-fases.md`](docs/decisions/plan-fases.md). Los contratos de datos de las tres capas están en [`docs/schemas.md`](docs/schemas.md), y cada decisión de diseño no trivial queda registrada como ADR en [`docs/decisions/`](docs/decisions/). Algunas de las más relevantes:

- **0004:** Bronze simula la llegada incremental re-emitiendo cada pedido el día de cada cambio de estado.
- **0011:** Bronze guarda todo como texto (*schema-on-read*); la conversión y validación de tipos es de Silver.
- **0012 y 0015:** reprocesar un día reemplaza su partición completa, con escritura atómica por archivo.
- **0014:** `batch_hash` con una serialización canónica sin ambigüedades (prefijo de longitud).
- **0016:** el código se instala como paquete (`medallion`), sin trucos de `PYTHONPATH`.
- **0017 y 0018:** Silver se reconstruye completo "a la fecha D" y oculta lo que todavía no ocurrió (sin *data leakage*).
- **0019:** SCD2 ordenado por etapa, con `valid_from` que nunca retrocede aunque la fuente traiga horas fuera de orden (1.4% de los pedidos).
- **0020:** reviews que llegan antes que su pedido esperan hasta 120 días; después, son huérfanas y detienen el pipeline.
- **0021:** el contrato de Silver se corrigió con datos medidos (reviews muchos a muchos, cuotas en 0, códigos postales con ceros a la izquierda).
- **0022:** montos en `Decimal(18,2)`, con un chequeo de formato que evita el truncado silencioso.
- **0028 y 0029:** Gold se construye sobre una copia y se publica de forma atómica; hechos incrementales con marca de agua.
- **0040 a 0042:** Airflow como calendario diario con un solo escritor, el pipeline en un venv aparte con un contrato por código de salida, y alertas por correo sin sensores.
- **0043:** Bronze escribe la partición de cada día aunque esté vacía, y Silver(D) exige la del día D. La encontró el replay completo en Airflow.

Las convenciones de trabajo del repositorio (git, calidad de código, ADRs) están en [`CLAUDE.md`](CLAUDE.md). La exploración inicial del dataset está en [`notebooks/01_exploracion_olist.ipynb`](notebooks/01_exploracion_olist.ipynb).

## Fuentes de datos y créditos

Este proyecto ha sido posible gracias a la disponibilidad de datos abiertos.

- **Dataset:** [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), publicado en Kaggle por Olist bajo licencia [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/) — ~100 mil pedidos reales de 2016 a 2018 en 9 tablas relacionadas (pedidos, items, pagos, reseñas, clientes, productos, vendedores, geolocalización y traducción de categorías), usadas como fuente cruda del pipeline (`data/raw/`, fuera de git: los datos no se redistribuyen).

Agradecemos a esta plataforma por facilitar el acceso a esta información para fines educativos y de portafolio.

## Licencia

Distribuido bajo licencia [MIT](LICENSE). El dataset conserva su propia licencia (ver sección anterior).

---

_Proyecto de portafolio personal — no reutiliza código ni datos de ningún proyecto profesional o propiedad de terceros._
