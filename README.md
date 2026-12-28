# E-commerce Medallion Pipeline: Pipeline de Data Engineering con arquitectura Bronze/Silver/Gold

[![CI](https://github.com/ayorick23/ecommerce-medallion-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ayorick23/ecommerce-medallion-pipeline/actions/workflows/ci.yml)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue)](https://www.python.org)
[![uv](https://img.shields.io/badge/managed%20with-uv-de5fe9)](https://docs.astral.sh/uv/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

Pipeline de Data Engineering end-to-end sobre el dataset público de e-commerce de [Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (~100 mil pedidos reales de Brasil, 2016-2018). Simula que dos años de datos llegan **día a día**, como en un sistema real, y los procesa en tres capas: **Bronze** (copia fiel y trazable de la fuente), **Silver** (datos validados y limpios) y **Gold** (modelo dimensional listo para análisis).

El objetivo no es solo mover datos de un lado a otro, sino demostrar las prácticas que hacen confiable a un pipeline en producción: reprocesos idempotentes, linaje a nivel de fila, validación que detiene el pipeline ante datos rotos, modelado dimensional y cada decisión de diseño documentada como ADR.

## Tabla de contenidos

- [E-commerce Medallion Pipeline: Pipeline de Data Engineering con arquitectura Bronze/Silver/Gold](#e-commerce-medallion-pipeline-pipeline-de-data-engineering-con-arquitectura-bronzesilvergold)
  - [Tabla de contenidos](#tabla-de-contenidos)
  - [Problema de negocio](#problema-de-negocio)
  - [Qué hace el pipeline](#qué-hace-el-pipeline)
    - [En cifras](#en-cifras)
  - [Qué no hace (por diseño)](#qué-no-hace-por-diseño)
  - [Arquitectura](#arquitectura)
  - [Stack tecnológico](#stack-tecnológico)
  - [Estructura del repositorio](#estructura-del-repositorio)
  - [Estado del proyecto](#estado-del-proyecto)
  - [Cómo ejecutarlo](#cómo-ejecutarlo)
  - [Roadmap y decisiones de arquitectura](#roadmap-y-decisiones-de-arquitectura)
  - [Fuentes de datos y créditos](#fuentes-de-datos-y-créditos)
  - [Caso de estudio](#caso-de-estudio)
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
- ✅ **Consultas de negocio sobre Gold:** cinco preguntas respondidas con SQL plano, con sus resultados sobre el replay completo: [`docs/consultas/`](docs/consultas/README.md). Por ejemplo, un pedido a tiempo recibe una nota promedio de 4.29 y uno con más de una semana de retraso, menos de 2.

### En cifras

| | |
| --- | --- |
| Días simulados de llegada | 774 (2016-09-04 → 2018-10-17), en Airflow: 774 corridas en `success` sin reintentos |
| Filas en Gold al último día | 112,650 líneas de pedido, 103,886 pagos, 98,410 reseñas |
| Equivalencia | Gold incremental día a día == full refresh, fila por fila |
| Tests | 354 de pytest (93 % de cobertura) + 4 escenarios en Airflow real + 97 tests de datos y 11 unit tests de dbt |
| Decisiones registradas | 45 ADRs |
| Reproducibilidad | Clon limpio → Gold idéntico al full refresh, siguiendo solo la documentación (ADR 0045) |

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

```mermaid
flowchart LR
    raw[("data/raw/*.csv<br/>Olist, inmutable")]
    subgraph airflow["Airflow: medallion_diario, una corrida por día simulado D"]
        direction LR
        bronze["<b>Bronze(D)</b><br/>Polars<br/>copia fiel + linaje"]
        silver["<b>Silver(D)</b><br/>Polars + Pandera<br/>reconstrucción a la fecha D"]
        gold["<b>Gold(D)</b><br/>dbt + DuckDB<br/>star schema"]
        bronze --> silver --> gold
    end
    raw --> bronze
    bronze -.-> bp[("bronze/tabla/<br/>dia_simulado=D/*.parquet")]
    silver -.-> sp[("silver/tabla/*.parquet<br/>+ _manifest.json")]
    gold -.-> gp[("gold/warehouse.duckdb<br/>dim_* / fct_*")]
    gp --> consumo["SQL, notebooks, BI"]
```

- **Bronze** guarda por día lo que llegó, todo como texto y con linaje por fila; reprocesar un día reemplaza su partición de forma atómica.
- **Silver** reconstruye desde Bronze una foto validada de todo lo conocido al cierre de D. Si un dato viola el contrato, no escribe nada y el pipeline se detiene.
- **Gold** corre `dbt build` sobre una copia del warehouse y la publica solo si pasan todos los tests.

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
│   └── docs/              # que la matriz de docs/testing.md cite tests que existen y los enlaces de la documentación
├── config/                # pipeline.yaml: almacenamiento, archivos fuente, plazo de gracia
├── dags/                  # DAG medallion_diario y su lógica pura (medallion_dag/, sin importar medallion)
├── data/                  # raw/ bronze/ silver/ gold/ — fuera de git
├── scripts/               # gold_ventana_real.py (incremental vs full refresh), consultas_gold.py
├── notebooks/             # solo exploración (no forma parte del pipeline)
├── docs/
│   ├── CASE_STUDY.md      # caso de estudio del proyecto
│   ├── operacion.md       # guía completa para correr el pipeline
│   ├── schemas.md         # contratos de datos de las 3 capas
│   ├── testing.md         # estrategia de tests y matriz de casos borde por capa
│   ├── consultas/         # consultas de negocio sobre Gold, con sus resultados
│   ├── assets/            # capturas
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
| 7. Contenerización y reproducibilidad          | ✅ Completado  |
| 8. Documentación y narrativa de portafolio     | ✅ Completado  |

## Cómo ejecutarlo

Requiere [uv](https://docs.astral.sh/uv/) (instala Python 3.12 automáticamente) y, para Airflow, Docker.

```bash
# clonar el repo
git clone https://github.com/ayorick23/ecommerce-medallion-pipeline.git
cd ecommerce-medallion-pipeline

# instalar dependencias y el paquete del proyecto (medallion)
uv sync --all-groups
```

**Dataset:** descargar los 9 CSV de [Olist en Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) en `data/raw/`, con sus nombres originales. Los datos no se versionan; sus checksums para verificar que son los mismos archivos están en la [guía de operación](docs/operacion.md#instalación-y-dataset).

```bash
# un día, capa por capa, sin Airflow
uv run bronze-replay --desde 2016-09-04 --hasta 2016-10-10
uv run silver-build --dia 2016-10-10
uv run gold-dbt deps && uv run gold-build --dia 2016-10-10

# o el calendario completo en Airflow (UI en http://localhost:8080, usuario admin / admin)
docker compose build && docker compose up -d

# tests
uv run pytest
```

La guía completa está en [`docs/operacion.md`](docs/operacion.md): cada capa con sus opciones y salidas, tests y calidad de código, operación de Airflow (fallos, reprocesos, alertas, empezar de cero) y variables de entorno.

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
- **0044:** una fuente inválida (archivo faltante, sin encabezado, sin una columna requerida) es un fallo determinista: Airflow no la reintenta.
- **0045:** el repo se valida con un ensayo desde cero, de un clon limpio a un Gold idéntico al full refresh, y el dataset se verifica por checksums.

Las convenciones de trabajo del repositorio (git, calidad de código, ADRs) están en [`CLAUDE.md`](CLAUDE.md). La exploración inicial del dataset está en [`notebooks/01_exploracion_olist.ipynb`](notebooks/01_exploracion_olist.ipynb).

## Fuentes de datos y créditos

Este proyecto ha sido posible gracias a la disponibilidad de datos abiertos.

- **Dataset:** [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), publicado en Kaggle por Olist bajo licencia [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/) — ~100 mil pedidos reales de 2016 a 2018 en 9 tablas relacionadas (pedidos, items, pagos, reseñas, clientes, productos, vendedores, geolocalización y traducción de categorías), usadas como fuente cruda del pipeline (`data/raw/`, fuera de git: los datos no se redistribuyen).

Agradecemos a esta plataforma por facilitar el acceso a esta información para fines educativos y de portafolio.

## Caso de estudio

Para un resumen del proyecto orientado a quien lo evalúa (problema, decisiones clave, los bugs que encontraron las pruebas, resultados, capturas del sistema en funcionamiento y cómo se trabajó con Claude Code) ver [`docs/CASE_STUDY.md`](docs/CASE_STUDY.md).

## Licencia

Distribuido bajo licencia [MIT](LICENSE). El dataset conserva su propia licencia (ver sección anterior).

---

_Proyecto de portafolio personal — no reutiliza código ni datos de ningún proyecto profesional o propiedad de terceros._
