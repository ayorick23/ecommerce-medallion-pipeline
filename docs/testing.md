# Tests: estrategia y matriz de casos borde

Cómo se prueba el pipeline y dónde está probado cada caso borde del
entregable de la Fase 6 (`docs/decisions/plan-fases.md`). Los tests prueban
propiedades (que un día no conoce el futuro, que el incremental da lo mismo
que el full refresh) con fixtures pequeños y sintéticos. No se limitan a
comprobar que el código "corra sin error".

## Niveles

| Nivel | Carpeta | Qué prueba | Tiempo |
| --- | --- | --- | --- |
| Unitario | `tests/unit/` (espejo de `src/medallion/`) y `tests/unit/dags/` | Funciones puras con DataFrames Polars sintéticos; la lógica del DAG sin Airflow | ~1 min |
| Integración | `tests/integration/` | Las capas encadenadas sobre CSV sintéticos, día por día; Gold con dbt real | ~6 min |
| Gold en dbt | `dbt/models/*/_*.yml`, `dbt/tests/` | Unit tests de dbt por caso de diseño, contratos y tests de datos (ADR 0036) | dentro de cada `gold-build` |
| Airflow real | `tests/airflow/` | El DAG en la imagen: calendario, fallos, reintentos, rebobinado y alertas | ~13 min, job aparte en la CI |

`uv run pytest` corre todo menos `tests/airflow/`, que necesita la imagen
(`MEDALLION_AIRFLOW_IMAGE`, ver CLAUDE.md). La CI reporta la cobertura de
código (`pytest-cov`) sin umbral mínimo (Fase 6).

## Matriz de casos borde

Cada celda cita el test que prueba el caso, o explica por qué el caso no
aplica en esa capa. Un test (`tests/docs/test_matriz_casos_borde.py`)
verifica que cada test y cada archivo citados existan, así que esta tabla no
se desactualiza en silencio.

### Batch vacío

| Capa | Dónde | Qué se prueba |
| --- | --- | --- |
| Bronze | `tests/unit/bronze/test_ingest.py::test_day_without_source_rows_writes_empty_partitions`, `tests/unit/bronze/test_storage.py::test_empty_batch_writes_an_empty_partition_with_its_schema`, `tests/unit/bronze/test_hashing.py::test_empty_batch_hashes_only_the_header` | Un día sin filas escribe su partición vacía, con esquema (ADR 0043), y tiene un hash estable |
| Silver | `tests/unit/silver/test_read.py::test_a_day_with_only_an_empty_partition_gives_an_empty_table`, `tests/integration/test_silver_build.py::test_day_by_day_with_bronze_only_up_to_the_day` | Una partición vacía se lee como tabla vacía; Silver se construye día por día aunque una tabla no tenga filas todavía |
| Gold | `tests/integration/gold/test_gold_properties.py::test_an_empty_fact_does_not_block_later_incremental_loads` | Un hecho que arranca vacío no bloquea las cargas incrementales siguientes (macro `marca_de_agua`, ADR 0029) |
| Orquestación | No aplica | Para el DAG, un día sin filas es un día más: cada capa lo resuelve (filas de arriba) y sale con código 0. El replay completo de la Fase 5 corrió los 28 primeros días sin reviews (ADR 0043) |

### Duplicados

| Capa | Dónde | Qué se prueba |
| --- | --- | --- |
| Bronze | `tests/unit/bronze/test_routing.py::test_several_events_same_day_emit_a_single_row`, `tests/unit/bronze/test_routing.py::test_parent_with_two_purchase_days_fails` | Varios eventos del mismo pedido en un día dan una fila; un pedido con dos días de compra frena la ingesta |
| Silver | `tests/unit/silver/test_validation.py::test_a_duplicated_primary_key_reports_every_row_involved`, `tests/unit/silver/test_orders.py::test_reemissions_collapse_into_one_order`, `tests/unit/silver/test_orders.py::test_conflicting_reemissions_are_not_collapsed` | Una PK duplicada frena Silver y reporta cada fila; las re-emisiones de Bronze se colapsan solo si coinciden |
| Gold | `tests/integration/gold/test_gold_properties.py::test_corrupted_silver_fails_and_leaves_gold_intact` (caso `grano`), tests `unique` y `unique_combination_of_columns` de `dbt/models/marts/_marts.yml` | Una línea de pedido duplicada rompe el grano de `fct_pedidos`, `dbt build` falla y Gold queda intacto |
| Orquestación | No aplica | Un día se procesa una sola vez gracias a `max_active_runs=1` y la escritura atómica; reprocesarlo es idempotente: `tests/integration/test_bronze_replay.py::test_replay_of_three_days_and_reprocessing_is_idempotent` |

### Columnas faltantes

| Capa | Dónde | Qué se prueba |
| --- | --- | --- |
| Bronze | `tests/unit/bronze/test_ingest.py::test_a_source_without_a_routing_column_is_a_source_error`, `tests/unit/bronze/test_ingest.py::test_extra_source_columns_reach_bronze_untouched` | Falta una columna de ruteo: `SourceError`. Las columnas extra pasan intactas (ADR 0044) |
| Silver | `tests/unit/silver/test_parsing.py::test_a_missing_column_is_a_failure_and_the_column_comes_back_null`, `tests/integration/test_silver_properties.py::test_each_rule_stops_the_build_without_writing` (caso `columna-faltante`) | Falta una columna del contrato: Silver la reporta y no escribe |
| Gold | No aplica | Gold lee solo un Silver publicado con manifiesto, que cumple su contrato (ADR 0023, 0024). Los contratos de dbt (`contract: enforced` en `dbt/dbt_project.yml`) protegen las columnas de los marts contra errores del propio SQL |
| Orquestación | `tests/unit/test_orchestration.py::test_module_exit_codes_as_seen_by_airflow` | Sin los CSV fuente, la task de Bronze sale con código 3 y no se reintenta |

### Tipos inválidos

| Capa | Dónde | Qué se prueba |
| --- | --- | --- |
| Bronze | `tests/unit/bronze/test_routing.py::test_anchor_day_rejects_values_outside_the_strict_format`, `tests/unit/bronze/test_routing.py::test_malformed_optional_anchor_fails_even_if_other_anchor_matches`, `tests/unit/bronze/test_ingest.py::test_an_unreadable_source_is_a_source_error` | Bronze guarda texto (ADR 0011), pero un ancla con formato inválido no se puede ubicar en el tiempo y frena la ingesta; un CSV ilegible es `SourceError` |
| Silver | `tests/unit/silver/test_parsing.py::test_money_is_exact_and_rejects_more_than_two_decimals`, `tests/unit/silver/test_parsing.py::test_timestamps_need_the_exact_format_and_a_valid_date`, `tests/unit/silver/test_parsing.py::test_zip_codes_keep_leading_zeros_and_need_five_digits`, `tests/unit/silver/test_parsing.py::test_integers_accept_a_sign_but_not_decimals`, `tests/unit/silver/test_parsing.py::test_coordinates_reject_scientific_notation` | Cada tipo del contrato rechaza los valores que no puede convertir sin pérdida |
| Gold | `tests/integration/gold/test_gold_properties.py::test_corrupted_silver_fails_and_leaves_gold_intact` (caso `rango`) | Los tipos llegan garantizados desde Silver; los valores fuera de rango (precio negativo) los frena `accepted_range` |
| Orquestación | No aplica | La orquestación no lee datos: pasa la fecha D y traduce el código de salida |

### Disparo de fail-fast

| Capa | Dónde | Qué se prueba |
| --- | --- | --- |
| Bronze | `tests/unit/bronze/test_routing.py::test_orphan_child_fails`, `tests/unit/bronze/test_routing.py::test_order_without_purchase_timestamp_fails`, `tests/unit/bronze/test_ingest.py::test_every_problem_is_reported_at_once` | Una fila que no se puede ubicar en el tiempo frena la ingesta; los problemas de las fuentes se reportan juntos |
| Silver | `tests/integration/test_silver_properties.py::test_each_rule_stops_the_build_without_writing`, `tests/integration/test_silver_build.py::test_a_failed_validation_writes_nothing_and_keeps_the_previous_silver` | Cada regla de fail-fast frena Silver sin escribir nada y deja el Silver anterior (ADR 0001, 0023) |
| Gold | `tests/integration/gold/test_gold_properties.py::test_corrupted_silver_fails_and_leaves_gold_intact`, `tests/unit/gold/test_build.py::test_dbt_failure_leaves_previous_gold_intact` | Un test de dbt que falla frena la publicación y deja el Gold anterior (ADR 0028) |
| Orquestación | `tests/unit/test_orchestration.py::test_known_errors_exit_deterministic`, `tests/airflow/test_scenarios.py::test_deterministic_failure_is_not_retried_and_stops_the_calendar` | Un fallo de datos sale con código 3, no se reintenta y detiene los días siguientes (ADR 0041) |
