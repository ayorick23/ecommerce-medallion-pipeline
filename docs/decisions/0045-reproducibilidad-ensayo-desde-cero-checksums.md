# 0045 — Reproducibilidad: el repo se valida con un ensayo desde cero y el dataset se verifica por checksums

**Estado:** Aceptada
**Fecha:** 2026-12-14

## Contexto

La Fase 7 pide que otra persona pueda clonar el repo y levantarlo sin
ayuda. Hasta ahora eso se suponía: la CI construye la imagen y corre los
tests, y el replay completo en Airflow de la Fase 5 (774 días, 6 h 09 min)
se hizo sobre el repo de trabajo, con su `data/`, su caché de uv y su
historial de Docker.

El 2026-12-14 se hizo un ensayo en otra máquina: un clon nuevo de `main`
siguiendo el README al pie de la letra. El camino por línea de comandos
(Bronze, Silver y Gold sobre 37 días) y Airflow (10 días en `success`)
funcionaron, pero el ensayo encontró problemas que ningún test veía:

- `bronze-replay` salía con código 1 con la salida redirigida en Windows:
  una `→` del resumen no existe en cp1252.
- La imagen construía el venv con el uv 0.4.29 que trae `apache/airflow`,
  no con el 0.12.3 fijado en el `Dockerfile`: el de Airflow va antes en el
  `PATH`.
- Compose nombra el proyecto por la carpeta: un clon con el mismo nombre,
  en una máquina donde ya corrió el stack, reusa el volumen de Postgres y
  Airflow no arranca de cero.
- El scheduler no tenía healthcheck.

Además, nada comprueba que los CSV de `data/raw/` sean la versión con la
que se midieron las cifras del README. Los datos no se versionan
(ADR 0010) y Bronze valida la estructura de cada fuente (ADR 0044), no su
contenido: un CSV distinto con las mismas columnas pasa y da otras cifras.

## Decisión

- **La reproducibilidad se prueba con un ensayo desde cero**, no se
  supone. Un clon nuevo, con la caché de uv vacía (`UV_CACHE_DIR` apuntando
  a una carpeta nueva), sigue solo el README:
  1. `uv sync`, dataset en `data/raw/` y checksums en `OK`;
  2. `docker compose build` y `up -d`: `airflow-init` termina con 0, y
     Postgres, webserver y scheduler llegan a `healthy`;
  3. `airflow dags backfill` de 2016-09-04 a 2017-01-31 (~150 días, ~1 h),
     con todas las corridas en `success`;
  4. el Gold que dejó Airflow es igual (`compare_warehouses`) al de un
     `gold-build --full-refresh` del mismo día sobre el mismo Silver.

  La bitácora del ensayo (pasos, tiempos y tropiezos) queda en
  `plan-fases.md`. El replay completo de 774 días no se repite.
- **El dataset se verifica por checksums.** El README publica el SHA-256 de
  los 9 CSV en un bloque `sha256sum -c` que se copia y se corre tal cual,
  junto con el comando opcional de la CLI de Kaggle para bajarlos. No hay
  código nuevo en el pipeline.
- **El compose no fija `name:`.** El README explica cómo empezar de cero
  (`docker compose down -v`, y vaciar `data/bronze`, `data/silver` y
  `data/gold`) y por qué dos clones con la misma carpeta comparten la base
  de Airflow.
- **Las variables de entorno se documentan en una tabla del README**:
  variable, quién la lee, qué pasa si no está definida y para qué.
  `.env.example` queda como plantilla. Las internas (`MEDALLION_SILVER_URI`,
  `MEDALLION_GOLD_DB`, `PIPELINE_HOME`) quedan documentadas en el código.
- **Lo que el ensayo encontró se arregla con su verificación:** un test que
  corre `bronze-replay` con `PYTHONIOENCODING=cp1252`; un `Dockerfile` que
  llama a uv por su ruta y falla si `.venv/pyvenv.cfg` no lo creó la
  versión fijada; y el healthcheck del scheduler (`/health`, puerto 8974).

## Alternativas consideradas

- **El replay completo como criterio:** prueba los 774 días, pero cuesta
  ~6 h por ensayo, y el ensayo se repite cada vez que cambian el compose,
  el `Dockerfile` o el README. Los 774 días ya se probaron en la Fase 5; lo
  que faltaba probar era el clon limpio, y eso aparece en los primeros días.
- **El replay completo además del rango corto:** suma 6 h de evidencia que
  no prueba nada nuevo sobre la reproducibilidad.
- **Fijar `name:` en el compose:** el nombre de proyecto deja de depender
  de la carpeta, pero entonces dos clones *siempre* comparten la base de
  Airflow, y el stack que ya existe arrancaría con una base nueva. El choque
  solo aparece con dos copias en la misma máquina, algo que una persona
  nueva no tiene.
- **Documentar las variables solo en `.env.example`:** ya está comentado
  línea por línea, pero no dice quién lee cada variable ni qué pasa si
  falta, y no cubre las que no van en `.env` (`MEDALLION_AIRFLOW_IMAGE`).
- **Un comando de verificación del dataset (`verificar-fuente`):** más
  robusto que un bloque en el README, pero es código nuevo, con tests, para
  algo que `sha256sum -c` ya hace.
- **No verificar el dataset:** la validación de Bronze (ADR 0044) frena un
  CSV con la estructura equivocada, pero no uno con otra versión del
  contenido.

## Por qué

Reproducibilidad es lo que pasa cuando alguien sin el contexto del autor
sigue el README, y eso solo se ve haciéndolo. El ensayo de prueba lo
mostró: dos bugs reales aparecieron en los primeros minutos de un clon
limpio y llevaban fases sin verse. Por eso el criterio mide el camino
completo (clon, build, arranque, corridas y equivalencia), con un rango
que alcanza para recorrerlo y que se puede repetir en una hora. Para el
dataset se eligió lo más simple que lo verifica de verdad: un checksum
cierra el hueco que deja la validación de estructura, sin agregar código.

## Consecuencias

- El ensayo se repite al cerrar la Fase 7 y cada vez que cambien el
  compose, el `Dockerfile` o el README. Cuesta ~1 h de máquina, más el
  build de la imagen (130 s en el ensayo de prueba).
- Si Olist publica otra versión del dataset, los checksums fallan. Hay que
  medir de nuevo las cifras del README y actualizar ambos.
- El bloque de checksums está escrito para `sha256sum` (Linux y Git Bash);
  en macOS se usa `shasum -a 256 -c`. En PowerShell no hay un equivalente de
  una línea.
- El ensayo no mide una máquina sin nada instalado: supone uv, git y
  Docker, que el README pide como requisitos.
- Lo respaldan `test_command_line_output_survives_a_legacy_console_encoding`
  (`tests/integration/test_bronze_replay.py`), la comprobación de
  `pyvenv.cfg` en el `Dockerfile` (vista en rojo con `uv sync` sin ruta) y
  la bitácora del ensayo final en `plan-fases.md`.
