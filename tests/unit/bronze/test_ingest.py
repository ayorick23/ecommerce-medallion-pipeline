from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
import pytest

from medallion.bronze.hashing import batch_hash
from medallion.bronze.ingest import SourceError, TableResult, ingest_day, load_sources
from medallion.bronze.storage import partition_path, snapshot_path
from medallion.bronze.tables import EVENT_TABLES, REFERENCE_TABLES, REQUIRED_SOURCE_COLUMNS
from medallion.common.config import PipelineConfig

D15, D16, D17 = date(2017, 3, 15), date(2017, 3, 16), date(2017, 3, 17)
INGESTED_AT = datetime(2026, 9, 24, 12, 0, tzinfo=UTC)


def _text(data: dict[str, list[str | None]]) -> pl.DataFrame:
    return pl.DataFrame(data, schema=dict.fromkeys(data, pl.String))


def _sources() -> dict[str, pl.DataFrame]:
    """o1: compra y aprobación el 15, carrier el 16, entrega el 17. o2: solo compra el 16."""
    return {
        "orders": _text(
            {
                "order_id": ["o1", "o2"],
                "order_purchase_timestamp": ["2017-03-15 10:00:00", "2017-03-16 09:00:00"],
                "order_approved_at": ["2017-03-15 11:00:00", None],
                "order_delivered_carrier_date": ["2017-03-16 08:00:00", None],
                "order_delivered_customer_date": ["2017-03-17 18:00:00", None],
            }
        ),
        "order_items": _text({"order_id": ["o1", "o1", "o2"], "order_item_id": ["1", "2", "1"]}),
        "order_payments": _text({"order_id": ["o1", "o2"], "payment_sequential": ["1", "1"]}),
        "order_reviews": _text(
            {
                "review_id": ["r1"],
                "order_id": ["o1"],
                "review_creation_date": ["2017-03-17 00:00:00"],
            }
        ),
        "customers": _text({"customer_id": ["c1"]}),
        "products": _text({"product_id": ["p1"]}),
        "sellers": _text({"seller_id": ["s1"]}),
        "geolocation": _text({"geolocation_zip_code_prefix": ["01037"]}),
        "category_translation": _text({"product_category_name": ["beleza_saude"]}),
    }


def _config(root: Path) -> PipelineConfig:
    return PipelineConfig(
        storage_root=str(root),
        sources={t: f"{t}.csv" for t in (*EVENT_TABLES, *REFERENCE_TABLES)},
        early_arriving_grace_days=120,
    )


def _actions(results: list[TableResult]) -> dict[str, tuple[str, int]]:
    return {r.table: (r.action, r.rows) for r in results}


def _partition(root: Path, table: str, dia: date) -> pl.DataFrame:
    return pl.read_parquet(partition_path(str(root / "bronze"), table, dia))


def _snapshot(root: Path, table: str) -> pl.DataFrame:
    return pl.read_parquet(snapshot_path(str(root / "bronze"), table))


def test_routes_each_event_table_to_its_days(tmp_path: Path) -> None:
    sources, config = _sources(), _config(tmp_path)

    by_day = {
        dia: _actions(ingest_day(dia, sources, config, INGESTED_AT)) for dia in (D15, D16, D17)
    }

    assert by_day[D15]["orders"] == ("written", 1)  # compra + aprobación: una sola fila
    assert by_day[D16]["orders"] == ("written", 2)  # o1 (carrier) re-emitido + o2 (compra)
    assert by_day[D17]["orders"] == ("written", 1)
    assert [by_day[d]["order_items"] for d in (D15, D16, D17)] == [
        ("written", 2),
        ("written", 1),
        ("empty", 0),
    ]
    assert [by_day[d]["order_reviews"][0] for d in (D15, D16, D17)] == ["empty", "empty", "written"]


def test_event_partition_keeps_source_values_and_lineage(tmp_path: Path) -> None:
    sources = _sources()

    ingest_day(D16, sources, _config(tmp_path), INGESTED_AT)

    stored = _partition(tmp_path, "order_items", D16)
    source_part = stored.select(sources["order_items"].columns)
    assert source_part.rows() == [("o2", "1")]
    assert stored["source_file"].to_list() == ["order_items.csv"]
    assert stored["batch_hash"].to_list() == [batch_hash(source_part)]
    assert stored["ingested_at"].to_list() == [INGESTED_AT]


def test_reference_snapshots_are_written_once_while_the_source_does_not_change(
    tmp_path: Path,
) -> None:
    sources, config = _sources(), _config(tmp_path)

    first = _actions(ingest_day(D15, sources, config, INGESTED_AT))
    second = _actions(ingest_day(D16, sources, config, INGESTED_AT))

    assert all(first[t] == ("written", 1) for t in REFERENCE_TABLES)
    assert all(second[t] == ("unchanged", 1) for t in REFERENCE_TABLES)
    assert _snapshot(tmp_path, "customers")["dia_simulado"].to_list() == [D15]


def test_changed_reference_source_rewrites_its_snapshot(tmp_path: Path) -> None:
    sources, config = _sources(), _config(tmp_path)
    ingest_day(D15, sources, config, INGESTED_AT)

    sources["customers"] = _text({"customer_id": ["c1", "c2"]})
    results = _actions(ingest_day(D16, sources, config, INGESTED_AT))

    assert results["customers"] == ("written", 2)
    assert results["products"] == ("unchanged", 1)
    assert _snapshot(tmp_path, "customers")["dia_simulado"].to_list() == [D16, D16]


def test_reprocessing_a_day_gives_the_same_content_except_ingested_at(tmp_path: Path) -> None:
    sources, config = _sources(), _config(tmp_path)
    ingest_day(D16, sources, config, INGESTED_AT)
    before = _partition(tmp_path, "orders", D16)

    later = datetime(2026, 9, 25, 8, 0, tzinfo=UTC)
    ingest_day(D16, sources, config, later)
    after = _partition(tmp_path, "orders", D16)

    assert after.drop("ingested_at").equals(before.drop("ingested_at"))
    assert after["ingested_at"].unique().to_list() == [later]


def test_day_without_source_rows_writes_empty_partitions(tmp_path: Path) -> None:
    dia = date(2017, 1, 1)
    results = _actions(ingest_day(dia, _sources(), _config(tmp_path), INGESTED_AT))

    assert all(results[t] == ("empty", 0) for t in EVENT_TABLES)
    for table in EVENT_TABLES:
        stored = _partition(tmp_path, table, dia)
        assert stored.height == 0
        # Mismas columnas que un día con filas: Silver las lee juntas.
        assert {"ingested_at", "source_file", "batch_hash"} <= set(stored.columns)


def test_naive_ingested_at_fails_before_writing_anything(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="zona horaria"):
        ingest_day(D15, _sources(), _config(tmp_path), datetime(2026, 9, 24, 12, 0))

    assert not (tmp_path / "bronze").exists()


# --- Fuentes validadas al cargarlas (ADR 0044) ---


def _write_sources(root: Path, sources: dict[str, pl.DataFrame]) -> PipelineConfig:
    """Escribe los CSV fuente donde los busca ``load_sources`` y devuelve la config."""
    raw = root / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    for table, df in sources.items():
        df.write_csv(raw / f"{table}.csv")
    return _config(root)


def test_valid_sources_load_as_text(tmp_path: Path) -> None:
    sources = _sources()
    loaded = load_sources(_write_sources(tmp_path, sources))

    assert set(loaded) == {*EVENT_TABLES, *REFERENCE_TABLES}
    assert all(loaded[t].equals(sources[t]) for t in sources)


def test_a_missing_source_file_is_a_source_error(tmp_path: Path) -> None:
    config = _write_sources(tmp_path, _sources())
    (tmp_path / "raw" / "sellers.csv").unlink()

    with pytest.raises(SourceError, match=r"sellers: no existe .*sellers\.csv"):
        load_sources(config)


def test_a_source_without_header_is_a_source_error(tmp_path: Path) -> None:
    config = _write_sources(tmp_path, _sources())
    (tmp_path / "raw" / "order_payments.csv").write_bytes(b"")

    with pytest.raises(SourceError, match="order_payments: .*no tiene encabezado"):
        load_sources(config)


@pytest.mark.parametrize(
    "content",
    [
        b"order_id,order_item_id\no1,1,extra\n",
        b'order_id,order_item_id\n"o1,1\n',
        b"order_id,order_item_id\no1,\xc3(\n",
    ],
    ids=["fila_con_campos_de_mas", "comilla_sin_cerrar", "no_utf8"],
)
def test_an_unreadable_source_is_a_source_error(tmp_path: Path, content: bytes) -> None:
    config = _write_sources(tmp_path, _sources())
    (tmp_path / "raw" / "order_items.csv").write_bytes(content)

    with pytest.raises(SourceError, match="order_items: .* no se puede leer como CSV"):
        load_sources(config)


@pytest.mark.parametrize(
    ("table", "column"),
    [
        ("orders", "order_id"),
        ("orders", "order_delivered_customer_date"),
        ("order_items", "order_id"),
        ("order_payments", "order_id"),
        ("order_reviews", "review_creation_date"),
    ],
)
def test_a_source_without_a_routing_column_is_a_source_error(
    tmp_path: Path, table: str, column: str
) -> None:
    sources = _sources()
    sources[table] = sources[table].drop(column)

    with pytest.raises(SourceError, match=rf"{table}: faltan columnas .*'{column}'"):
        load_sources(_write_sources(tmp_path, sources))


def test_every_event_table_requires_some_column_and_references_none() -> None:
    # Si se agrega una tabla de eventos, hay que decidir qué columnas usa para rutear.
    assert all(REQUIRED_SOURCE_COLUMNS[t] for t in EVENT_TABLES)
    assert all(REQUIRED_SOURCE_COLUMNS[t] == () for t in REFERENCE_TABLES)


def test_a_source_with_a_lineage_column_is_a_source_error(tmp_path: Path) -> None:
    sources = _sources()
    sources["customers"] = sources["customers"].with_columns(ingested_at=pl.lit("ayer"))

    with pytest.raises(SourceError, match=r"customers: columnas con nombre reservado.*ingested_at"):
        load_sources(_write_sources(tmp_path, sources))


def test_every_problem_is_reported_at_once(tmp_path: Path) -> None:
    sources = _sources()
    sources["orders"] = sources["orders"].drop("order_approved_at")
    config = _write_sources(tmp_path, sources)
    (tmp_path / "raw" / "geolocation.csv").unlink()

    with pytest.raises(SourceError) as error:
        load_sources(config)

    assert "orders: faltan columnas" in str(error.value)
    assert "geolocation: no existe" in str(error.value)


def test_extra_source_columns_reach_bronze_untouched(tmp_path: Path) -> None:
    sources = _sources()
    sources["order_items"] = sources["order_items"].with_columns(columna_nueva=pl.lit("x"))
    config = _write_sources(tmp_path, sources)

    ingest_day(D15, load_sources(config), config, INGESTED_AT)

    stored = _partition(tmp_path, "order_items", D15)
    assert stored["columna_nueva"].to_list() == ["x", "x"]
    assert stored.schema["columna_nueva"] == pl.String
