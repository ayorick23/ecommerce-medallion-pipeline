"""El comparador de Gold detecta lo que dice detectar.

Todas las pruebas de equivalencia (incremental == full refresh), idempotencia
y atomicidad terminan en ``compare_warehouses(...) == []``: si el comparador
no viera una diferencia, esas pruebas pasarían en falso. Aquí se prueba con
dos ``.duckdb`` chicos que cada tipo de diferencia se reporta.
"""

from collections.abc import Sequence
from pathlib import Path

import duckdb
import pytest

from medallion.gold.compare import compare_warehouses

BASE: tuple[str, ...] = (
    "create table fct (id integer, monto decimal(10, 2), nota varchar)",
    "insert into fct values (1, 10.00, 'a'), (2, 20.00, null)",
    "create table dim (id integer, nombre varchar)",
    "insert into dim values (1, 'x')",
)


def _warehouse(path: Path, statements: Sequence[str]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(path)) as con:
        for sql in statements:
            con.execute(sql)
    return path


@pytest.fixture
def base(tmp_path: Path) -> Path:
    # Mismo nombre de archivo en las dos carpetas, como en las pruebas reales.
    return _warehouse(tmp_path / "a" / "warehouse.duckdb", BASE)


def _other(tmp_path: Path, *extra: str) -> Path:
    return _warehouse(tmp_path / "b" / "warehouse.duckdb", (*BASE, *extra))


def test_identical_warehouses_have_no_differences(tmp_path: Path, base: Path) -> None:
    # Incluye la fila (2, 20.00, NULL): NULL cuenta como igual a NULL.
    assert compare_warehouses(base, _other(tmp_path)) == []


def test_reports_a_different_row(tmp_path: Path, base: Path) -> None:
    other = _other(tmp_path, "update fct set monto = 21.00 where id = 2")

    assert compare_warehouses(base, other) == [
        "fct: 1 filas solo en warehouse.duckdb, 1 filas solo en warehouse.duckdb"
    ]


def test_reports_a_row_duplicated_on_one_side(tmp_path: Path, base: Path) -> None:
    # Multiconjunto: el mismo conjunto de filas con una repetida no es igual.
    other = _other(tmp_path, "insert into dim values (1, 'x')")

    assert compare_warehouses(base, other) == [
        "dim: 0 filas solo en warehouse.duckdb, 1 filas solo en warehouse.duckdb"
    ]


@pytest.mark.parametrize(
    "cambio",
    [
        pytest.param("alter table fct add column extra integer", id="columna-extra"),
        pytest.param("alter table fct rename column nota to comentario", id="nombre"),
        pytest.param("alter table fct alter column id type bigint", id="tipo"),
    ],
)
def test_reports_a_different_schema(tmp_path: Path, base: Path, cambio: str) -> None:
    diffs = compare_warehouses(base, _other(tmp_path, cambio))

    assert len(diffs) == 1
    assert diffs[0].startswith("fct: esquemas distintos")


def test_reports_a_table_present_on_one_side(tmp_path: Path, base: Path) -> None:
    a = _warehouse(tmp_path / "a" / "full.duckdb", BASE)
    b = _warehouse(tmp_path / "b" / "incremental.duckdb", (*BASE, "create table nueva (x integer)"))

    assert compare_warehouses(a, b) == ["nueva: solo en incremental.duckdb"]
    assert compare_warehouses(b, a) == ["nueva: solo en incremental.duckdb"]


def test_ignores_build_metadata_and_views(tmp_path: Path, base: Path) -> None:
    with duckdb.connect(str(base)) as con:
        con.execute("create table _gold_build (built_at varchar, full_refresh boolean)")
        con.execute("insert into _gold_build values ('2026-12-14T10:00', true)")
        con.execute("create view stg as select 1 as x")
    other = _other(
        tmp_path,
        "create table _gold_build (built_at varchar, full_refresh boolean)",
        "insert into _gold_build values ('2026-12-14T11:00', false)",
        "create view stg as select 2 as x",
    )

    assert compare_warehouses(base, other) == []
