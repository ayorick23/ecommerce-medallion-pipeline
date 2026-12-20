"""Las consultas de negocio de ``docs/consultas/`` corren sobre el Gold del fixture.

Son SQL plano sobre ``warehouse.duckdb``: si un mart cambia de nombre o de
columnas, este test falla en lugar de dejar la documentación rota.
"""

from pathlib import Path

import duckdb

from tests.integration.gold.conftest import GoldEnv

CONSULTAS = sorted((Path(__file__).parents[3] / "docs" / "consultas").glob("*.sql"))


def _run(env: GoldEnv, consulta: Path) -> list[tuple[object, ...]]:
    with duckdb.connect(str(env.warehouse), read_only=True) as con:
        return con.sql(consulta.read_text(encoding="utf-8")).fetchall()


def test_there_are_queries_to_check() -> None:
    assert len(CONSULTAS) >= 5


def test_every_query_runs_on_gold(gold_env: GoldEnv) -> None:
    failures = {}
    for consulta in CONSULTAS:
        try:
            _run(gold_env, consulta)
        except duckdb.Error as error:
            failures[consulta.name] = str(error)
    assert failures == {}


def test_scd2_query_sees_the_customer_who_moved(gold_env: GoldEnv) -> None:
    """``u1`` compra en SP, en RJ y vuelve a SP: su compra en RJ cambia de estado."""
    (consulta,) = [c for c in CONSULTAS if c.name.startswith("05_")]
    estados = {row[0] for row in _run(gold_env, consulta)}
    assert estados == {"SP", "RJ"}
