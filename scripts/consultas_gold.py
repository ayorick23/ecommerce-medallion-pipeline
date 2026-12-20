"""Corre las consultas de ``docs/consultas/`` sobre un Gold e imprime sus resultados en Markdown.

Uso, desde la raíz del repo::

    uv run python scripts/consultas_gold.py data-airflow/gold/warehouse.duckdb

Abre el Gold en solo lectura. La salida es la que se pega en
``docs/consultas/README.md``: una tabla por consulta, con todas sus filas.
"""

import argparse
import sys
from decimal import Decimal
from pathlib import Path

import duckdb

CONSULTAS = Path(__file__).parents[1] / "docs" / "consultas"


def _celda(valor: object) -> str:
    if valor is None:
        return ""
    if isinstance(valor, Decimal):
        return f"{valor:,.2f}"
    if isinstance(valor, int | float):
        return f"{valor:,}"
    return str(valor)


def tabla_markdown(columnas: list[str], filas: list[tuple[object, ...]]) -> str:
    lineas = [
        "| " + " | ".join(columnas) + " |",
        "| " + " | ".join("---" for _ in columnas) + " |",
    ]
    lineas += ["| " + " | ".join(_celda(v) for v in fila) + " |" for fila in filas]
    return "\n".join(lineas)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("warehouse", type=Path, help="ruta a warehouse.duckdb")
    args = parser.parse_args()

    sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[union-attr]
    with duckdb.connect(str(args.warehouse), read_only=True) as con:
        (as_of,) = con.execute("select max(as_of) from _gold_build").fetchone() or (None,)
        print(f"Gold a la fecha {as_of}\n")
        for consulta in sorted(CONSULTAS.glob("*.sql")):
            cursor = con.execute(consulta.read_text(encoding="utf-8"))
            columnas = [d[0] for d in cursor.description]
            print(f"## {consulta.name}\n")
            print(tabla_markdown(columnas, cursor.fetchall()))
            print()


if __name__ == "__main__":
    main()
