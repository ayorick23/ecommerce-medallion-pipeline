"""La matriz de casos borde de ``docs/testing.md`` cita tests y archivos que existen (Fase 6)."""

import ast
import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
MATRIZ = REPO / "docs" / "testing.md"
CASOS = (
    "Batch vacío",
    "Duplicados",
    "Columnas faltantes",
    "Tipos inválidos",
    "Disparo de fail-fast",
)
CAPAS = ("Bronze", "Silver", "Gold", "Orquestación")

_TEST = re.compile(r"`(tests/[\w/]+\.py)::(\w+)`")
_RUTA = re.compile(r"`((?:tests|src|dbt|docs|dags)/[\w./-]*)`")


def _secciones(texto: str) -> dict[str, str]:
    partes = re.split(r"^### (.+)$", texto, flags=re.MULTILINE)
    return dict(zip(partes[1::2], partes[2::2], strict=True))


def _funciones(archivo: Path) -> set[str]:
    arbol = ast.parse(archivo.read_text(encoding="utf-8"))
    return {n.name for n in ast.walk(arbol) if isinstance(n, ast.FunctionDef)}


def test_every_case_has_a_row_per_layer() -> None:
    secciones = _secciones(MATRIZ.read_text(encoding="utf-8"))
    assert tuple(secciones) == CASOS
    for caso, cuerpo in secciones.items():
        filas = [
            linea.split("|")[1].strip() for linea in cuerpo.splitlines() if linea.startswith("| ")
        ]
        assert tuple(f for f in filas if f in CAPAS) == CAPAS, caso


def test_every_cited_test_exists() -> None:
    citas = _TEST.findall(MATRIZ.read_text(encoding="utf-8"))
    assert len(citas) > 20  # el regex encuentra las citas: si no, el test no prueba nada
    faltan = [
        f"{archivo}::{nombre}"
        for archivo, nombre in citas
        if not (REPO / archivo).is_file() or nombre not in _funciones(REPO / archivo)
    ]
    assert faltan == []


def test_every_cited_path_exists() -> None:
    rutas = _RUTA.findall(MATRIZ.read_text(encoding="utf-8"))
    assert rutas
    assert [r for r in rutas if not (REPO / r).exists()] == []
