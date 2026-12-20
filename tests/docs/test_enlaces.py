"""Los enlaces relativos de la documentación apuntan a archivos y secciones que existen (Fase 8).

Mover secciones del README a ``docs/`` y capturas entre carpetas es justo lo
que rompe enlaces sin que nadie lo note. Revisa ``README.md``, ``CLAUDE.md``
y todo ``docs/``: el archivo destino y, si el enlace lleva ``#sección``, que
el destino tenga un encabezado con ese ancla (con las reglas de GitHub).
"""

import re
from pathlib import Path
from urllib.parse import unquote

REPO = Path(__file__).resolve().parents[2]
DOCUMENTOS = sorted(
    [REPO / "README.md", REPO / "CLAUDE.md", *(REPO / "docs").rglob("*.md")],
)

_BLOQUE_CODIGO = re.compile(r"^```.*?^```", re.MULTILINE | re.DOTALL)
_CODIGO_EN_LINEA = re.compile(r"`[^`\n]*`")
_ENLACE_MD = re.compile(r"!?\[[^\]]*\]\(([^)\s]+)\)")
_ENLACE_HTML = re.compile(r"""(?:href|src)="([^"]+)\"""")
_ENCABEZADO = re.compile(r"^#{1,6} (.+)$", re.MULTILINE)


def _sin_codigo(texto: str) -> str:
    return _BLOQUE_CODIGO.sub("", texto)


def _ancla(encabezado: str) -> str:
    """El ancla que GitHub le da a un encabezado: minúsculas, sin puntuación, guiones."""
    texto = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", encabezado).strip().lower()
    texto = re.sub(r"[^\w\- ]", "", texto)
    return texto.replace(" ", "-")


def anclas(documento: Path) -> set[str]:
    vistas: dict[str, int] = {}
    resultado = set()
    for encabezado in _ENCABEZADO.findall(_sin_codigo(documento.read_text(encoding="utf-8"))):
        base = _ancla(encabezado)
        n = vistas.get(base, 0)
        vistas[base] = n + 1
        resultado.add(base if n == 0 else f"{base}-{n}")
    return resultado


def enlaces(documento: Path) -> list[str]:
    texto = _CODIGO_EN_LINEA.sub("", _sin_codigo(documento.read_text(encoding="utf-8")))
    return _ENLACE_MD.findall(texto) + _ENLACE_HTML.findall(texto)


def rotos(documento: Path) -> list[str]:
    resultado = []
    for destino in enlaces(documento):
        if re.match(r"^[a-z]+:", destino):  # https:, mailto:
            continue
        ruta, _, ancla = destino.partition("#")
        archivo = (documento.parent / unquote(ruta)).resolve() if ruta else documento
        if not archivo.exists():
            resultado.append(destino)
        elif ancla and archivo.suffix == ".md" and unquote(ancla) not in anclas(archivo):
            resultado.append(destino)
    return resultado


def test_github_anchor_rules() -> None:
    assert _ancla("Airflow: el pipeline día a día") == "airflow-el-pipeline-día-a-día"
    assert _ancla("5. ¿Qué cambiaría si `dim_cliente` guardara solo la dirección actual?") == (
        "5-qué-cambiaría-si-dim_cliente-guardara-solo-la-dirección-actual"
    )


def test_a_broken_link_is_detected(tmp_path: Path) -> None:
    (tmp_path / "destino.md").write_text("# Una sección\n", encoding="utf-8")
    doc = tmp_path / "doc.md"
    doc.write_text(
        "[bien](destino.md#una-sección) [mal](falta.md) [ancla](destino.md#otra)\n"
        "`[en código](no-cuenta.md)`\n",
        encoding="utf-8",
    )
    assert rotos(doc) == ["falta.md", "destino.md#otra"]


def test_documentation_links_resolve() -> None:
    assert len(DOCUMENTOS) > 40  # README, CLAUDE.md, docs/ y las ADRs
    resultado = {d.relative_to(REPO).as_posix(): rotos(d) for d in DOCUMENTOS}
    assert {doc: lista for doc, lista in resultado.items() if lista} == {}
