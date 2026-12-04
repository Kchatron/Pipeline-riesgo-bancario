"""Pruebas de empaquetado Python formal (pyproject.toml, dependencias y entry points)."""

import importlib
from pathlib import Path
import tomllib


RAIZ = Path(__file__).resolve().parents[1]


def _cargar_pyproject() -> dict:
    return tomllib.loads((RAIZ / "pyproject.toml").read_text(encoding="utf-8"))


def test_pyproject_metadatos_build_system_y_ruff_conservado():
    """Verifica [build-system], [project] y que [tool.ruff] se conserva intacto."""
    datos = _cargar_pyproject()
    assert datos["build-system"]["build-backend"] == "setuptools.build_meta"
    assert any(req.startswith("setuptools") for req in datos["build-system"]["requires"])

    proyecto = datos["project"]
    assert proyecto["name"] == "pipeline-riesgo-bancario"
    assert proyecto["version"] == "0.1.0"
    assert proyecto["requires-python"] == ">=3.11"
    assert (RAIZ / proyecto["readme"]).is_file()

    assert datos["tool"]["ruff"]["target-version"] == "py314"
    assert datos["tool"]["ruff"]["lint"]["select"] == ["E4", "E7", "E9", "F"]


def test_dependencias_sincronizadas_con_requirements_y_extras_dev():
    """Las dependencias runtime espejan requirements.txt sin pytest; pytest y ruff viven en [dev]."""
    datos = _cargar_pyproject()
    deps_runtime = datos["project"]["dependencies"]
    deps_dev = datos["project"]["optional-dependencies"]["dev"]

    reqs = [
        linea.strip()
        for linea in (RAIZ / "requirements.txt").read_text(encoding="utf-8").splitlines()
        if linea.strip() and not linea.lstrip().startswith("#")
    ]
    reqs_runtime = [r for r in reqs if not r.startswith("pytest")]
    reqs_pytest = [r for r in reqs if r.startswith("pytest")]

    assert deps_runtime == reqs_runtime
    assert not any(d.startswith("pytest") for d in deps_runtime)
    assert not any(d.startswith("airflow") for d in deps_runtime)
    assert reqs_pytest[0] in deps_dev
    assert any(d.startswith("ruff") for d in deps_dev)


def test_entry_points_y_package_data_resuelven_correctamente():
    """Los tres comandos CLI en [project.scripts] resuelven a callables reales y *.sql existe."""
    datos = _cargar_pyproject()
    scripts = datos["project"]["scripts"]
    assert scripts == {
        "historico-cli": "src.pipeline.historico:main",
        "warehouse-loader": "src.warehouse.loader:main",
        "warehouse-queries": "src.warehouse.queries:main",
    }
    for comando, objetivo in scripts.items():
        modulo_nombre, atributo = objetivo.split(":", 1)
        modulo = importlib.import_module(modulo_nombre)
        funcion = getattr(modulo, atributo, None)
        assert callable(funcion), f"Entry point {comando} no resuelve a callable: {objetivo}"

    pkg_data = datos["tool"]["setuptools"]["package-data"]
    assert pkg_data == {"src.warehouse": ["*.sql"]}
    sqls = sorted(p.name for p in (RAIZ / "src" / "warehouse").glob("*.sql"))
    assert sqls == ["schema.sql", "views.sql"]
