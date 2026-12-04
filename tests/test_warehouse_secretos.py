"""Pruebas de aislamiento stdlib y caracterización de saneamiento de secretos."""

import ast
import os
from pathlib import Path
import subprocess
import sys

from src.warehouse import db as warehouse_db
from src.warehouse.secretos import extraer_secretos_dsn, sanitizar_secreto


RAIZ = Path(__file__).resolve().parents[1]


def test_aislamiento_subproceso_limpio_sin_psycopg_ni_db():
    """Importar src.warehouse y src.warehouse.secretos no carga psycopg ni src.warehouse.db."""
    codigo = (
        "import sys; "
        "import src.warehouse; "
        "from src.warehouse.secretos import extraer_secretos_dsn, sanitizar_secreto; "
        "assert 'psycopg' not in sys.modules, 'psycopg no debe importarse'; "
        "assert 'psycopg_binary' not in sys.modules, 'psycopg_binary no debe importarse'; "
        "assert 'src.warehouse.db' not in sys.modules, 'src.warehouse.db no debe importarse'; "
        "s = extraer_secretos_dsn('postgresql://u:p%40ss@h:5432/d'); "
        "assert s == ('p%40ss', 'p@ss'); "
        "assert 'p@ss' not in sanitizar_secreto('err p@ss', *s)"
    )
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
    proc = subprocess.run(
        [sys.executable, "-c", codigo],
        cwd=str(RAIZ),
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr

    # Verificación estática: tanto __init__.py como secretos.py solo usan stdlib.
    for rel in ("src/warehouse/__init__.py", "src/warehouse/secretos.py"):
        arbol = ast.parse((RAIZ / rel).read_text(encoding="utf-8"))
        for nodo in ast.walk(arbol):
            if isinstance(nodo, ast.Import):
                for alias in nodo.names:
                    raiz_mod = alias.name.split(".")[0]
                    assert raiz_mod in sys.stdlib_module_names, f"{rel} importa {alias.name}"
            elif isinstance(nodo, ast.ImportFrom) and nodo.module:
                raiz_mod = nodo.module.split(".")[0]
                assert raiz_mod in sys.stdlib_module_names, f"{rel} importa {nodo.module}"


def test_caracterizacion_saneamiento_uri_password_codificada_y_pgpassword():
    """Caracteriza extracción y redacción sobre URI, password=, percent-encoding y PGPASSWORD."""
    # 1. Entradas nulas o vacías.
    assert extraer_secretos_dsn(None) == ()
    assert extraer_secretos_dsn("") == ()

    # 2. URI postgresql:// y postgres:// (incluye contraseña codificada en URL).
    dsn_codificado = "postgresql://warehouse:cl%40ve%21%2399@db.interno:5432/riesgo_bancario"
    secretos_uri = extraer_secretos_dsn(dsn_codificado)
    assert secretos_uri == ("cl%40ve%21%2399", "cl@ve!#99")

    texto_uri = (
        f"fallo conectando a {dsn_codificado} y postgres://u:otraClave@localhost/db "
        "detalle literal: cl@ve!#99 y cl%40ve%21%2399"
    )
    limpio_uri = sanitizar_secreto(texto_uri, *secretos_uri)
    assert "cl%40ve%21%2399" not in limpio_uri
    assert "cl@ve!#99" not in limpio_uri
    assert "otraClave" not in limpio_uri
    assert "postgresql://warehouse:***@db.interno:5432/riesgo_bancario" in limpio_uri
    assert "postgres://u:***@localhost/db" in limpio_uri

    # 3. Pares key=value password= (sin comillas, comillas simples con espacio, comillas dobles).
    for dsn_kv, esperado in (
        ("host=127.0.0.1 user=warehouse password=SecSinComillas dbname=riesgo", "SecSinComillas"),
        ("host=127.0.0.1 password='Sec Con Espacios' dbname=riesgo", "Sec Con Espacios"),
        ('host=127.0.0.1 PASSWORD="SecDoble99!" dbname=riesgo', "SecDoble99!"),
    ):
        extraidos = extraer_secretos_dsn(dsn_kv)
        assert extraidos == (esperado,)
        limpio_kv = sanitizar_secreto(f"conn={dsn_kv} raw={esperado}", *extraidos)
        assert esperado not in limpio_kv
        assert "***" in limpio_kv

    # 4. PGPASSWORD= en texto y como secreto explícito (incluyendo None y vacío ignorados).
    pgpass = "MI_PGPASS_SECRETO_2026!"
    limpio_pg = sanitizar_secreto(
        f"env PGPASSWORD={pgpass} literal={pgpass}",
        None,
        "",
        pgpass,
    )
    assert pgpass not in limpio_pg
    assert "PGPASSWORD=***" in limpio_pg

    # 5. Re-exportación intacta desde src.warehouse.db (sin cambio de comportamiento).
    assert warehouse_db.extraer_secretos_dsn is extraer_secretos_dsn
    assert warehouse_db.sanitizar_secreto is sanitizar_secreto
