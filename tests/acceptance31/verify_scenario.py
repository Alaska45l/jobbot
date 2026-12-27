#!/usr/bin/env python3
"""Verify the synthetic fixture through the real local search service."""

from __future__ import annotations

import asyncio
import json
import os
import socket
import sqlite3
import sys
from datetime import date
from pathlib import Path


def main(root: Path) -> None:
    root = root.expanduser().resolve()
    try:
        socket.getaddrinfo("example.test", 443)
    except OSError as exc:
        if "resolución externa bloqueada" not in str(exc):
            raise
    else:
        raise AssertionError("El guard de red no bloqueó una resolución externa.")
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    paths = manifest["paths"]
    home = Path(paths["home"])
    os.environ.update({
        "PYTHON_DOTENV_DISABLED": "1",
        "HOME": str(home),
        "XDG_CONFIG_HOME": str(home / ".config"),
        "XDG_CACHE_HOME": str(home / ".cache"),
        "TMPDIR": paths["temporary"],
        "JOBBOT_DB_PATH": paths["catalog_db"],
        "CIT_DB_PATH": paths["cit_db"],
        "JOBBOT_CANDIDATE_FILE": paths["candidate"],
        "ATICMA_FILE": paths["aticma"],
        "JOBBOT_SEARCH_SOURCES": "CIT,Web,ATICMA",
    })

    from jobbot.search import paths as search_paths, search
    from jobbot.search_refresh import refresh

    cit_db, catalog_db, cache_db = search_paths()
    for path in (cit_db, catalog_db, cache_db):
        if not path.resolve().is_relative_to(root):
            raise AssertionError(f"La ruta de datos quedó fuera del escenario: {path}")
    if cache_db.resolve() != Path(paths["search_cache"]).resolve():
        raise AssertionError("El generador no preparó la caché leída por search.search().")
    if cache_db.name != "jobbot-search.sqlite":
        raise AssertionError(f"Nombre inesperado de caché: {cache_db.name}")

    # Both refreshes are local: Web has no configured sites and ATICMA has no URLs.
    asyncio.run(refresh(only="Web"))
    asyncio.run(refresh(only="ATICMA"))

    result = search(q="caja, reposición", city="", today=date.today())
    by_role = {item["role"].casefold(): item for item in result["items"]}
    caja = next((item for role, item in by_role.items() if "caja" in role), None)
    reposicion = next((item for role, item in by_role.items() if "repos" in role), None)
    assert caja is not None, f"No apareció Caja. Resultado: {result}"
    assert reposicion is not None, f"No apareció Reposición. Resultado: {result}"
    assert "CIT" in caja["sources"]
    assert "Web" in reposicion["sources"]
    assert caja["shift"] == "Completa" and "Mar del Plata" in caja["location"]
    assert reposicion["shift"] == "Parcial" and "Batán" in reposicion["location"]
    assert any("Web · Sin sitios configurados" in warning for warning in result["warnings"]), result["warnings"]

    cit_filtered = search(q="caja", city="Mar del Plata", source="CIT", shift="Completa", today=date.today())
    web_filtered = search(q="reposición", city="Batán", source="Web", shift="Parcial", today=date.today())
    assert cit_filtered["total"] == 1 and "Caja" in cit_filtered["items"][0]["role"]
    assert web_filtered["total"] == 1 and "repos" in web_filtered["items"][0]["role"].casefold()

    companies = search(section="companies", city="", today=date.today())
    assert any(item["employer"] == "Cooperativa Horizonte Sintética" and not item["role"] for item in companies["items"]), companies

    with sqlite3.connect(cache_db) as db:
        source, error, items = db.execute(
            "SELECT source, error, items FROM public_search WHERE source='Web'"
        ).fetchone()
    cached_roles = [entry["role"] for entry in json.loads(items)]
    assert source == "Web" and error == "Sin sitios configurados."
    assert any("repos" in role.casefold() for role in cached_roles), cached_roles
    with sqlite3.connect(cit_db) as db:
        assert db.execute("SELECT COUNT(*) FROM cit_attempts").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM cit_outbox").fetchone()[0] == 0

    print("OK: search.search mostró Caja/CIT y Reposición/Web tras fallo Web; filtros fuente/jornada/localidad pasaron.")
    print("OK: el estado informó 'Sin sitios configurados' y conservó la entrada Web anterior.")
    print("OK: ATICMA se actualizó localmente y apareció como empresa sin vacante.")
    print("OK: resolución externa bloqueada; rutas temporales; CIT tiene 0 intentos y 0 borradores.")
    print(f"Caché efectiva: {cache_db}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Uso: verify_scenario.py DIRECTORIO_TEMPORAL")
    main(Path(sys.argv[1]))
