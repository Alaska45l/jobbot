#!/usr/bin/env python3
"""Re-read the synthetic layout matrix through JobBot's real search service."""

from __future__ import annotations

import json
import os
import socket
import sqlite3
import sys
from datetime import date
from pathlib import Path


def main(parent: Path) -> None:
    try:
        socket.getaddrinfo("example.test", 443)
    except OSError as exc:
        if "resolución externa bloqueada" not in str(exc):
            raise
    else:
        raise AssertionError("DNS externo no quedó bloqueado")

    matrix = json.loads((parent / "matrix.json").read_text(encoding="utf-8"))
    from jobbot.search import paths as search_paths, search

    for case in matrix["scenarios"]:
        root = Path(case["root"]).resolve()
        manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
        p = manifest["paths"]
        os.environ.update({
            "PYTHON_DOTENV_DISABLED": "1",
            "HOME": p["home"],
            "XDG_CONFIG_HOME": str(Path(p["home"]) / ".config"),
            "XDG_CACHE_HOME": str(Path(p["home"]) / ".cache"),
            "TMPDIR": p["temporary"],
            "JOBBOT_DB_PATH": p["catalog_db"],
            "CIT_DB_PATH": p["cit_db"],
            "JOBBOT_CANDIDATE_FILE": p["candidate"],
            "ATICMA_FILE": p["aticma"],
            "JOBBOT_SEARCH_SOURCES": "CIT,Web,ATICMA",
        })
        for key in ("home", "candidate", "aticma", "catalog_db", "cit_db", "search_cache", "temporary"):
            if not Path(p[key]).resolve().is_relative_to(root):
                raise AssertionError(f"{root.name}: {key} quedó fuera del caso")
        if any(not path.resolve().is_relative_to(root) for path in search_paths()):
            raise AssertionError(f"{root.name}: search.paths() apunta fuera del caso")
        if search(q="", city="", today=date.today())["total"] != case["expected_visible_vacancies"]:
            raise AssertionError(f"{root.name}: recuento de vacantes cambió")
        companies = search(section="companies", city="", today=date.today())
        if companies["total"] != 1 or any(item.get("role") for item in companies["items"]):
            raise AssertionError(f"{root.name}: ATICMA debe seguir siendo empresa sin vacante")
        for key in ("catalog_db", "cit_db", "search_cache"):
            db = sqlite3.connect(f"file:{p[key]}?mode=ro", uri=True)
            try:
                if db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                    raise AssertionError(f"{root.name}: integridad fallida en {key}")
                if key == "cit_db":
                    for table in ("cit_attempts", "cit_outbox"):
                        if db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] != 0:
                            raise AssertionError(f"{root.name}: {table} no quedó vacía")
            finally:
                db.close()
        print(f"OK {root.name}: {case['expected_visible_vacancies']} vacantes; CIT {case['source_counts']['CIT']}, Web {case['source_counts']['Web']}; rutas aisladas; SQLite ok; cero intentos/borradores")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Uso: verify_matrix.py RAÍZ_TEMPORAL")
    main(Path(sys.argv[1]).expanduser().resolve())
