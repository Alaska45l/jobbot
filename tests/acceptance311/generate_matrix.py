#!/usr/bin/env python3
"""Create isolated JobBot 3.1.1 layout fixtures with 0, 2, 20 and 100 jobs."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import socket
import sqlite3
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "acceptance31"))
from generate_scenario import generate as generate_base  # noqa: E402

ZONE = ZoneInfo("America/Argentina/Buenos_Aires")
COUNTS = (0, 2, 20, 100)


def configure(root: Path) -> dict[str, str]:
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
    return p


def add_cit(path: Path, first: int, count: int) -> None:
    from jobbot.cit.extract import Notice
    from jobbot.cit.source import Post
    from jobbot.cit.store import Store

    store = Store(path)
    now = int(datetime.now(ZONE).timestamp() * 1_000_000)
    for i in range(first, first + count):
        source_id = f"synthetic-layout-{i:03d}"
        url = f"https://example.test/cit/layout-{i:03d}"
        post = Post(source_id, url, f"Aviso sintético {i:03d}", now + i, now + i, "", ())
        if not store.begin_post(post):
            raise RuntimeError(f"No se pudo iniciar el aviso sintético {i}")
        long = i % 7 == 0
        role = (
            "Reposición, atención al cliente y control integral de stock de salón"
            if long else f"Puesto sintético CIT {i:03d}"
        )
        employer = (
            "Cooperativa de Servicios Comunitarios y Consumo Responsable del Sudeste Bonaerense "
            "Sucursal Demostración Costa Atlántica " + f"{i:03d}"
            if long else f"Empresa CIT sintética {i:03d}"
        )
        has_details = i % 4 != 0
        notice = Notice(
            text=(f"{role}. " + ("Jornada completa. Mar del Plata. " if has_details else "")
                  + f"Registro local sintético {i:03d}."),
            role=role,
            employer=employer,
            profile="CV_Caja_Reposicion" if has_details else "",
            email=f"candidato-{i:03d}@example.test" if has_details else "",
            subject=f"Aviso sintético {i:03d}",
            evidence="Dato sintético completo." if has_details else "Datos de localidad, jornada y contacto incompletos.",
            actionable=True,
        )
        notice_id = store.save_notice(f"layout-fingerprint-{i:03d}", notice, historical=False)
        store.finish_post(post, {notice_id: url})


def create_case(parent: Path, count: int) -> dict[str, object]:
    root = parent / f"vacantes-{count:03d}"
    generate_base(root)
    p = configure(root)
    from jobbot.db.tracking import save_profile
    from jobbot.search import listing, paths as search_paths, search
    from jobbot.search_refresh import refresh, save
    from jobbot.cit.store import Store

    cit_count = 0 if count == 0 else count // 2
    web_count = count - cit_count
    if count == 0:
        with Store(Path(p["cit_db"])).connect() as db:
            db.execute("DELETE FROM cit_post_notices")
            db.execute("DELETE FROM cit_posts")
            db.execute("DELETE FROM cit_notices")
        existing_cit = 0
    else:
        existing_cit = 1
    add_cit(Path(p["cit_db"]), 1000, max(0, cit_count - existing_cit))

    web_entries = []
    for i in range(web_count):
        long = i % 7 == 0
        role = (
            "Reposición, orientación y atención integral a la comunidad en locales de cercanía"
            if long else f"Puesto sintético Web {i:03d}"
        )
        employer = (
            "Asociación Regional de Comerciantes Independientes y Cooperativas de la Costa "
            "Atlántica Argentina · Unidad de Demostración " + f"{i:03d}"
            if long else f"Empresa Web sintética {i:03d}"
        )
        complete = i % 4 != 0
        web_entries.append(listing("Web", {
            "role": role,
            "employer": employer,
            "location": "Batán" if complete else "",
            "shift": "Parcial" if complete else "",
            "channel": "Correo" if complete else "",
            "email": f"vacante-{i:03d}@example.test" if complete else "",
            "evidence": "Entrada sintética con campos completos." if complete else "Descripción sintética incompleta.",
            "source_url": f"https://example.test/web/layout-{i:03d}",
            "published": date.today().isoformat(),
        }))
    cache = search_paths()[2]
    if not cache.resolve().is_relative_to(root.resolve()):
        raise RuntimeError(f"La caché efectiva salió del caso temporal: {cache}")
    # Write the exact local cache first, then simulate a failed source attempt.
    # The failed refresh path intentionally preserves the previous cached rows.
    save(cache, "Web", web_entries, "")
    save(cache, "Web", [], "Sin sitios configurados.")

    # ATICMA remains a synthetic company without a vacancy in every case.
    save(cache, "ATICMA", [], "")
    asyncio.run(refresh(only="ATICMA"))
    save_profile({
        "city": "Mar del Plata",
        "roles": ["Caja", "Reposición"],
        "skills": ["Atención al cliente", "Reposición"],
        "experience_months": 12,
        "shifts": ["Completa", "Parcial"],
        "modalities": ["Presencial"],
        "channels": ["Correo", "Formulario"],
        "availability": ["Inmediata"],
        "weights": {},
    }, db_path=Path(p["catalog_db"]))
    result = search(q="", city="", today=date.today())
    if result["total"] != count:
        raise AssertionError(f"{root.name}: esperado {count}, búsqueda devolvió {result['total']}")
    companies = search(section="companies", city="", today=date.today())
    if companies["total"] != 1 or any(item.get("role") for item in companies["items"]):
        raise AssertionError(f"{root.name}: ATICMA ya no es una empresa sin vacante: {companies}")
    if any(not Path(value).resolve().is_relative_to(root.resolve()) for key, value in p.items()
           if key in {"home", "candidate", "aticma", "catalog_db", "cit_db", "search_cache", "temporary"}):
        raise AssertionError(f"Una ruta del caso salió de su raíz temporal: {p}")
    if os.environ.get("PYTHON_DOTENV_DISABLED") != "1":
        raise AssertionError("python-dotenv no quedó deshabilitado")

    manifest_path = root / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["layout_matrix"] = {
        "expected_visible_vacancies": count,
        "search_reported_total": result["total"],
        "source_counts": {"CIT": cit_count, "Web": web_count, "ATICMA_vacancies": 0},
        "companies_without_vacancy": 1,
        "has_long_employer_and_role_names": count > 0,
        "has_incomplete_records": count > 0,
        "isolated_under_case_root": True,
        "dotenv_disabled": True,
        "workers": 0,
        "send_attempts": 0,
    }
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    launch = (root / "launch-commands.txt").read_text(encoding="utf-8")
    launch = launch.replace("JOBBOT_PORT=18766", "JOBBOT_PORT=18767")
    (root / "launch-commands.txt").write_text(launch, encoding="utf-8")
    return {"root": str(root), **manifest["layout_matrix"]}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path, help="Raíz temporal nueva o vacía")
    args = parser.parse_args()
    parent = args.destination.expanduser().resolve()
    if parent.exists() and any(parent.iterdir()):
        raise SystemExit(f"El destino debe no existir o estar vacío: {parent}")
    parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    parent.chmod(0o700)
    try:
        socket.getaddrinfo("example.test", 443)
    except OSError as exc:
        if "resolución externa bloqueada" not in str(exc):
            raise
    else:
        raise RuntimeError("El guard de red no bloqueó DNS externo")
    results = [create_case(parent, count) for count in COUNTS]
    report = {"synthetic_only": True, "network": "blocked by acceptance31 sitecustomize", "scenarios": results}
    (parent / "matrix.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
