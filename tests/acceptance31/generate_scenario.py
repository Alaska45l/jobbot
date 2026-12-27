#!/usr/bin/env python3
"""Build a disposable, synthetic JobBot 3.1 acceptance workspace."""

from __future__ import annotations

import argparse
import json
import os
import shlex
import stat
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

os.environ["PYTHON_DOTENV_DISABLED"] = "1"

ZONE = ZoneInfo("America/Argentina/Buenos_Aires")
CONTACT = "contacto.sintetico@example.test"


def write_json(path: Path, payload: object, *, private: bool = False) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if private:
        path.chmod(stat.S_IRUSR | stat.S_IWUSR)


def generate(root: Path) -> None:
    root = root.expanduser().resolve()
    if root.exists() and any(root.iterdir()):
        raise SystemExit(f"El destino debe no existir o estar vacío: {root}")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    root.chmod(0o700)
    home = root / "home"
    data = root / "data"
    temporary = root / "tmp"
    home.mkdir(mode=0o700)
    data.mkdir(mode=0o700)
    temporary.mkdir(mode=0o700)
    (home / ".cache").mkdir(mode=0o700)

    candidate = {
        "version": 1,
        "contacto": {
            "nombre": "Alicia Ejemplo",
            "ubicacion": "Mar del Plata, Argentina",
            "email": CONTACT,
            "telefono": "",
            "portfolio": "",
            "github": "",
        },
        "perfiles": [{
            "code": "CV_Caja_Reposicion",
            "title": "Caja y reposición · perfil sintético",
            "summary": "Experiencia de demostración en atención, caja y reposición.",
            "accent": "#234B72",
            "experience": [{
                "name": "Comercio de demostración",
                "period": "2023–2025",
                "detail": "Mar del Plata",
                "points": ["Atención al cliente y cobro en caja", "Reposición y control de góndola"],
            }],
            "education": [{"name": "Secundario completo · dato sintético"}],
            "skills": ["Caja", "Atención al cliente", "Reposición", "Control de stock"],
            "idiomas": "Español nativo",
            "sections": ["experience", "education", "projects", "skills", "idiomas"],
            "show_portfolio": False,
            "show_github": False,
            "show_photo": False,
            "food_handling": False,
            "emphasis": ["Atención al cliente", "Organización"],
        }],
    }
    candidate_path = data / "candidato-sintetico.json"
    write_json(candidate_path, candidate, private=True)

    aticma_path = data / "aticma-sintetico.json"
    write_json(aticma_path, [{
        "empresa": "Cooperativa Horizonte Sintética",
        "descripcion": "Empresa de demostración de Mar del Plata. Sin vacantes publicadas.",
        "ubicacion": "Mar del Plata",
        "sitio_web": "",
        "email": CONTACT,
        "telefono": "",
    }])

    # Import after environment isolation so every generated database lands here.
    os.environ.update({
        "HOME": str(home),
        "XDG_CONFIG_HOME": str(home / ".config"),
        "XDG_CACHE_HOME": str(home / ".cache"),
        "TMPDIR": str(temporary),
        "JOBBOT_DB_PATH": str(data / "catalogo.sqlite"),
        "CIT_DB_PATH": str(data / "cit.sqlite"),
        "JOBBOT_CANDIDATE_FILE": str(candidate_path),
        "ATICMA_FILE": str(aticma_path),
        "JOBBOT_SEARCH_SOURCES": "CIT,Web,ATICMA",
    })
    from jobbot.cit.extract import Notice
    from jobbot.cit.source import Post
    from jobbot.cit.store import Store
    from jobbot.search import listing, paths
    from jobbot.search_refresh import save

    now = datetime.now(ZONE)
    stamp = int(now.timestamp() * 1_000_000)
    cit_path = Path(os.environ["CIT_DB_PATH"])
    store = Store(cit_path)
    store.init()
    post = Post(
        "synthetic-post-2026-001", "https://example.test/cit/synthetic-001",
        "Avisos sintéticos · comercio", stamp - 3600_000_000, stamp - 3600_000_000,
        "Aviso sintético para caja y reposición.", (),
    )
    store.begin_post(post)
    notice_id = store.save_notice("synthetic-fingerprint-001", Notice(
        text=f"Caja en comercio sintético. Jornada completa. Mar del Plata. Contacto: {CONTACT}",
        role="Caja", employer="Comercio de demostración", profile="CV_Caja_Reposicion",
        email=CONTACT, subject="Búsqueda sintética de caja", evidence="Dato creado para aceptación local.",
        reason="", actionable=True,
    ), historical=False)
    store.finish_post(post, {notice_id: post.url})

    cached = listing("Web", {
        "title": "Reposición · búsqueda sintética anterior",
        "company": "Comercio de demostración",
        "location": "Batán",
        "shift": "Parcial",
        "channel": "Correo",
        "email": CONTACT,
        "evidence": "Entrada sintética previa a un fallo de fuente.",
        "source_url": "https://example.test/jobs/synthetic-restock",
        "published": date.today().isoformat(),
    })
    cache_path = paths()[2]
    if not cache_path.resolve().is_relative_to(data.resolve()):
        raise RuntimeError("La ruta efectiva de caché salió del escenario temporal.")
    save(cache_path, "Web", [cached], "")
    save(cache_path, "Web", [], "Fallo simulado de la fuente Web; se conserva la caché anterior.")

    manifest = {
        "synthetic_only": True,
        "external_network_used": False,
        "created_at_local": now.isoformat(timespec="seconds"),
        "paths": {
            "home": str(home), "candidate": str(candidate_path),
            "aticma": str(aticma_path), "catalog_db": str(data / "catalogo.sqlite"),
            "cit_db": str(cit_path), "search_cache": str(cache_path),
            "temporary": str(temporary),
        },
        "fixtures": {
            "cit_managed_notice_id": notice_id,
            "roles": ["Caja", "Reposición"],
            "same_contact": CONTACT,
            "work_conditions": ["Jornada completa · Mar del Plata", "Jornada parcial · Batán"],
            "aticma": "Empresa sin vacante",
            "source_failure": "Web: fallo simulado con caché anterior preservada",
            "profile": "CV_Caja_Reposicion, sintético y compatible con Typst",
            "workers": 0,
            "send_attempts": 0,
        },
    }
    write_json(root / "manifest.json", manifest)
    (root / "launch-commands.txt").write_text(
        "#!/bin/sh\nset -eu\n"
        f"cd {shlex.quote(str(root))}\n"
        "exec env -i PATH=\"$PATH\" HOME=\"$PWD/home\" XDG_CONFIG_HOME=\"$PWD/home/.config\" "
        "PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1 "
        "PYTHONPATH=/home/alaska45l/Projects/jobbot-3.0.1/tests/acceptance31 "
        "JOBBOT_PORT=18766 JOBBOT_SEARCH_SOURCES=CIT,Web,ATICMA "
        "XDG_CACHE_HOME=\"$PWD/home/.cache\" TMPDIR=\"$PWD/tmp\" "
        f"JOBBOT_DB_PATH=\"$PWD/data/catalogo.sqlite\" CIT_DB_PATH=\"$PWD/data/cit.sqlite\" "
        f"ATICMA_FILE=\"$PWD/data/aticma-sintetico.json\" JOBBOT_CANDIDATE_FILE=\"$PWD/data/candidato-sintetico.json\" "
        "/home/alaska45l/Projects/jobbot-3.0.1/iniciar-buscador.sh\n",
        encoding="utf-8",
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path, help="Directorio temporal nuevo o vacío")
    generate(parser.parse_args().destination)


if __name__ == "__main__":
    main()
