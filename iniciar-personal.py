"""Instancia personal de T.E.R.O. Sólo inicia con una migración explícita."""
import os
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SOURCE = ROOT.parent / "jobbot"
HOME = ROOT / ".jobbot" / "personal"
LIVE = HOME / "activa"
BACKUP = HOME / "previo"
BASES = ("jobbot.db", "jobbot-cit.db")


def verificar(db):
    if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
        raise ValueError("Integridad SQLite")


def copiar(origen, destino):
    destino.mkdir(mode=0o700)
    for name in BASES:
        with closing(sqlite3.connect((origen / name).as_uri() + "?mode=ro", uri=True)) as src:
            with closing(sqlite3.connect(destino / name)) as dst:
                src.backup(dst)
                verificar(dst)


ORIGINS = "JOBBOT_PUBLIC_ORIGINS_FILE"
PERIODIC = "JOBBOT_PUBLIC_ORIGINS_PERIODIC"
FUENTES = ("JOBBOT_SEARCH_SOURCES", "ATICMA_FILE", "JOBBOT_WEB_SITES", ORIGINS, PERIODIC)


def configurar_fuentes():
    from dotenv import dotenv_values

    # Sólo las opciones del buscador. Nunca inferir sitios del catálogo personal.
    for folder in (ROOT, SOURCE):
        settings = dotenv_values(folder / ".env", interpolate=False)
        for key in FUENTES:
            value = settings.get(key)
            if value is None or key in os.environ:
                continue
            if key in {"ATICMA_FILE", ORIGINS} and value:
                value = str(folder / Path(value).expanduser())
            os.environ[key] = value
    local_verification = False
    if ORIGINS not in os.environ:
        try:
            with (HOME / "verificar-origenes").open("rb") as option:
                local_verification = option.read(4) in {b"1", b"1\n", b"1\r\n"}
        except FileNotFoundError:
            pass
        if local_verification:
            os.environ[ORIGINS] = str(HOME / "origenes-jb003.json")

    selected = os.environ.get("JOBBOT_SEARCH_SOURCES")
    allowed = None if selected is None else {s.strip().lower() for s in selected.split(",")}
    sources = ["cit"]
    # El catálogo personal sólo consulta la lista explícita, sin ampliar sitios.
    os.environ["JOBBOT_WEB_DISCOVERY"] = "0"
    if local_verification:
        # El cotejo periódico lee las entradas verify sin habilitar fuentes de importación.
        os.environ["JOBBOT_SEARCH_SOURCES"] = "cit"
        return
    if os.getenv(ORIGINS):
        from jobbot.scraper.public_origins import load_origins

        origins, _ = load_origins()
        approved = {origin.source.lower() for origin in origins if not origin.block}
        sources.extend(source for source in ("web", "aticma") if source in approved and (
            allowed is None or source in allowed
        ))
    elif os.getenv("JOBBOT_WEB_SITES", "").strip() and (
        allowed is None or "web" in allowed
    ):
        sources.append("web")
    if not os.getenv(ORIGINS) and os.getenv("ATICMA_FILE") and (allowed is None or "aticma" in allowed):
        sources.append("aticma")
    os.environ["JOBBOT_SEARCH_SOURCES"] = ",".join(sources)


def configurar():
    from dotenv import dotenv_values
    configurar_fuentes()
    periodic = bool(os.getenv(ORIGINS)) and os.getenv(PERIODIC, "1") == "1"
    config = dotenv_values(SOURCE / ".env", interpolate=False)
    for key in ("SMTP_HOST", "SMTP_PORT", "SMTP_USER", "SMTP_PASS", "SENDER_NAME", "GITHUB_USER"):
        if config.get(key):
            os.environ[key] = config[key]
        else:
            os.environ.pop(key, None)
    os.environ.update(
        PYTHON_DOTENV_DISABLED="1",
        JOBBOT_DB_PATH=str(LIVE / BASES[0]), CIT_DB_PATH=str(LIVE / BASES[1]),
        JOBBOT_CV_STORE_PATH=str(LIVE / ".jobbot-cv/profiles.json"),
        JOBBOT_CANDIDATE_FILE=str(SOURCE / ".jobbot/candidato.json"),
        JOBBOT_CANDIDATE_PHOTO=str(SOURCE / "cvs/perfil.webp"),
        JOBBOT_MANUAL_SINGLE_ATTEMPT="1",
        JOBBOT_PUBLIC_ORIGINS_PERIODIC="1" if periodic else "0",
    )


def main():
    os.umask(0o077)
    os.chdir(ROOT)
    if sys.argv[1:] == ["--iniciar"]:
        import subprocess
        return subprocess.call([
            "systemd-run", "--user", "--collect", "--unit=tero-personal",
            *("--setenv=" + key for key in FUENTES if key in os.environ),
            "-p", "StandardOutput=null", "-p", "StandardError=null",
            "-p", "UMask=0077", "-p", "LimitCORE=0",
            str(ROOT / ".venv/bin/python"), str(Path(__file__).resolve()), "--servir",
        ])
    if sys.argv[1:] == ["--recuperar"]:
        # Nunca reemplazar historial, borradores o confirmaciones posteriores.
        copiar(BACKUP, HOME / "recuperada")
        return 0
    if sys.argv[1:] == ["--actualizar-cit"]:
        import logging
        logging.disable(logging.CRITICAL)
        if not (LIVE / BASES[1]).is_file():
            raise SystemExit("Falta la base personal.")
        os.environ.update(PYTHON_DOTENV_DISABLED="1", JOBBOT_CANDIDATE_FILE="",
                          JOBBOT_DB_PATH=str(LIVE / BASES[0]))
        from jobbot.cit.ocr import check_ocr
        from jobbot.cit.service import sync
        from jobbot.cit.store import Store
        check_ocr()
        sync(Store(LIVE / BASES[1]))
        print("CIT actualizado.")
        return 0
    if sys.argv[1:] == ["--migrar"]:
        HOME.mkdir(parents=True, exist_ok=True, mode=0o700)
        if LIVE.exists() or BACKUP.exists():
            raise SystemExit("Ya hay datos personales. No se sobrescribieron.")
        copiar(SOURCE, BACKUP)
        copiar(BACKUP, LIVE)
    elif sys.argv[1:] != ["--servir"]:
        raise SystemExit("Usá --iniciar o, sólo la primera vez, --migrar.")
    configurar()
    for name in BASES:
        with closing(sqlite3.connect((LIVE / name).as_uri() + "?mode=ro", uri=True)) as db:
            verificar(db)
            if name == BASES[1] and db.execute(
                "SELECT 1 FROM cit_outbox WHERE status IN ('pendiente','enviando') LIMIT 1"
            ).fetchone():
                raise SystemExit("Cola previa pendiente de revisión. Despacho detenido.")
    from jobbot.db.manager import init_db
    from jobbot.cit.store import Store
    init_db()
    Store(LIVE / BASES[1]).init()
    if sys.argv[1] == "--migrar":
        return 0
    os.execv(sys.executable, [sys.executable, "-m", "jobbot", "--cit-serve",
             "--sin-trabajadores", "--despacho-manual", "--cit-port", "8766"])


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        sys.exit("No se pudo iniciar T.E.R.O. " + type(exc).__name__)
