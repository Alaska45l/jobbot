"""Orquestación del feed, las postulaciones automáticas y la cola local."""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import sqlite3
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from urllib.error import HTTPError

from dotenv import load_dotenv

from jobbot.cit.application import prepare_draft, review_notice, send, sender_address, suggested_filename, suggested_message
from jobbot.cit.extract import Notice, extract_notice
from jobbot.cit.ocr import ImageUnreadable, Line, check_ocr, read_image
from jobbot.cit.source import FEED, Post, download, read_page
from jobbot.cit.store import DAY, Conflict, Store, now_us
from jobbot.cv.builder import CVCompilationError
from jobbot.cv import profiles as cv_profiles
from jobbot.cv.profiles import PROFILES
from jobbot.db.applications import esta_excluido
from jobbot.db.manager import ruta_base
from jobbot.outreach.mailer import ConfigSMTP

logger = logging.getLogger("jobbot.cit")
SCAN_LIMIT = 100
POLL_INTERVAL = 300
SEND_INTERVAL = 60
DAILY_LIMIT = 12


def profiles_from_env(automatic: bool) -> frozenset[str]:
    if not automatic:
        return frozenset()
    profiles = frozenset(value.strip() for value in os.getenv("CIT_AUTO_PROFILES", "").split(",") if value.strip())
    if not profiles or profiles - PROFILES.keys():
        raise EnvironmentError("CIT_AUTO_PROFILES debe contener códigos de CV válidos separados por comas.")
    return profiles


def _save_asset(store: Store, fingerprint: str, notice: Notice, historical: bool) -> int | None:
    if notice.reason == "Publicidad":
        return None
    return store.save_notice(fingerprint, notice, historical)


def _process_image(store: Store, url: str, historical: bool, observe=None) -> int | None:
    try:
        data = download(url, image=True)
    except HTTPError as exc:
        if exc.code not in (404, 410):
            raise
        if observe:
            observe("unavailable")
        fingerprint = sha256(f"unavailable:{url}".encode()).hexdigest()
        return _save_asset(store, fingerprint, Notice("", reason=f"Imagen original no disponible ({exc.code})"), historical)
    except ValueError as exc:
        if observe:
            observe("unavailable")
        fingerprint = sha256(f"invalid:{url}".encode()).hexdigest()
        return _save_asset(store, fingerprint, Notice("", reason=str(exc)), historical)
    fingerprint = sha256(data).hexdigest()
    existing = store.known(fingerprint)
    if existing is not None:
        if observe:
            observe("reused")
        return existing
    try:
        first, second = read_image(data)
        notice = extract_notice(first, second)
    except ImageUnreadable as exc:
        notice = Notice("", reason=str(exc))
    if observe:
        observe("read" if notice.text.strip() else "unreadable")
    return _save_asset(store, fingerprint, notice, historical)


def _process_post(store: Store, post: Post, historical: bool, stop: Event | None = None) -> None:
    if not store.begin_post(post):
        return
    if post.advertisement:
        store.finish_post(post, {})
        return

    assets = {}
    observe = getattr(store, "observe_image", None)
    retry = False
    for url in post.images:
        if stop is not None and stop.is_set():
            return
        try:
            notice_id = _process_image(store, url, historical, observe)
        except (OSError, RuntimeError, ValueError):
            if observe is None:
                raise
            observe("failed")
            retry = True
            continue
        if notice_id is not None:
            assets.setdefault(notice_id, url)
    # Un pie con instrucciones propias puede representar un aviso distinto.
    # Cada imagen conserva sus instrucciones para evitar cruzar empleadores.
    if post.text or not post.images:
        observe_text = getattr(store, "observe_text", None)
        if observe_text:
            observe_text()
        text = post.text or post.title
        lines = tuple(Line(line.strip()) for line in text.splitlines() if line.strip())
        notice = extract_notice(lines)
        if (not post.images or notice.actionable) and notice.reason != "Publicidad":
            digest = sha256(f"text:{text}".encode()).hexdigest()
            notice_id = store.save_notice(digest, notice, historical)
            assets[notice_id] = ""
    store.finish_post(post, assets)
    if retry:
        raise RuntimeError("Imágenes CIT pendientes de reintento")


def sync(store: Store, stop: Event | None = None) -> int:
    """Revisa el solapamiento de actualizaciones y confirma el cursor tras la última página."""
    cursor = store.cursor()
    floor = (cursor if cursor is not None else now_us() - 6 * DAY * 1_000_000) - DAY * 1_000_000
    newest = cursor or floor
    url = FEED
    pages = set()
    posts: dict[str, Post] = {}
    for _ in range(SCAN_LIMIT):
        if stop is not None and stop.is_set():
            return 0
        if url in pages:
            raise ValueError("La paginación del feed CIT contiene un ciclo")
        pages.add(url)
        entries, next_url = read_page(url)
        if any(a.updated < b.updated for a, b in zip(entries, entries[1:])):
            raise ValueError("El feed CIT dejó de ordenar por fecha de actualización")
        for post in entries:
            if post.updated >= floor and (post.source_id not in posts or post.updated > posts[post.source_id].updated):
                posts[post.source_id] = post
                newest = max(newest, post.updated)
        if not next_url or not entries or entries[-1].updated < floor:
            break
        url = next_url
    else:
        raise RuntimeError("El feed CIT excedió el límite de paginación antes de alcanzar el cursor")

    failures = []
    for post in sorted(posts.values(), key=lambda item: item.updated):
        if stop is not None and stop.is_set():
            return 0
        try:
            _process_post(store, post, historical=cursor is None, stop=stop)
        except (OSError, RuntimeError, ValueError) as exc:
            failures.append(post.url)
            logger.warning("Error procesando una entrada CIT (%s): %s", post.url, type(exc).__name__)
    if failures:
        raise RuntimeError(f"{len(failures)} entradas CIT pendientes de reintento")
    if stop is not None and stop.is_set():
        return 0
    if posts or cursor is not None:
        store.advance(newest)
    return len(posts)


async def sync_async(store: Store) -> int:
    stop = Event()
    try:
        return await asyncio.to_thread(sync, store, stop)
    finally:
        stop.set()


async def queue_automatic(store: Store, profiles: frozenset[str]) -> int:
    profiles = frozenset(code for code in profiles if cv_profiles.perfil_configurado(code))
    if not profiles or not cv_profiles.CANDIDATE_CONFIGURED:
        return 0
    config = ConfigSMTP.from_env()
    sender = sender_address(config.user)
    jobs = await asyncio.to_thread(store.auto_candidates, profiles, DAILY_LIMIT)
    queued = 0
    for notice in jobs:
        if review_notice(notice)["profile"] != notice["profile"]:
            await asyncio.to_thread(store.defer_profile, notice["id"])
            continue
        if await asyncio.to_thread(esta_excluido, notice["email"]):
            continue
        subject, body = suggested_message(notice, notice["profile"], config.sender_name, sender)
        try:
            draft = await prepare_draft(
                notice, name=config.sender_name, sender=sender, recipient=notice["email"],
                profile=notice["profile"], subject=subject, body=body,
                filename=suggested_filename(config.sender_name),
            )
            token = await asyncio.to_thread(store.save_draft, notice["id"], draft, automatic=True)
            queued += bool(token)
        except Conflict:
            continue
        except (CVCompilationError, OSError, ValueError) as exc:
            logger.warning("Aviso CIT %d pendiente de generar el PDF: %s", notice["id"], type(exc).__name__)
    return queued


async def dispatch_once(store: Store, profiles: frozenset[str]) -> bool:
    if not cv_profiles.CANDIDATE_CONFIGURED:
        return False
    config = ConfigSMTP.from_env()
    sender_address(config.user)
    return await asyncio.to_thread(_dispatch_claimed, store, profiles, config)


def _dispatch_claimed(store: Store, profiles: frozenset[str], config: ConfigSMTP) -> bool:
    row = store.claim(profiles, daily_limit=DAILY_LIMIT, interval=SEND_INTERVAL)
    if row is None:
        return False
    notice = store.get_notice(row["notice_id"])
    profile = review_notice(notice)["profile"] if notice else ""
    if (
        not notice or notice["discarded"] or not notice["source_url"] or notice["physical_only"]
        or not cv_profiles.perfil_configurado(row["profile"]) or (profile and profile != row["profile"])
    ):
        store.finish_attempt(row, "rechazado", "Revisá el aviso y generá el CV con el perfil correspondiente.")
        return True
    if esta_excluido(row["recipient"]):
        store.finish_attempt(row, "rechazado", "El destinatario está excluido.")
        return True
    if row["mode"] == "auto":
        current = extract_notice(tuple(Line(line.strip()) for line in notice["text"].splitlines() if line.strip()))
        if (
            not notice["actionable"] or not current.actionable or current.profile != row["profile"]
            or current.email != row["recipient"] or (current.subject and current.subject != row["subject"])
        ):
            store.finish_attempt(row, "rechazado", "El canal, el perfil o la referencia requieren revisión.")
            return True
    try:
        outcome, detail = send(config, row)
    except Exception:
        # El resultado de una excepción fuera del transporte es incierto.
        logger.exception("Excepción durante el envío CIT del aviso %d", row["notice_id"])
        outcome, detail = "incierto", "El envío se interrumpió antes de confirmar su resultado"
    store.finish_attempt(row, outcome, detail)
    logger.info("Aviso CIT %d, envío %s", row["notice_id"], outcome)
    return True


async def collect_forever(store: Store, profiles: frozenset[str], auto_ready: asyncio.Event) -> None:
    while True:
        auto_ready.clear()
        try:
            await asyncio.to_thread(check_ocr)
            total = await sync_async(store)
            queued = await queue_automatic(store, profiles)
            auto_ready.set()
            logger.info("CIT: %d entradas revisadas, %d postulaciones automáticas en cola", total, queued)
        except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
            logger.warning("Sincronización CIT pendiente: %s", exc)
        await asyncio.sleep(POLL_INTERVAL)


async def dispatch_forever(store: Store, profiles: frozenset[str], auto_ready: asyncio.Event) -> None:
    previous_error = None
    while True:
        try:
            if os.getenv("SMTP_HOST") and os.getenv("SMTP_USER") and os.getenv("SMTP_PASS"):
                await dispatch_once(store, profiles if auto_ready.is_set() else frozenset())
            previous_error = None
        except (OSError, ValueError, sqlite3.Error) as exc:
            if str(exc) != previous_error:
                logger.warning("No se pudo procesar la cola CIT: %s", exc)
                previous_error = str(exc)
        await asyncio.sleep(5)


async def _once(store: Store, profiles: frozenset[str]) -> None:
    await asyncio.to_thread(check_ocr)
    total = await sync_async(store)
    queued = await queue_automatic(store, profiles)
    print(f"CIT: {total} entradas revisadas, {queued} postulaciones automáticas en cola.")
    if profiles:
        await dispatch_once(store, profiles)


def resolve_cv_store_path(store_path: Path) -> Path | None:
    """Resolve the private CV store path per instance without modifying disk.

    Explicit ``JOBBOT_CV_STORE_PATH=""`` selects catalog mode (no manager).
    Explicit non-empty ``JOBBOT_CV_STORE_PATH`` uses that exact path.
    Otherwise uses a dedicated ``.jobbot-cv/profiles.json`` directory next to
    the instance databases without touching parent directory permissions or
    importing ``.jobbot/candidato.json``.
    """
    if "JOBBOT_CV_STORE_PATH" in os.environ:
        raw = os.environ["JOBBOT_CV_STORE_PATH"].strip()
        return Path(raw).expanduser() if raw else None
    instance_dir = ruta_base().parent if os.getenv("JOBBOT_DB_PATH") else store_path.parent
    return instance_dir / ".jobbot-cv" / "profiles.json"


def run_cit(args) -> None:
    load_dotenv()
    no_workers = bool(getattr(args, "sin_trabajadores", False))
    manual_dispatch = bool(getattr(args, "despacho_manual", False))
    if no_workers and args.cit_auto:
        raise ValueError("--cit-auto es incompatible con --sin-trabajadores")
    if manual_dispatch and (not no_workers or args.cit_auto):
        raise ValueError("--despacho-manual requiere --sin-trabajadores y es incompatible con --cit-auto")
    profiles = profiles_from_env(args.cit_auto and not no_workers)
    if args.dry_run:
        with TemporaryDirectory(prefix="jobbot-cit-") as directory:
            store = Store(Path(directory) / "preview.sqlite")
            store.init()
            asyncio.run(_once(store, frozenset()))
            page = store.list_notices(1)
            for notice in page[:50]:
                print(f"  {notice['role'] or 'Puesto sin confirmar'} · {notice['reason'] or 'Con instrucciones de postulación'}")
            if len(page) > 50:
                print("  Se muestran los últimos 50 avisos de la simulación.")
        return

    database = os.getenv("CIT_DB_PATH")
    store = Store(Path(database).expanduser() if database else ruta_base().with_name("jobbot-cit.db"))
    store.init()
    if args.cit_sync:
        asyncio.run(_once(store, profiles))
        return

    import uvicorn

    from jobbot.cit.web import create_app

    app_kwargs = {"port": args.cit_port, "start_workers": not no_workers}
    sig_params = inspect.signature(create_app).parameters
    if "cv_store_path" in sig_params:
        app_kwargs["cv_store_path"] = resolve_cv_store_path(store.path)
    if manual_dispatch and "manual_dispatch" in sig_params:
        app_kwargs["manual_dispatch"] = True
    uvicorn.run(
        create_app(store, profiles, **app_kwargs), host="127.0.0.1",
        port=args.cit_port, proxy_headers=False, access_log=False,
    )
