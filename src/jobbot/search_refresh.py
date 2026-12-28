"""Explicit public collection. No scanner, mail queue or submission workflow."""

import asyncio
import json
import os
import sqlite3
import threading
from contextlib import closing
from dataclasses import asdict
from datetime import datetime

from .matching import retain_cit_entries, target_key
from .search import _EXTRA_FIELDS, SOURCES, ZONE, catalogue, cit_search_role, columns, connect, listing, paths, text
from .utils.domain import normalize_http_url, url_publicada

_busy = threading.Lock()


class OcrUnavailableError(RuntimeError):
    """Faltan Tesseract o los modelos requeridos para leer imágenes CIT."""


def enabled():
    selected = os.getenv("JOBBOT_SEARCH_SOURCES", "").lower().split(",")
    return [name for name in SOURCES if name.lower() in {s.strip() for s in selected}]


def _decode_items(source, payload):
    items = json.loads(payload)
    if source not in SOURCES or not isinstance(items, list):
        raise ValueError
    template = listing(source, {})
    required = template.keys() - _EXTRA_FIELDS
    allowed_extra = {"fingerprint", "original_roles", "cit_text"} if source == "CIT" else set()
    for item in items:
        if (
            not isinstance(item, dict) or item.get("source") != source
            or not required <= item.keys() or item.keys() - template.keys() - allowed_extra
        ):
            raise ValueError
        for key, expected in template.items():
            value = item.setdefault(key, expected)
            if isinstance(expected, list):
                if not isinstance(value, list) or any(
                    not isinstance(v, str) or v != text(v) for v in value
                ):
                    raise ValueError
            elif key == "experience_months":
                if value is not None and (type(value) is not int or not 0 <= value <= 1200):
                    raise ValueError
            elif not isinstance(value, str) or value != text(value):
                raise ValueError
        if "fingerprint" in item:
            fp = item["fingerprint"]
            if not isinstance(fp, str) or fp != text(fp):
                raise ValueError
        if "cit_text" in item:
            original = item["cit_text"]
            if not isinstance(original, str) or not 0 < len(original) <= 12000:
                raise ValueError
        if "original_roles" in item:
            roles = item["original_roles"]
            if not isinstance(roles, list) or any(
                not isinstance(role, str) or not role or role != text(role) for role in roles
            ):
                raise ValueError
        for key in ("url", "form"):
            item[key] = normalize_http_url(item[key])
        for key in ("published", "detected", "until"):
            if item[key] and datetime.fromisoformat(item[key]).date().isoformat() != item[key]:
                raise ValueError
    return items


def cached(path):
    entries, states = [], {}
    if not path.is_file():
        return entries, states
    try:
        with closing(connect(path)) as db:
            fields = columns(db, "public_search", "source stamp error items last_attempt")
            for row in db.execute(f"SELECT {fields} FROM public_search ORDER BY source"):
                source, stamp, error, payload = (row[key] for key in ("source", "stamp", "error", "items"))
                if source not in SOURCES:
                    continue
                state = states[source] = {
                    "stamp": stamp, "error": error,
                    "last_attempt": row["last_attempt"] if "last_attempt" in row.keys() else stamp,
                }
                try:
                    entries.extend(_decode_items(source, payload))
                except (ValueError, TypeError, RecursionError):
                    state["error"] = "No se pudo leer la copia local de esta fuente."
            if not entries and states and all(state["error"] for state in states.values()):
                if any(state["error"].startswith("No se pudo leer la copia") for state in states.values()):
                    states["Actualización"] = {"stamp": "", "error": "No se pudo leer la copia local."}
    except (OSError, sqlite3.Error):
        return [], {
            "Actualización": {"stamp": "", "error": "No se pudo leer la copia local."}
        }
    return entries, states


class Feed:
    """In-memory sink for the existing public CIT collector. No outbox."""

    def __init__(self):
        self.notices = {}
        self.entries = []
        self.detected = datetime.now(ZONE).isoformat()
        self.saw_images = False

    def cursor(self):
        return None

    def advance(self, _):
        pass

    def begin_post(self, post):
        if post.images:
            self.saw_images = True
        return True

    def known(self, fingerprint):
        return fingerprint if fingerprint in self.notices else None

    def save_notice(self, fingerprint, notice, historical):
        self.notices[fingerprint] = asdict(notice)
        return fingerprint

    def finish_post(self, post, notices):
        for fingerprint in notices:
            notice = self.notices[fingerprint]
            if role := cit_search_role(notice):
                entry = listing(
                    "CIT",
                    dict(notice, role=role, published=post.published),
                    url=post.url,
                    detected=self.detected,
                )
                if isinstance(fingerprint, str) and text(fingerprint):
                    entry["fingerprint"] = text(fingerprint)
                    original = notice["text"]
                    if 0 < len(original) <= 12000:
                        entry["cit_text"] = original
                self.entries.append(entry)


async def discover():
    from .discovery import _ddgs_text_sync, _es_portal_excluido
    from .utils.domain import extract_domain

    if os.getenv("DDGS_PROXY"):
        raise ValueError("El descubrimiento requiere acceso público directo.")
    found = await asyncio.to_thread(
        _ddgs_text_sync, '"Mar del Plata" ("vacantes" OR "trabajá con nosotros")', 5
    )
    sites = {}
    for hit in found[:5]:
        url = normalize_http_url(hit.get("href"))
        host = extract_domain(url)
        if host and not _es_portal_excluido(host):
            sites.setdefault(host, {"empresa": host, "sitio_web": url_publicada(url)})
    return list(sites.values())


def enrich(score, documents, today):
    """Keep distinct public JobPosting identifiers for the same visible title."""
    from .matching import fold
    from .scoring.vacancies import _current, _postings

    evidence = score["evidencia"]
    expanded = []
    for vacancy in evidence["vacantes"]:
        matches = []
        if vacancy["evidence"] == "JobPosting":
            for url, page in documents:
                if url != vacancy["source_url"]:
                    continue
                for raw in page.json_ld:
                    for ad in _postings(raw):
                        if fold(text(ad.get("title"))) != fold(
                            vacancy["title"]
                        ) or not _current(ad, today):
                            continue
                        ref = ad.get("identifier")
                        if isinstance(ref, dict):
                            ref = ref.get("value")
                        if type(ref) is int:
                            ref = str(ref)
                        org = ad.get("hiringOrganization")
                        employer = (
                            text(org.get("name")) if isinstance(org, dict) else ""
                        )
                        location = ad.get("jobLocation")
                        address = (
                            location.get("address")
                            if isinstance(location, dict)
                            else None
                        )
                        city = (
                            text(address.get("addressLocality"))
                            if isinstance(address, dict)
                            else ""
                        )
                        experience = ad.get("experienceRequirements")
                        months = experience.get("monthsOfExperience") if isinstance(experience, dict) else None
                        if isinstance(months, str) and months.isdecimal() and len(months) <= 4:
                            months = int(months)
                        work_mode = text(ad.get("jobLocationType"))
                        details = dict(
                            vacancy,
                            reference=text(ref),
                            employer=employer,
                            location=city,
                            modality="Remota" if work_mode.casefold() == "telecommute" else work_mode,
                            experience_months=months,
                            skills=ad.get("skills"),
                            requirements=ad.get("requirements") or ad.get("qualifications"),
                            **{
                                k: text(ad.get(k))
                                for k in (
                                    "datePosted",
                                    "validThrough",
                                    "employmentType",
                                )
                            },
                        )
                        if details not in matches:
                            matches.append(details)
        expanded.extend(matches or [vacancy])
    evidence["vacantes"] = expanded
    return score


async def collect(source):
    if source == "CIT":
        from .cit.ocr import check_ocr
        from .cit.service import sync

        sink = Feed()
        try:
            await asyncio.to_thread(sync, sink)
        except RuntimeError:
            if sink.saw_images:
                try:
                    await asyncio.to_thread(check_ocr)
                except OSError as exc:
                    raise OcrUnavailableError() from exc
            raise
        return sink.entries
    from .scoring.engine import analizar_empresa, scoring_to_dict
    from .scraper.engine import obtener_sitio
    from .utils.domain import extract_domain

    if source == "ATICMA":
        from .aticma.loader import _synthetic_domains, parse_aticma_json

        records = parse_aticma_json(os.environ["ATICMA_FILE"])
    else:
        records = [
            {"empresa": extract_domain(site), "sitio_web": site}
            for site in os.getenv("JOBBOT_WEB_SITES", "").split(",")
            if site.strip()
        ]
        if os.getenv("JOBBOT_WEB_DISCOVERY") == "1":
            known = {r["empresa"] for r in records}
            records.extend(r for r in await discover() if r["empresa"] not in known)
    if not records:
        raise ValueError("Directorio vacío")
    result = []
    for record in records:
        if not isinstance(record, dict) or not text(record.get("empresa")):
            raise ValueError("Entrada inválida")
        raw = text(record.get("sitio_web"))
        site = normalize_http_url(raw)
        item = {
            "nombre": record["empresa"],
            "ubicacion": record.get("ubicacion"),
            "origen_url": site,
            "fecha_scraping": datetime.now(ZONE).isoformat(),
            "dominio": extract_domain(site) if site else (
                _synthetic_domains(record["empresa"])[0] if source == "ATICMA" else ""
            ),
        }
        if raw:
            if not site:
                raise ValueError("Sitio inválido")
            pages = await obtener_sitio(site)
            if pages.estado != "ok" or not pages.paginas:
                raise RuntimeError("Sitio no disponible")
            from .utils.html import parse_page

            documents = tuple(
                (url_publicada(url), parse_page(html)) for url, html in pages.paginas
            )
            today = datetime.now(ZONE).date()
            score = analizar_empresa(
                "",
                extract_domain(site),
                site.startswith("https:"),
                documentos=documents,
                hoy=today,
            )
            item["evidencia_scraping"] = enrich(
                scoring_to_dict(score), documents, today
            )
        result.extend(catalogue(item, source))
    return result


def save(path, source, entries, error, *, retain=False):
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    os.close(fd)
    with closing(sqlite3.connect(path)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE IF NOT EXISTS public_search(
            source TEXT PRIMARY KEY, stamp TEXT, error TEXT, items TEXT, last_attempt TEXT)""")
        if not columns(db, "public_search", "last_attempt"):
            db.execute("ALTER TABLE public_search ADD COLUMN last_attempt TEXT")
        attempt = datetime.now(ZONE).isoformat(timespec="seconds")
        if retain and not error:
            previous = db.execute("SELECT items FROM public_search WHERE source=?", (source,)).fetchone()
            if previous:
                try:
                    older = _decode_items(source, previous[0])
                except (ValueError, TypeError, RecursionError):
                    older = []
                if source == "CIT":
                    entries = retain_cit_entries(entries, older)
                else:
                    def observation(entry):
                        return target_key(entry), entry["url"], entry["published"]
                    seen = {observation(item) for item in entries}
                    entries = [
                        *entries, *(
                            item for item in older if item["role"] and observation(item)[0]
                            and observation(item) not in seen
                        ),
                    ]
        db.execute(
            """INSERT INTO public_search(source,stamp,error,items,last_attempt) VALUES(?,?,?,?,?)
               ON CONFLICT(source) DO UPDATE SET
                   error=excluded.error, last_attempt=excluded.last_attempt,
                   items=CASE WHEN excluded.error='' THEN excluded.items ELSE items END,
                   stamp=CASE WHEN excluded.error='' THEN excluded.stamp ELSE stamp END""",
            (source, attempt if not error else "", error, json.dumps(entries, ensure_ascii=False), attempt),
        )


async def refresh(only=None, *, cit_path=None):
    sources = enabled()
    if only:
        if only not in sources:
            raise ValueError("Fuente deshabilitada")
        sources = [only]
    if not sources:
        raise ValueError("No hay fuentes públicas habilitadas para actualizar.")
    if not _busy.acquire(blocking=False):
        raise ValueError("Ya hay una actualización en curso.")
    try:
        cit, catalog, path = paths()
        protected = {cit.resolve(), catalog.resolve()}
        if cit_path is not None:
            protected.add(cit_path.resolve())
        if (
            path.is_symlink()
            or path.resolve() in protected
            or (path.exists() and (not path.is_file() or path.stat().st_nlink != 1))
        ):
            raise ValueError("Ruta de caché no válida.")
        for source in sources:
            error, entries = "", []
            if source == "ATICMA" and not os.getenv("ATICMA_FILE"):
                error = "Sin archivo configurado."
            elif (
                source == "Web"
                and not os.getenv("JOBBOT_WEB_SITES")
                and os.getenv("JOBBOT_WEB_DISCOVERY") != "1"
            ):
                error = "Sin sitios configurados."
            else:
                try:
                    entries = await collect(source)
                except OcrUnavailableError:
                    error = (
                        "Falta Tesseract con los idiomas spa y eng. "
                        "Se conserva la última lectura disponible."
                    )
                except Exception:  # noqa: BLE001 - isolate provider failures and discard raw diagnostics
                    error = (
                        "Falló la consulta. Se conserva la última lectura disponible."
                    )
            save(path, source, entries, error, retain=True)
    finally:
        _busy.release()
