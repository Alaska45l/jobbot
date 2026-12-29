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


_STALE_CACHE_DAYS = 7


def _is_stale_stamp(stamp: str) -> bool:
    if not stamp:
        return False
    try:
        dt = datetime.fromisoformat(stamp)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=ZONE)
        return (datetime.now(ZONE) - dt).days >= _STALE_CACHE_DAYS
    except ValueError:
        return False


def _infer_status(stamp: str, error: str, count: int, raw_status: str = "") -> str:
    if raw_status in {"fresh", "empty", "partial", "error"}:
        return raw_status
    if error:
        return "error"
    if stamp:
        return "fresh" if count > 0 else "empty"
    return "uninitialized"


def _parse_meta(raw: str | None) -> dict:
    if not raw:
        return {}
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except (ValueError, TypeError):
        return {}


def cached(path):
    entries, states = [], {}
    if not path.is_file():
        return entries, states
    try:
        with closing(connect(path)) as db:
            fields = columns(db, "public_search", "source stamp error items last_attempt status meta")
            for row in db.execute(f"SELECT {fields} FROM public_search ORDER BY source"):
                source, stamp, error, payload = (row[key] for key in ("source", "stamp", "error", "items"))
                if source not in SOURCES:
                    continue
                keys = row.keys()
                raw_status = (row["status"] if "status" in keys else "") or ""
                meta = _parse_meta(row["meta"] if "meta" in keys else "")
                last_attempt = (row["last_attempt"] if "last_attempt" in keys else stamp) or stamp
                state = states[source] = {
                    "stamp": stamp,
                    "error": error,
                    "last_attempt": last_attempt,
                    "status": "uninitialized",
                    "stale": False,
                    "cache_usable": False,
                    "provenance": "none",
                    "vacancies": 0,
                    "companies": 0,
                    "fresh_count": int(meta.get("fresh_count") or 0),
                    "cached_count": int(meta.get("cached_count") or 0),
                    "failed_count": int(meta.get("failed_count") or 0),
                }
                try:
                    decoded = _decode_items(source, payload)
                except (ValueError, TypeError, RecursionError):
                    state["error"] = "No se pudo leer la copia local de esta fuente."
                    state["status"] = "error"
                    continue
                entries.extend(decoded)
                vacancies = sum(1 for item in decoded if item.get("role"))
                companies = len(decoded) - vacancies
                state["vacancies"] = vacancies
                state["companies"] = companies
                status = _infer_status(stamp, error, len(decoded), raw_status)
                stale = bool(decoded) and _is_stale_stamp(stamp)
                state["status"] = status
                state["stale"] = stale
                state["cache_usable"] = bool(decoded)
                if status == "fresh":
                    state["provenance"] = "stale_cache" if stale else "fresh"
                elif status == "empty":
                    state["provenance"] = ("stale_cache" if stale else "cached") if decoded else "empty"
                elif status == "partial":
                    state["provenance"] = "fresh_and_cache" if state["cached_count"] > 0 else "fresh_partial"
                elif status == "error":
                    state["cached_count"] = len(decoded)
                    state["provenance"] = ("stale_cache" if stale else "cached") if decoded else "none"
            if not entries and states and all(state["error"] for state in states.values()):
                if any(state["error"].startswith("No se pudo leer la copia") for state in states.values()):
                    states["Actualización"] = {
                        "stamp": "", "error": "No se pudo leer la copia local.",
                        "status": "error", "last_attempt": "", "stale": False, "cache_usable": False,
                        "provenance": "none", "vacancies": 0, "companies": 0,
                        "fresh_count": 0, "cached_count": 0, "failed_count": 0,
                    }
    except (OSError, sqlite3.Error):
        return [], {
            "Actualización": {
                "stamp": "", "error": "No se pudo leer la copia local.",
                "status": "error", "last_attempt": "", "stale": False, "cache_usable": False,
                "provenance": "none", "vacancies": 0, "companies": 0,
                "fresh_count": 0, "cached_count": 0, "failed_count": 0,
            }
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


async def collect_with_status(source):
    """Collect items plus diagnostic metadata (fresh/empty/partial/error)."""
    if source == "CIT":
        from .cit.ocr import check_ocr
        from .cit.service import sync

        sink = Feed()
        try:
            await asyncio.to_thread(sync, sink)
        except RuntimeError:
            if sink.entries:
                return sink.entries, {
                    "status": "partial",
                    "error": "Lectura parcial de CIT: falló un tramo. Se conservan los avisos válidos y la caché previa.",
                    "fresh_count": len(sink.entries),
                    "failed_count": 1,
                    "failed_domains": [],
                }
            if sink.saw_images:
                try:
                    await asyncio.to_thread(check_ocr)
                except OSError as exc:
                    raise OcrUnavailableError() from exc
            raise
        status = "fresh" if sink.entries else "empty"
        return sink.entries, {
            "status": status,
            "error": "",
            "fresh_count": len(sink.entries),
            "failed_count": 0,
            "failed_domains": [],
        }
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
        return [], {
            "status": "empty",
            "error": "",
            "fresh_count": 0,
            "failed_count": 0,
            "failed_domains": [],
        }
    result = []
    failed_count = 0
    failed_domains: list[str] = []
    succeeded_records = 0
    for record in records:
        if not isinstance(record, dict) or not text(record.get("empresa")):
            failed_count += 1
            continue
        raw = text(record.get("sitio_web"))
        site = normalize_http_url(raw)
        domain = extract_domain(site) if site else (
            _synthetic_domains(record["empresa"])[0] if source == "ATICMA" else ""
        )
        item = {
            "nombre": record["empresa"],
            "ubicacion": record.get("ubicacion"),
            "origen_url": site,
            "fecha_scraping": datetime.now(ZONE).isoformat(),
            "dominio": domain,
        }
        if raw:
            if not site:
                failed_count += 1
                if source == "ATICMA":
                    result.extend(catalogue(item, source))
                continue
            try:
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
                succeeded_records += 1
            except Exception:  # noqa: BLE001 - isolate per-site failures without hiding them
                failed_count += 1
                if domain and domain not in failed_domains:
                    failed_domains.append(domain)
                if source == "ATICMA":
                    # Preserve directory company entry without inventing vacancies.
                    result.extend(catalogue(item, source))
                continue
        else:
            succeeded_records += 1
        result.extend(catalogue(item, source))
    if failed_count and not result:
        raise RuntimeError("Fallaron todos los sitios consultados.")
    if failed_count:
        label = "sitio falló" if failed_count == 1 else "sitios fallaron"
        error = f"Lectura parcial: {failed_count} {label}. Se conservan resultados válidos y caché previa."
        status = "partial"
    elif result:
        error = ""
        status = "fresh"
    else:
        error = ""
        status = "empty"
    return result, {
        "status": status,
        "error": error,
        "fresh_count": len(result),
        "failed_count": failed_count,
        "failed_domains": failed_domains,
    }


async def collect(source):
    entries, _ = await collect_with_status(source)
    return entries


_DEFAULT_COLLECT = collect


def save(path, source, entries, error, *, retain=False, status=None, meta=None):
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    os.close(fd)
    with closing(sqlite3.connect(path)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE IF NOT EXISTS public_search(
            source TEXT PRIMARY KEY, stamp TEXT, error TEXT, items TEXT, last_attempt TEXT,
            status TEXT, meta TEXT)""")
        if not columns(db, "public_search", "last_attempt"):
            db.execute("ALTER TABLE public_search ADD COLUMN last_attempt TEXT")
        if not columns(db, "public_search", "status"):
            db.execute("ALTER TABLE public_search ADD COLUMN status TEXT")
        if not columns(db, "public_search", "meta"):
            db.execute("ALTER TABLE public_search ADD COLUMN meta TEXT")
        attempt = datetime.now(ZONE).isoformat(timespec="seconds")
        fresh_count = len(entries) if status != "error" else 0
        cached_count = 0
        resolved_status = _infer_status(attempt if not error else "", error, len(entries), status or "")
        is_partial = resolved_status == "partial"
        previous_stamp = ""
        if retain and (not error or is_partial):
            previous = db.execute("SELECT items, stamp FROM public_search WHERE source=?", (source,)).fetchone()
            if previous:
                previous_stamp = previous[1] or ""
                try:
                    older = _decode_items(source, previous[0])
                except (ValueError, TypeError, RecursionError):
                    older = []
                if source == "CIT":
                    merged = retain_cit_entries(entries, older)
                    cached_count = max(0, len(merged) - len(entries))
                    entries = merged
                else:
                    def observation(entry):
                        return target_key(entry), entry["url"], entry["published"]
                    seen = {observation(item) for item in entries}
                    kept_older = [
                        item for item in older
                        if (item["role"] or is_partial) and observation(item)[0]
                        and observation(item) not in seen
                    ]
                    cached_count = len(kept_older)
                    entries = [*entries, *kept_older]
        stored_meta = dict(meta or {})
        stored_meta.setdefault("fresh_count", fresh_count)
        stored_meta["cached_count"] = cached_count if not error or is_partial else stored_meta.get("cached_count", 0)
        stored_meta.setdefault("failed_count", 1 if resolved_status == "error" else 0)
        update_valid = not error or is_partial
        # Keep the prior stamp when partial reads retain cached items so cache age is not masked.
        update_stamp = (not error) or (is_partial and not (cached_count > 0 and previous_stamp))
        db.execute(
            """INSERT INTO public_search(source,stamp,error,items,last_attempt,status,meta) VALUES(?,?,?,?,?,?,?)
               ON CONFLICT(source) DO UPDATE SET
                   error=excluded.error,
                   last_attempt=excluded.last_attempt,
                   status=excluded.status,
                   meta=excluded.meta,
                   items=CASE WHEN ? THEN excluded.items ELSE items END,
                   stamp=CASE WHEN ? THEN excluded.stamp ELSE stamp END""",
            (
                source,
                attempt if update_stamp else "",
                error,
                json.dumps(entries, ensure_ascii=False),
                attempt,
                resolved_status,
                json.dumps(stored_meta, ensure_ascii=False),
                1 if update_valid else 0,
                1 if update_stamp else 0,
            ),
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
            error, entries, status, meta = "", [], "error", None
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
                    if collect is _DEFAULT_COLLECT:
                        entries, meta = await collect_with_status(source)
                    else:
                        entries = await collect(source)
                        meta = {"fresh_count": len(entries), "failed_count": 0, "failed_domains": []}
                    status = meta.get("status", "fresh" if entries else "empty")
                    error = meta.get("error", "")
                except OcrUnavailableError:
                    error = (
                        "Falta Tesseract con los idiomas spa y eng. "
                        "Se conserva la última lectura disponible."
                    )
                except Exception:  # noqa: BLE001 - isolate provider failures and discard raw diagnostics
                    error = (
                        "Falló la consulta. Se conserva la última lectura disponible."
                    )
            save(path, source, entries, error, retain=True, status=status, meta=meta)
    finally:
        _busy.release()
