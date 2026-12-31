"""Explicit public collection. No scanner, mail queue or submission workflow."""

import asyncio
import fcntl
import json
import os
import sqlite3
import stat
from collections import Counter
from contextlib import closing, contextmanager
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from threading import Event

from .scraper.public_origins import ENV as ORIGINS_FILE, load_origins, read_page

from .matching import retain_cit_entries, target_key
from .search import _EXTRA_FIELDS, SOURCES, ZONE, catalogue, cit_search_role, columns, connect, listing, paths, text
from .utils.domain import extract_domain, normalize_http_url, url_publicada
from .utils.html import _PageParser, parse_page


def enabled():
    selected = os.getenv("JOBBOT_SEARCH_SOURCES", "").lower().split(",")
    return [name for name in SOURCES if name.lower() in {s.strip() for s in selected}]


_FIELD_PROVENANCE = ("shift_provenance", "until_provenance")


def _decode_items(source, payload):
    items = json.loads(payload)
    if source not in SOURCES or not isinstance(items, list):
        raise ValueError
    template = listing(source, {})
    required = template.keys() - _EXTRA_FIELDS
    allowed_extra = {"fingerprint", "original_roles", "cit_text", "verified"} if source == "CIT" else set()
    if source != "CIT":
        # Legacy observations have no field provenance. Keep it absent if retained.
        required.difference_update(_FIELD_PROVENANCE)
        allowed_extra = {"origin_url", "company_url"}
    for item in items:
        if (
            not isinstance(item, dict) or item.get("source") != source
            or not required <= item.keys() or item.keys() - template.keys() - allowed_extra
        ):
            raise ValueError
        for key, expected in template.items():
            if key in _FIELD_PROVENANCE:
                if key in item and item[key] not in ("explicit", "inferred", "unknown"):
                    raise ValueError
                continue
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
        for key in ("url", "form", "origin_url", "company_url"):
            if key in item:
                item[key] = normalize_http_url(item[key])
        for key in ("published", "detected", "until", "verified"):
            stamp = item.get(key)
            if stamp and (not isinstance(stamp, str) or datetime.fromisoformat(stamp).date().isoformat() != stamp):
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


def _parse_meta(raw: bytes | None) -> dict:
    if not raw:
        return {}
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("Metadatos de fuente inválidos")
    counts = {key: data[key] for key in ("fresh_count", "cached_count", "failed_count") if key in data}
    stages = data.get("stages", {})
    if not isinstance(stages, dict) or any(
        type(value) is not int or value < 0 for value in (*counts.values(), *stages.values())
    ):
        raise ValueError("Contadores de fuente inválidos")
    for key in ("failed_domains", "retry_posts"):
        values = data.get(key, [])
        if not isinstance(values, list) or any(not isinstance(value, str) for value in values):
            raise ValueError("Listado de metadatos de fuente inválido")
    sites = data.get("sites", {})
    if not isinstance(sites, dict) or any(
        not isinstance(site, dict)
        or site.get("status") not in ("read", "blocked", "unavailable", "unchecked")
        or not isinstance(site.get("last_success", ""), str)
        for site in sites.values()
    ):
        raise ValueError("Metadatos de sitios inválidos")
    return data


def configured(source):
    if source in {"Web", "ATICMA"} and os.getenv(ORIGINS_FILE):
        origins, _ = load_origins()
        return any(origin.source == source and not origin.block for origin in origins)
    if source == "ATICMA":
        return bool(os.getenv("ATICMA_FILE"))
    if source == "Web":
        return bool(os.getenv("JOBBOT_WEB_SITES")) or os.getenv("JOBBOT_WEB_DISCOVERY") == "1"
    return True


def cached(path):
    entries, states = [], {}
    if not path.is_file():
        return entries, states
    try:
        with closing(connect(path)) as db:
            waits = {}
            if db.execute("PRAGMA table_info(public_domain_wait)").fetchone():
                waits = dict(db.execute("SELECT domain, next_attempt FROM public_domain_wait"))
                if not db.execute("PRAGMA table_info(public_search)").fetchone():
                    return entries, states  # First request reserved, no completed read yet.
            fields = columns(db, "public_search", "source stamp error items last_attempt status meta")
            # Decode metadata per source, including invalid UTF-8 stored as SQLite text.
            fields = fields.replace(",meta", ",CAST(meta AS BLOB) AS meta")
            for row in db.execute(f"SELECT {fields} FROM public_search ORDER BY source"):
                source, stamp, error, payload = (row[key] for key in ("source", "stamp", "error", "items"))
                if source not in SOURCES:
                    continue
                keys = row.keys()
                raw_status = (row["status"] if "status" in keys else "") or ""
                local_error = ""
                try:
                    meta = _parse_meta(row["meta"] if "meta" in keys else None)
                except (ValueError, RecursionError):
                    meta = {}
                    raw_status = "error"
                    local_error = error = "No se pudieron leer los metadatos de esta fuente. Podés actualizarla para recuperarlos."
                last_attempt = (row["last_attempt"] if "last_attempt" in keys else stamp) or stamp
                state = states[source] = {
                    "local_error": local_error,
                    "stamp": stamp,
                    "error": error,
                    "last_attempt": last_attempt,
                    "status": "uninitialized",
                    "stale": False,
                    "cache_usable": False,
                    "provenance": "none",
                    "vacancies": 0,
                    "companies": 0,
                    "fresh_count": meta.get("fresh_count", 0),
                    "cached_count": meta.get("cached_count", 0),
                    "failed_count": meta.get("failed_count", 0),
                    "stages": meta.get("stages", {}),
                    "failed_domains": meta.get("failed_domains", []),
                    "sites": meta.get("sites", {}),
                    "domain_waits": waits,
                    "retry_posts": [
                        url for value in meta.get("retry_posts", []) if (url := normalize_http_url(value))
                    ],
                }
                try:
                    decoded = _decode_items(source, payload)
                except (ValueError, TypeError, RecursionError):
                    state["local_error"] = state["error"] = "No se pudo leer la copia local de esta fuente."
                    state["status"] = "error"
                    continue
                if source != "CIT":
                    for item in decoded:
                        for key in _FIELD_PROVENANCE:
                            item.setdefault(key, "unknown")
                entries.extend(decoded)
                vacancies = sum(1 for item in decoded if item.get("role"))
                companies = len(decoded) - vacancies
                state["vacancies"] = vacancies
                state["companies"] = companies
                status = _infer_status(stamp, error, len(decoded), raw_status)
                stale = _is_stale_stamp(stamp)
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
        self.retry_posts = set()
        self._failed_before_post = 0
        self.stages = Counter(dict.fromkeys((
            "received", "documents", "identified", "unidentified", "advertisements",
            "images", "images_read", "images_reused", "images_failed",
        ), 0))

    def observe_text(self):
        self.stages["documents"] += 1

    def observe_image(self, outcome):
        if outcome == "read":
            self.stages["images_read"] += 1
            self.stages["documents"] += 1
        elif outcome == "reused":
            self.stages["images_reused"] += 1
            self.stages["documents"] += 1
        else:
            self.stages["images_failed"] += 1

    def cursor(self):
        return None

    def advance(self, _):
        pass

    def begin_post(self, post):
        self._failed_before_post = self.stages["images_failed"]
        self.stages["received"] += 1
        if post.advertisement:
            self.stages["advertisements"] += 1
        elif post.images:
            self.stages["images"] += len(post.images)
            self.saw_images = True
        return True

    def known(self, fingerprint):
        return fingerprint if self.notices.get(fingerprint, {}).get("text", "").strip() else None

    def save_notice(self, fingerprint, notice, historical):
        self.notices[fingerprint] = asdict(notice)
        return fingerprint

    def finish_post(self, post, notices):
        from .cit.extract import review_stored_title

        if self.stages["images_failed"] > self._failed_before_post:
            self.retry_posts.add(post.url)
        for fingerprint in notices:
            notice = self.notices[fingerprint]
            if role := cit_search_role(notice):
                revised, _ = review_stored_title(role, notice["text"])
                self.stages["unidentified" if revised == "Puesto por identificar" else "identified"] += 1
                entry = listing(
                    "CIT",
                    dict(notice, role=role, published=post.published),
                    url=post.url,
                    detected=self.detected,
                )
                entry["verified"] = entry["detected"]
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


def enrich(score, documents, today, *, exact_posting_urls=False):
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
                        description = ad.get("description")
                        if isinstance(description, str):
                            description_text = "\n".join(parse_page(description).blocks)
                            if description_text:
                                details["text"] = description_text
                        if exact_posting_urls:
                            details["posting_url"] = normalize_http_url(ad.get("url"))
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
        failed = False
        try:
            await asyncio.to_thread(sync, sink)
        except (OSError, RuntimeError, ValueError):
            failed = True
        images_failed = sink.stages["images_failed"]
        error = ""
        if (failed or images_failed) and sink.saw_images:
            try:
                await asyncio.to_thread(check_ocr)
            except OSError:
                error = "Falta Tesseract con los idiomas spa y eng."
        if not error:
            if images_failed:
                error = "No se pudieron leer todas las imágenes de CIT. Podés reintentar."
            elif failed:
                error = "Falló un tramo de CIT. Podés reintentar."
        stages = dict(sink.stages) if sink.stages["received"] or not failed else {}
        return sink.entries, {
            "status": ("partial" if sink.entries else "error") if error else ("fresh" if sink.entries else "empty"),
            "error": error,
            "fresh_count": len(sink.entries),
            "failed_count": images_failed or int(failed),
            "stages": stages,
            "retry_posts": sorted(sink.retry_posts),
        }
    from .scoring.engine import analizar_empresa, scoring_to_dict
    from .scraper.engine import obtener_sitio
    from .utils.domain import extract_domain

    discovery_failed = False
    if source == "ATICMA":
        from .aticma.loader import _synthetic_domains, parse_aticma_json

        try:
            records = parse_aticma_json(os.environ["ATICMA_FILE"])
        except (OSError, ValueError):
            return [], {
                "status": "error",
                "error": "No se pudo importar el directorio ATICMA. Revisá el archivo configurado.",
                "fresh_count": 0,
                "failed_count": 1,
            }
    else:
        records = [
            {"empresa": extract_domain(site), "sitio_web": site}
            for site in os.getenv("JOBBOT_WEB_SITES", "").split(",")
            if site.strip()
        ]
        if os.getenv("JOBBOT_WEB_DISCOVERY") == "1":
            known = {r["empresa"] for r in records}
            try:
                records.extend(r for r in await discover() if r["empresa"] not in known)
            except Exception:  # keep manually configured sites independent of discovery
                discovery_failed = True
    stages = Counter(dict.fromkeys((
        "received", "documents", "identified", "sites_declared", "sites_checked",
        "sites_read", "sites_unavailable", "sites_without_jobs",
        "invalid_records",
    ), 0))
    stages["received"] = len(records)
    if source == "ATICMA":
        stages["companies_imported"] = 0
    result = []
    failed_count = 0
    failed_domains: list[str] = []
    site_results = {}
    for record in records:
        if not isinstance(record, dict) or not text(record.get("empresa")):
            stages["invalid_records"] += 1
            continue
        if source == "ATICMA":
            stages["companies_imported"] += 1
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
            stages["sites_declared"] += 1
            if not site:
                stages["sites_unavailable"] += 1
                failed_count += 1
                if source == "ATICMA":
                    result.extend(catalogue(item, source))
                continue
            stages["sites_checked"] += 1
            try:
                pages = await obtener_sitio(site)
                if pages.estado != "ok" or not pages.paginas:
                    raise RuntimeError("Sitio no disponible")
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
                stages["documents"] += len(documents)
                stages["sites_read"] += 1
                site_results[domain] = {"status": "read", "last_success": item["fecha_scraping"]}
            except Exception:  # noqa: BLE001 - isolate per-site failures without hiding them
                failed_count += 1
                stages["sites_unavailable"] += 1
                site_results[domain] = {"status": "unavailable"}
                if domain and domain not in failed_domains:
                    failed_domains.append(domain)
                if source == "ATICMA":
                    # Preserve directory company entry without inventing vacancies.
                    result.extend(catalogue(item, source))
                continue
        extracted = catalogue(item, source)
        vacancies = sum(bool(entry["role"]) for entry in extracted)
        stages["identified"] += vacancies
        if site and not vacancies:
            stages["sites_without_jobs"] += 1
        result.extend(extracted)
    errors = []
    if discovery_failed:
        errors.append("Falló el descubrimiento Web.")
    if failed_count:
        errors.append(f"Sitios fallidos: {failed_count}.")
    if stages["invalid_records"]:
        errors.append(f"Registros inválidos: {stages['invalid_records']}.")
    error = " ".join(errors)
    return result, {
        "status": ("partial" if result else "error") if error else ("fresh" if result else "empty"),
        "error": error,
        "fresh_count": stages["identified"],
        "failed_count": failed_count + int(discovery_failed) + stages["invalid_records"],
        "failed_domains": failed_domains,
        "stages": dict(stages),
        "sites": site_results,
    }


def save(path, source, entries, error, *, retain=False, status=None, meta=None, domain_wait=None):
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
        previous = None
        if retain:
            previous = db.execute(
                "SELECT items, stamp, CAST(meta AS BLOB) AS meta FROM public_search WHERE source=?", (source,)
            ).fetchone()
            if previous and (not error or is_partial):
                previous_stamp = previous[1] or ""
                try:
                    older = _decode_items(source, previous[0])
                except (ValueError, TypeError, RecursionError):
                    older = []
                if source == "CIT":
                    merged = retain_cit_entries(entries, older)
                    cached_count = max(0, len(merged) - len(entries))
                    entries = merged
                elif meta is not None and "read_urls" in meta:
                    read_urls = set(meta["read_urls"])
                    replaced_hosts = {extract_domain(url) for url in read_urls}
                    kept_older = [
                        item for item in older
                        if item["url"] not in read_urls
                        and extract_domain(item.get("origin_url", "")) not in replaced_hosts
                    ]
                    cached_count = len(kept_older)
                    entries = [*entries, *kept_older]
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
        read_urls = stored_meta.pop("read_urls", None)
        try:
            prior_sites = _parse_meta(previous["meta"]).get("sites", {}) if previous else {}
        except (ValueError, RecursionError):
            prior_sites = {}
        if prior_sites and read_urls is None:
            sites = stored_meta.setdefault("sites", {})
            for domain, prior in prior_sites.items():
                if "last_success" not in prior:
                    continue
                if domain in sites:
                    sites[domain].setdefault("last_success", prior["last_success"])
                elif error:
                    sites[domain] = {"status": "unchecked", "last_success": prior["last_success"]}
        stored_meta.setdefault("fresh_count", fresh_count)
        stored_meta["cached_count"] = cached_count if not error or is_partial else stored_meta.get("cached_count", 0)
        stored_meta.setdefault("failed_count", 1 if resolved_status == "error" else 0)
        update_valid = not error or is_partial
        # Keep the prior stamp when partial reads retain cached items so cache age is not masked.
        update_stamp = (not error) or (is_partial and not (cached_count > 0 and previous_stamp))
        if read_urls is not None:
            update_stamp = bool(read_urls) and not (error and previous_stamp)
        stages = stored_meta.get("stages", {})
        if stages.get("sites_checked", 0) and stages.get("sites_read") == 0:
            update_stamp = False
        if domain_wait is not None:
            _write_domain_wait(db, *domain_wait)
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


_PUBLIC_INTERVAL = timedelta(days=1)


def _write_domain_wait(db, host, next_attempt):
    db.execute(
        "INSERT OR REPLACE INTO public_domain_wait(domain, next_attempt) VALUES (?, ?)",
        (host, next_attempt.isoformat(timespec="seconds")),
    )


def _reserve_domain(path, host, now, prior_wait):
    """Reserve a request before I/O so an interrupted run keeps a cooldown."""
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    os.close(fd)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("BEGIN IMMEDIATE")
        db.execute(
            "CREATE TABLE IF NOT EXISTS public_domain_wait("
            "domain TEXT PRIMARY KEY, next_attempt TEXT NOT NULL)"
        )
        row = db.execute(
            "SELECT next_attempt FROM public_domain_wait WHERE domain = ?", (host,)
        ).fetchone()
        if now < max(prior_wait, _instant(row[0] if row else None)):
            return False
        _write_domain_wait(db, host, now + _PUBLIC_INTERVAL)
        return True


def _instant(value):
    try:
        result = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return datetime.min.replace(tzinfo=timezone.utc)
    return result if result.tzinfo else result.replace(tzinfo=ZONE)


def _site_history(path, source):
    if not path.is_file():
        return {}
    try:
        with closing(connect(path)) as db:
            if not columns(db, "public_search", "meta"):
                return {}
            row = db.execute(
                "SELECT CAST(meta AS BLOB) FROM public_search WHERE source=?", (source,),
            ).fetchone()
            return _parse_meta(row[0]).get("sites", {}) if row else {}
    except (sqlite3.Error, ValueError, RecursionError):
        return {}


def configured_origins(source):
    if source not in {"Web", "ATICMA"} or not os.getenv(ORIGINS_FILE):
        return [], ""
    origins, error = load_origins()
    return [origin for origin in origins if origin.source == source], error


class _ImportPageParser(_PageParser):
    def handle_data(self, data):
        # A skipped block could be the only evidence for a previously imported job.
        if self._ld and (len(data) > 128_000 or not isinstance(json.loads(data), (dict, list))):
            raise ValueError("Bloque JSON-LD inválido.")
        super().handle_data(data)

    def close(self):
        super().close()
        if self._ld:
            raise ValueError("Bloque JSON-LD sin cerrar.")


def _web_entries(origin, html, now):
    from .matching import fold
    from .scoring.vacancies import _postings, detect_vacancies

    parser = _ImportPageParser()
    parser.feed(html)
    parser.close()
    page = parser.page
    today = now.date()
    postings = [ad for raw in page.json_ld for ad in _postings(raw)]
    detected = [
        ad for ad in detect_vacancies(page, origin.url, today=today)
        if ad.evidence == "JobPosting"
    ]
    titles = {fold(ad.title) for ad in detected}
    for posting in postings:
        title = posting.get("title")
        if not isinstance(title, str) or not title.strip():
            raise ValueError("Aviso incompleto.")
        start, end = (
            datetime.fromisoformat(stamp).date() if stamp is not None else None
            for stamp in (posting.get("datePosted"), posting.get("validThrough"))
        )
        if (end is None or end >= today) and (start is None or start <= today):
            if fold(text(title)[:160]) not in titles:
                raise ValueError("Aviso incompleto.")
    if not detected:
        if postings or not origin.empty_text or origin.empty_text not in page.blocks:
            raise ValueError("No se pudo confirmar que el listado esté vacío.")
        return [dict(
            listing(origin.source, {"employer": origin.employer}, url=origin.url,
                    detected=now.isoformat()),
            origin_url=origin.url,
        )]
    score = {"evidencia": {"vacantes": [asdict(ad) for ad in detected]}}
    ads = enrich(score, ((origin.url, page),), today, exact_posting_urls=True)["evidencia"]["vacantes"]
    return [
        dict(listing(origin.source, dict(ad, source_url=ad.get("posting_url") or origin.url),
                     company=origin.employer, detected=now.isoformat()),
             origin_url=origin.url)
        for ad in ads
    ]


def _directory_entries(origin, html, now, last_count):
    from .aticma.directory import members

    rows, confirmed_total = members(html)
    if len(rows) < last_count and not confirmed_total:
        raise ValueError("Directorio reducido sin total confirmado.")
    return [
        dict(
            listing(origin.source, {"employer": name}, url=profile or origin.url,
                    detected=now.isoformat()),
            origin_url=origin.url, company_url=company_url,
        )
        for name, profile, company_url in rows
    ]


async def _read_origin(origin):
    stop = Event()
    worker = asyncio.create_task(asyncio.to_thread(read_page, origin, stop))
    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        # Hold the shared refresh lock until the in-flight request stops.
        stop.set()
        await asyncio.gather(worker, return_exceptions=True)
        raise


def _attempt_state(now, prior, reason, retry_until, *, last_success):
    failures = prior.get("failures", 0)
    failures = 0 if not reason else min(9, 1 + max(0, failures if type(failures) is int else 0))
    delay = _PUBLIC_INTERVAL if not reason else timedelta(hours=min(168, 2 ** (failures - 1)))
    blocked = reason.startswith((
        "HTTP 401", "HTTP 403", "HTTP 451", "Ruta denegada", "Redirección", "Cadencia del origen",
    ))
    if blocked:
        delay = max(delay, _PUBLIC_INTERVAL)
    next_attempt = max(now + delay, retry_until) if retry_until else now + delay
    return {
        "status": "read" if not reason else "blocked" if blocked else "unavailable",
        "last_success": now.isoformat(timespec="seconds") if not reason else last_success,
        "last_attempt": now.isoformat(timespec="seconds"),
        "next_attempt": next_attempt.isoformat(timespec="seconds"),
        "error": reason,
        "failures": failures,
    }, next_attempt


def verification_status(path):
    if not path.is_file():
        return {}, ""
    try:
        with closing(connect(path)) as db:
            if not db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='public_verification'"
            ).fetchone():
                return {}, ""
            return {
                row["url"]: dict(row) for row in db.execute("SELECT * FROM public_verification")
            }, ""
    except sqlite3.Error:
        return {}, "No se pudieron leer los resultados de verificación."


def _catalogue_domains(catalogue_path):
    from .aticma.loader import extract_domain as company_domain

    with closing(connect(catalogue_path)) as db:
        return {
            host for row in db.execute("SELECT DISTINCT dominio FROM empresas")
            if (host := company_domain(row["dominio"]))
        }


async def _verify_links(path, catalogue_path, origins):
    from .aticma.directory import corporate_domains

    previous, error = verification_status(path)
    if error:
        raise ValueError(error)
    for origin in origins:
        prior = previous.get(origin.url, {})
        now = datetime.now(ZONE)
        if not _reserve_domain(path, origin.host, now, _instant(prior.get("next_attempt"))):
            continue
        reason = ""
        retry_until = None
        matched, total = prior.get("matched"), prior.get("total")
        if origin.source == "ATICMA":
            try:
                catalog_hosts = _catalogue_domains(catalogue_path)
            except sqlite3.Error:
                reason = "No se pudieron leer los dominios del catálogo local."
        if not reason:
            try:
                html, reason, retry_until = await _read_origin(origin)
                if not reason and origin.source == "ATICMA":
                    matched = len(catalog_hosts & corporate_domains(html))
                    total = len(catalog_hosts)
            except (ValueError, TypeError, AssertionError, RecursionError):
                reason = "No se pudieron reconocer enlaces corporativos del directorio."
            except Exception:
                reason = "No se pudo verificar el origen."
        report, next_attempt = _attempt_state(
            datetime.now(ZONE), prior, reason, retry_until, last_success=prior.get("last_success", ""),
        )
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("""CREATE TABLE IF NOT EXISTS public_verification(
                url TEXT PRIMARY KEY, status TEXT, last_success TEXT, last_attempt TEXT,
                next_attempt TEXT, error TEXT, failures INTEGER, matched INTEGER, total INTEGER
            )""")
            db.execute("""
                INSERT OR REPLACE INTO public_verification(
                    url, status, last_success, last_attempt, next_attempt, error, failures, matched, total
                ) VALUES (:url, :status, :last_success, :last_attempt, :next_attempt, :error, :failures, :matched, :total)
            """, dict(report, url=origin.url, matched=matched, total=total))
            _write_domain_wait(db, origin.host, next_attempt)


async def _refresh_origins(path, source):
    origins, config_error = configured_origins(source)
    if config_error:
        raise ValueError(config_error)
    previous = _site_history(path, source)
    for origin in origins:
        now = datetime.now(ZONE)
        host = origin.host
        history = {
            url: site for url, site in previous.items() if extract_domain(url) == host
        }
        prior = max(history.values(), key=lambda site: _instant(site.get("next_attempt")), default={})
        if origin.block or not _reserve_domain(path, host, now, _instant(prior.get("next_attempt"))):
            continue
        try:
            html, reason, retry_until = await _read_origin(origin)
        except Exception:
            html, reason, retry_until = "", "No se pudo leer el origen.", None
        entries = []
        if not reason:
            try:
                if source == "ATICMA":
                    last_count = prior.get("member_count")
                    if type(last_count) is not int:
                        last_count = sum(
                            item["source"] == source and not item["role"]
                            and item.get("origin_url", item["url"]) == origin.url
                            for item in cached(path)[0]
                        )
                    entries = _directory_entries(origin, html, now, last_count)
                else:
                    entries = _web_entries(origin, html, now)
            except (ValueError, TypeError, AssertionError, RecursionError):
                entries = []
                reason = "Lectura incompleta o sin confirmación. Se conserva la última lectura válida."
        now = datetime.now(ZONE)
        success = not reason
        exact_prior = previous.get(origin.url, {})
        previous[origin.url], next_attempt = _attempt_state(
            now, prior, reason, retry_until, last_success=exact_prior.get("last_success", ""),
        )
        if source == "ATICMA":
            count = len(entries) if success else prior.get("member_count")
            if count is not None:
                previous[origin.url]["member_count"] = count
        approved = {item.url for item in origins if not item.block}
        approved_hosts = {extract_domain(url) for url in approved}
        if success:
            for old_url in history.keys() - {origin.url}:
                previous.pop(old_url)
        sites = {
            url: site for url, site in previous.items()
            if url in approved or extract_domain(url) in approved_hosts
        }
        unavailable = sum(sites.get(url, {}).get("status") != "read" for url in approved)
        error = f"Orígenes sin lectura en el último intento: {unavailable}." if unavailable else ""
        meta = {
            "sites": sites, "read_urls": [origin.url, *history] if success else [],
            "failed_count": unavailable, "fresh_count": len(entries),
        }
        # Persist each attempt before another origin can fail or the process can stop.
        # A failed origin retains its prior entries. A valid read replaces only its own.
        status = "fresh" if not error else "partial" if unavailable < len(approved) else "error"
        unique = {target_key(entry): entry for entry in entries}
        save(path, source, list(unique.values()), error, retain=True, status=status, meta=meta,
             domain_wait=(host, next_attempt))


async def refresh_periodically(cit_path):
    while True:
        try:
            await refresh(cit_path=cit_path, periodic=True)
        except (ValueError, OSError, sqlite3.Error):
            # The manual refresh may hold the lock. Try again at the next tick.
            pass
        await asyncio.sleep(60)


@contextmanager
def _refresh_lock(path, protected):
    lock = path.with_name(path.name + ".lock")
    if lock.resolve() in protected:
        raise ValueError("Ruta de bloqueo no válida.")
    fd = os.open(lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("Ruta de bloqueo no válida.")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("Ya hay una actualización en curso.") from None
        yield
    finally:
        os.close(fd)


async def refresh(only=None, *, cit_path=None, periodic=False):
    sources = enabled()
    checks = []
    if periodic or only in ("verify-Web", "verify-ATICMA"):
        origins, error = load_origins()
        if error:
            raise ValueError(error)
        checks = [
            origin for origin in origins if origin.verify
            and (not only or only == f"verify-{origin.source}")
        ]
    if periodic:
        sources = [source for source in sources if source in {"Web", "ATICMA"} and os.getenv(ORIGINS_FILE)]
        if not sources and not checks:
            return
    if only:
        if checks:
            sources = []
        elif only not in sources:
            raise ValueError("Fuente deshabilitada")
        else:
            sources = [only]
    if not sources and not checks:
        raise ValueError("No hay fuentes públicas habilitadas para actualizar.")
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
    with _refresh_lock(path, protected):
        for source in sources:
            if source != "CIT" and os.getenv(ORIGINS_FILE):
                try:
                    await _refresh_origins(path, source)
                except (ValueError, OSError, sqlite3.Error):
                    if only or not periodic:
                        raise
                continue
            error, entries, status, meta = "", [], "error", None
            if not configured(source):
                error = "Sin archivo configurado." if source == "ATICMA" else "Sin sitios configurados."
            else:
                try:
                    collected, diagnostics = await collect_with_status(source)
                    status, error = diagnostics["status"], diagnostics["error"]
                    entries, meta = collected, diagnostics
                except Exception:  # noqa: BLE001 - isolate provider failures and discard raw diagnostics
                    error = (
                        "Falló la consulta. Se conserva la última lectura disponible."
                    )
            save(path, source, entries, error, retain=True, status=status, meta=meta)
        if checks:
            await _verify_links(path, catalog, checks)
