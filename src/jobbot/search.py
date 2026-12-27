"""Consulta local compartida. No inicializa bases, perfiles ni procesos de entrega."""

from __future__ import annotations

import json
import os
import re
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from .matching import fold, identity, matches, role_key, target_key
from .utils.domain import normalize_http_url

ZONE = ZoneInfo("America/Argentina/Buenos_Aires")
UNKNOWN = "Sin informar"
CITY = "Mar del Plata"
SOURCES = ("CIT", "Web", "ATICMA")
FILTERS = {
    "source": SOURCES,
    "shift": ("Completa", "Parcial", "Rotativa", UNKNOWN),
    "age": ("1", "7", "30", UNKNOWN),
    "channel": ("Formulario", "Correo", "WhatsApp", "Presencial", "Teléfono", UNKNOWN),
}


def paths():
    root = Path(__file__).resolve().parents[2]
    folder = root if (root / "pyproject.toml").is_file() else Path.cwd()
    catalog = Path(os.getenv("JOBBOT_DB_PATH") or folder / "jobbot.db").expanduser()
    cit = Path(
        os.getenv("CIT_DB_PATH") or catalog.with_name("jobbot-cit.db")
    ).expanduser()
    return cit, catalog, catalog.with_name("jobbot-search.sqlite")


def text(value):
    if not isinstance(value, str):
        return ""
    return " ".join(
        "".join(c for c in value if c.isprintable() or c.isspace()).split()
    )[:4000]


def strings(value):
    values = value if isinstance(value, (list, tuple)) else [value]
    return list(dict.fromkeys(text(v) for v in values if text(v)))


def mapping(value):
    if isinstance(value, dict):
        return value
    try:
        result = json.loads(value) if isinstance(value, str) and value else {}
    except (ValueError, RecursionError):
        return {}
    return result if isinstance(result, dict) else {}


def day(value):
    try:
        if type(value) is int and value > 0:
            return datetime.fromtimestamp(value / 1_000_000, ZONE).date().isoformat()
        stamp = datetime.fromisoformat(text(value))
        return (stamp.astimezone(ZONE) if stamp.tzinfo else stamp).date().isoformat()
    except (ValueError, OSError, OverflowError):
        return ""


def schedule(value):
    value = fold(text(value))
    for pattern, label in (
        (r"parcial|part[ _-]?time|media jornada", "Parcial"),
        (r"complet[ao]|full[ _-]?time", "Completa"),
        (r"rotativ", "Rotativa"),
    ):
        if re.search(pattern, value):
            return label
    return ""


_EXTRA_FIELDS = {"skills", "mandatory", "availability", "experience_months", "catalog_key"}


def experience_months(value, requirements, evidence):
    if type(value) is int and 0 <= value <= 1200:
        return value
    observed = set()
    for line in (*requirements, evidence):
        line = fold(line)
        if re.search(r"\bsin experiencia\b|\bno se requiere experiencia\b", line):
            observed.add(0)
        for quantity, unit in re.findall(
            r"\b(\d{1,2})\s*(mes(?:es)?|anos?)\s+(?:de\s+)?experiencia\b", line
        ):
            observed.add(int(quantity) * (1 if unit.startswith("mes") else 12))
    return next(iter(observed)) if len(observed) == 1 else None


def explicit_expiration(evidence):
    dates = set()
    for stamp in re.findall(
        r"\b(?:vence|vigente hasta|postulaciones hasta)\s*[: ]\s*"
        r"(\d{4}-\d{2}-\d{2}|\d{1,2}/\d{1,2}/\d{4})\b",
        fold(evidence),
    ):
        if "/" in stamp:
            day_part, month, year = map(int, stamp.split("/"))
            stamp = f"{year:04}-{month:02}-{day_part:02}"
        if normalized := day(stamp):
            dates.add(normalized)
    return next(iter(dates)) if len(dates) == 1 else ""


def listing(source, data, *, company="", city="", detected="", url=""):
    evidence = text(data.get("text") or data.get("evidence") or data.get("evidencia"))
    reference = text(data.get("reference") or data.get("referencia") or data.get("ref"))
    if not reference:
        hit = re.search(
            r"\b(?:ref(?:erencia)?|código)\b[. :#-]+((?:\w+[ \t]*-[ \t]*)*\w+)",
            evidence,
            re.IGNORECASE,
        )
        reference = hit[1] if hit and any(c.isdigit() for c in hit[1]) else ""
    place = text(data.get("location") or data.get("localidad") or city)
    if not place and CITY.casefold() in evidence.casefold():
        place = CITY
    channels = []
    if data.get("physical_only") or data.get("address"):
        channels.append("Presencial")
    form = normalize_http_url(data.get("form_url") or data.get("formulario"))
    if (
        form
        or data.get("formulario")
        or data.get("tiene_form_solo")
        or "formulario" in fold(evidence)
    ):
        channels.append("Formulario")
    if data.get("email"):
        channels.append("Correo")
    if data.get("whatsapp"):
        channels.append("WhatsApp")
    elif data.get("phone"):
        channels.append("Teléfono")
    for channel in FILTERS["channel"][:-1]:
        if fold(channel) == fold(text(data.get("canal") or data.get("channel"))):
            channels.append(channel)
    profiles = strings(
        data.get("profiles")
        or data.get("perfiles")
        or data.get("profile")
        or data.get("perfil_cv")
    )
    requirements = strings(data.get("requirements") or data.get("requisitos"))
    return {
        "source": source,
        "employer": text(data.get("employer") or company),
        "role": text(
            data.get("role")
            or data.get("title")
            or data.get("titulo")
            or data.get("puesto")
        ),
        "reference": reference,
        "location": place,
        "shift": schedule(
            data.get("shift")
            or data.get("jornada")
            or data.get("employmentType")
            or evidence
        ),
        "modality": text(data.get("modalidad") or data.get("modality")),
        "profiles": profiles,
        "channels": list(dict.fromkeys(channels)),
        "evidence": evidence,
        "requirements": requirements,
        "skills": strings(data.get("skills") or data.get("habilidades")),
        "mandatory": strings(data.get("mandatory") or data.get("obligatorios")),
        "availability": strings(data.get("availability") or data.get("disponibilidad")),
        "experience_months": experience_months(
            data.get("experience_months"), requirements, evidence,
        ),
        "catalog_key": text(data.get("catalog_key")),
        "url": normalize_http_url(data.get("source_url") or data.get("url") or url),
        "form": form,
        "published": day(
            data.get("published") or data.get("datePosted") or data.get("publicado")
        ),
        "detected": day(data.get("discovered") or detected),
        "until": day(
            data.get("validThrough") or data.get("vence") or data.get("expires")
        ) or explicit_expiration(evidence),
        "status": fold(text(data.get("estado") or data.get("status"))),
    }


def catalogue(row, source):
    outer = mapping(row.get("evidencia_scraping"))
    evidence = mapping(outer.get("evidencia")) or outer
    vacancies = evidence.get("vacantes", [])
    if not isinstance(vacancies, list):
        vacancies = []
    common = {
        "company": text(row.get("nombre")),
        "city": text(row.get("ubicacion") or evidence.get("localidad_observada")),
        "detected": row.get("fecha_scraping"),
        "url": row.get("origen_url") or row.get("dominio"),
    }
    result = []
    for vacancy in vacancies:
        item = dict(vacancy) if isinstance(vacancy, dict) else {"title": text(vacancy)}
        if outer.get("tiene_form_solo"):
            item.setdefault("tiene_form_solo", True)
        entry = listing(source, item, **common)
        if entry["role"]:
            result.append(entry)
    if not result and common["company"]:
        result.append(
            listing(
                source,
                {"tiene_form_solo": outer.get("tiene_form_solo"), "catalog_key": row.get("dominio")},
                **common,
            )
        )
    return result


def connect(path):
    db = sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=1)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA trusted_schema=OFF")
    db.execute("PRAGMA query_only=ON")
    return db


def columns(db, table, wanted):
    fields = {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}
    if not fields:
        raise sqlite3.DatabaseError("Tabla ausente")
    return ",".join(k for k in wanted.split() if k in fields)


def _read_cit(path):
    items = []
    by_fingerprint = {}
    with closing(connect(path)) as db:
        names = columns(
            db,
            "cit_notices",
            "id fingerprint role text employer profile email phone whatsapp address physical_only evidence discarded reason historical discovered",
        )
        has_fingerprint = "fingerprint" in names.split(",")
        # Discovery and publication come from separate records.
        linked = (
            db.execute(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('cit_posts','cit_post_notices')"
            ).fetchone()[0]
            == 2
        )
        links = defaultdict(list)
        if linked:
            for row in db.execute("""SELECT n.notice_id, p.published, p.url
                FROM cit_post_notices n JOIN cit_posts p ON p.id=n.post_id WHERE p.ready=1 ORDER BY p.published DESC, p.id"""):
                links[row[0]].append((row[1], row[2]))
        outbox = {}
        if db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='cit_outbox'"
        ).fetchone():
            for notice_id, status in db.execute(
                "SELECT notice_id, status FROM cit_outbox"
            ):
                if type(notice_id) is int and notice_id > 0 and isinstance(status, str):
                    outbox[notice_id] = text(status)
        for row in db.execute(f"SELECT {names} FROM cit_notices ORDER BY id"):
            record = dict(row)
            notice_id = record.get("id")
            valid_id = type(notice_id) is int and notice_id > 0
            fp = text(record.get("fingerprint")) if has_fingerprint else ""
            status = outbox.get(notice_id, "") if valid_id else ""
            posts = links.get(notice_id, [] if linked else [(None, "")])
            other_urls = [
                normalize_http_url(u)
                for _, u in posts[1:]
                if normalize_http_url(u)
            ]
            publications = [dict(url=normalize_http_url(u), published=day(p)) for p, u in posts]
            if valid_id and fp and text(record.get("role")) and record.get("reason") != "Publicidad":
                if fp in by_fingerprint:
                    by_fingerprint[fp] = None
                else:
                    by_fingerprint[fp] = {
                        "notice_id": notice_id,
                        "role": role_key(record["role"]),
                        "application_status": status,
                        "publications": publications,
                        "other_urls": [
                            normalize_http_url(u)
                            for _, u in posts
                            if normalize_http_url(u)
                        ],
                    }
            if (
                record.get("discarded")
                or record.get("reason") == "Publicidad"
                or not text(record.get("role"))
            ):
                continue
            if posts:
                item = listing(
                    "CIT", dict(record, published=posts[0][0]), url=posts[0][1]
                )
                item["other_urls"] = other_urls
                item["publications"] = publications
                if valid_id:
                    item["notice_id"] = notice_id
                    item["application_status"] = status
                if fp:
                    item["fingerprint"] = fp
                items.append(item)
    return items, {fp: meta for fp, meta in by_fingerprint.items() if meta is not None}


def local_cit(path):
    items, _ = _read_cit(path)
    for item in items:
        item.pop("fingerprint", None)
        yield item


def local_catalogue(path):
    with closing(connect(path)) as db:
        # Profiles and tracking can exist before the catalogue is initialized.
        table = db.execute(
            """SELECT type FROM sqlite_master
               WHERE name='empresas' COLLATE NOCASE AND type IN ('table', 'view')"""
        ).fetchone()
        if table is None:
            return
        if table["type"] != "table":
            raise sqlite3.DatabaseError("Esquema del catálogo inválido")
        fields = columns(
            db,
            "empresas",
            "nombre dominio ubicacion origen_url fecha_scraping fuente evidencia_scraping estado_scraping",
        )
        for row in db.execute(f"SELECT {fields} FROM empresas ORDER BY nombre"):
            record = dict(row)
            source = "ATICMA" if fold(text(record.get("fuente"))) == "aticma" else "Web"
            yield from catalogue(record, source)


def consolidate(rows, today, tracking=None):
    tracking = tracking or {}
    groups, index, possible = [], defaultdict(list), defaultdict(list)
    companies = {}
    for row in rows:
        digest = target_key(row)
        key = identity(row)
        if not row["role"] and digest and digest in companies:
            companies[digest]["origins"].append(row)
            continue
        candidates = (
            [
                g for g in index[key]
                if all(matches(old, row) for old in g["origins"])
                and not (digest in tracking and g["saved"] - {digest})
            ]
            if all(key)
            else []
        )
        if len(candidates) == 1:
            candidates[0]["origins"].append(row)
            if digest in tracking:
                candidates[0]["saved"].add(digest)
            continue
        group = {"origins": [row], "review": bool(candidates),
                 "saved": {digest} if digest in tracking else set()}
        groups.append(group)
        if not row["role"] and digest:
            companies[digest] = group
        if all(key):
            index[key].append(group)
        if key[0] and key[1]:
            possible[key[:2]].append(group)
    for bucket in possible.values():
        if len(bucket) > 1 and (
            any(not identity(g["origins"][0])[2] for g in bucket)
            or len({identity(g["origins"][0])[2] for g in bucket}) < len(bucket)
        ):
            for g in bucket:
                g["review"] = True
    for group in groups:
        origins = group["origins"]

        def values(field, origins=origins):
            return strings([o[field] for o in origins])

        def choices(field, origins=origins):
            return strings([v for o in origins for v in o[field]])

        profiles = choices("profiles")
        publications = {
            (publication["url"], publication["published"])
            for origin in origins
            for publication in [
                {"url": origin["url"], "published": origin["published"]},
                *origin.get("publications", []),
            ]
            if publication["url"] or publication["published"]
        }
        pub_dates = [stamp for _, stamp in publications if stamp]
        first_published = min(pub_dates, default="")
        published = max(values("published"), default="")
        last_published = max(pub_dates, default="")
        keys = [
            target_key(origin) for origin in sorted(
                origins, key=lambda origin: (
                    origin["source"] != "CIT", not origin["published"],
                    origin["published"], target_key(origin),
                )
            )
        ]
        saved = group.pop("saved")
        target_id = next(iter(saved)) if saved else next((key for key in keys if key), "")
        detected = max(values("detected"), default="")
        first_detected = min(values("detected"), default="")
        statuses = set()
        latest = defaultdict(list)
        for origin in origins:
            scope = (
                origin["source"], urlsplit(origin["url"]).hostname, identity(origin)
            ) if all(identity(origin)) else (origin["source"], target_key(origin) or origin["url"])
            observations = latest[scope]
            stamp = (origin["published"], origin["detected"])
            if not observations or stamp > (observations[0]["published"], observations[0]["detected"]):
                observations[:] = [origin]
            elif stamp == (observations[0]["published"], observations[0]["detected"]):
                observations.append(origin)
        current = [origin for observations in latest.values() for origin in observations]
        until_dates = strings([origin["until"] for origin in current])
        for o in current:
            if o["status"] in (
                "vencido",
                "vencida",
                "cerrado",
                "cerrada",
                "expired",
                "closed",
            ) or (o["until"] and o["until"] < today.isoformat()):
                statuses.add("Vencida")
            elif o["until"] or o["status"] in ("vigente", "active", "abierta"):
                statuses.add("Vigente")
        status = (
            next(iter(statuses))
            if len(statuses) == 1
            else ("Revisar" if statuses else "Sin confirmar")
        )
        group.update(
            {
                k: next(iter(values(k)), "")
                for k in ("role", "employer", "location", "shift", "modality", "reference")
            }
        )
        app_rank = (
            "aceptado",
            "enviando",
            "pendiente",
            "incierto",
            "borrador",
            "rechazado",
            "obsoleto",
        )
        cit_origins = [o for o in origins if o.get("notice_id") is not None]
        app_status = next(
            (s for s in app_rank if any(o.get("application_status") == s for o in cit_origins)),
            "",
        )
        primary_notice = next(
            (o["notice_id"] for o in cit_origins if app_status and o.get("application_status") == app_status),
            cit_origins[0]["notice_id"] if cit_origins else None,
        )
        group.update(
            sources=values("source"),
            channels=choices("channels") or [UNKNOWN],
            profiles=profiles,
            profile=profiles[0] if len(profiles) == 1 else "Elegir manualmente",
            published=published,
            first_published=first_published,
            last_published=last_published,
            first_published_days=(today - date.fromisoformat(first_published)).days if first_published else None,
            publications=[
                {"url": url, "published": stamp}
                for url, stamp in sorted(publications, key=lambda pair: (pair[1], pair[0]), reverse=True)
            ],
            target_id=target_id,
            detected=detected,
            first_detected=first_detected,
            until=until_dates[0] if len(until_dates) == 1 else "",
            status=status,
            review=group["review"] or status == "Revisar",
            days=(today - date.fromisoformat(published)).days if published else None,
            notice_id=primary_notice,
            application_status=app_status,
        )
    counts = Counter(group["target_id"] for group in groups)
    for group in groups:
        if group["target_id"] and counts[group["target_id"]] > 1:
            group.update(target_id="", review=True)
        group["tracking"] = tracking.get(group["target_id"], {})
        group["origins"] = [
            {k: v for k, v in origin.items() if k not in ("fingerprint", "catalog_key")}
            for origin in group["origins"]
        ]
    return groups


def _review_cit(group):
    """Enrich only the read model, after resolving tracking identity."""
    from .cit.extract import extract_details, review_stored_title

    conditions = []
    for origin in group["origins"]:
        if origin["source"] != "CIT" or not origin["role"]:
            continue
        original = origin["role"]
        evidence = origin["evidence"]
        title, uncertain = review_stored_title(original, evidence)
        if uncertain and group["role"] == original:
            group.update(role=title, review=True, uncertain_title=True)
        details = extract_details(evidence)
        origin["requirements"] = strings([*origin["requirements"], *details.requirements])
        conditions.extend(details.conditions)
        if original.lower().startswith("persona resolutiva"):
            origin["requirements"] = strings([*origin["requirements"], original])
        elif original.lower().startswith("jornada "):
            conditions.append(original)
    if conditions:
        group["conditions"] = strings(conditions)


def query_key(value):
    # Search synonyms never provide evidence for merging two roles.
    return re.sub(r"\brepositor(?:a|as|es)?\b", "reposicion", role_key(value))


def search(
    q="",
    city=CITY,
    source="",
    channel="",
    shift="",
    age="",
    section="jobs",
    *,
    hide_expired=False,
    cit_path=None,
    today=None,
    sort="date",
    modality="",
    state="",
    favorite=False,
    compatible=False,
):
    from .db.tracking import STATES, get_profile, list_tracking
    from .ranking import normalize_profile, profile_version, rank

    today = today or datetime.now(ZONE).date()
    if sort not in ("date", "score") or (state and state not in STATES):
        raise ValueError("Orden o estado inválido.")
    filters = {"source": source, "channel": channel, "shift": shift, "age": age}
    if section not in ("jobs", "companies") or any(
        v and v not in FILTERS[k] for k, v in filters.items()
    ):
        raise ValueError("Filtro inválido")
    cit, catalog, cache = paths()
    rows, warnings = [], []
    try:
        profile = get_profile(db_path=catalog)
        tracking = {item["target_id"]: item for item in list_tracking(db_path=catalog)}
    except (sqlite3.Error, OSError, ValueError):
        profile, tracking = normalize_profile({}), {}
        warnings.append("No se pudo leer el perfil o el seguimiento local.")
    cit_by_fp = {}
    for path, reader, label in (
        (cit_path if cit_path is not None else cit, _read_cit, "CIT"),
        (catalog, local_catalogue, "Web y ATICMA"),
    ):
        try:
            if path.is_file():
                if reader is _read_cit:
                    cit_items, cit_by_fp = reader(path)
                    rows.extend(cit_items)
                else:
                    rows.extend(list(reader(path)))
            else:
                warnings.append(label + " sin base local.")
        except (sqlite3.Error, OSError, ValueError):
            warnings.append(label + " sin lectura local. Revisá la base.")
    from .search_refresh import cached

    extra, states = cached(cache)
    for label, source_state in states.items():
        if source_state["error"]:
            warnings.append(label + " · " + source_state["error"])

    # A partial public refresh must never erase other roles at this employer.
    def origin_key(v):
        return (
            v["source"],
            identity(v),
            v["url"],
            v["location"],
            v["shift"],
            v["modality"],
            v["evidence"],
        )

    def _merge_publications(primary, other):
        primary.setdefault("publications", []).extend(other.get("publications", []))
        if other.get("published") and other.get("url"):
            primary["publications"].append({"url": other["url"], "published": other["published"]})

    def _merge_other_urls(primary, extra_urls):
        return list(
            dict.fromkeys(
                u
                for u in (primary.get("other_urls") or []) + list(extra_urls)
                if u and u != primary["url"]
            )
        )

    refreshed_non_cit = {
        origin_key(v) for v in extra if v["source"] != "CIT" and v["url"]
    }
    local_cit_by_key = defaultdict(list)
    for v in rows:
        if v["source"] == "CIT":
            local_cit_by_key[origin_key(v)].append(v)

    refreshed_fps = set()
    refreshed_cit_keys = set()
    cit_extra_by_fp = {}
    unfp_cit_extra = []
    other_extra = []

    for v in extra:
        if v["source"] != "CIT":
            other_extra.append(v)
            continue
        item = dict(v)
        fp = item.get("fingerprint", "")
        if fp:
            role = role_key(item["role"])
            asset = (fp, role)
            meta = cit_by_fp.get(fp)
            if meta and role == meta["role"]:
                item["notice_id"] = meta["notice_id"]
                item["application_status"] = meta["application_status"]
                item["other_urls"] = _merge_other_urls(item, meta["other_urls"])
                _merge_publications(item, meta)
                refreshed_fps.add(asset)
            if asset in cit_extra_by_fp:
                prev = cit_extra_by_fp[asset]
                newer, older = (
                    (item, prev)
                    if (item["published"], item["detected"])
                    >= (prev["published"], prev["detected"])
                    else (prev, item)
                )
                newer["other_urls"] = _merge_other_urls(
                    newer,
                    [older["url"], *(older.get("other_urls") or [])],
                )
                _merge_publications(newer, older)
                cit_extra_by_fp[asset] = newer
            else:
                cit_extra_by_fp[asset] = item
        elif item["url"]:
            unfp_cit_extra.append(item)
        else:
            other_extra.append(item)

    legacy_extra_by_key = defaultdict(int)
    for asset, item in cit_extra_by_fp.items():
        if asset not in refreshed_fps and item["url"]:
            legacy_extra_by_key[origin_key(item)] += 1
    for item in unfp_cit_extra:
        legacy_extra_by_key[origin_key(item)] += 1

    def _attach_legacy(item, *, allow_fingerprinted):
        if not item["url"]:
            return False
        key = origin_key(item)
        if legacy_extra_by_key.get(key, 0) != 1:
            return False
        candidates = local_cit_by_key.get(key, [])
        if len(candidates) != 1:
            return False
        local_row = candidates[0]
        local_fp = local_row.get("fingerprint", "")
        local_asset = (local_fp, role_key(local_row["role"]))
        if local_fp and (not allow_fingerprinted or local_asset in refreshed_fps):
            return False
        if "notice_id" in local_row:
            item["notice_id"] = local_row["notice_id"]
            item["application_status"] = local_row.get("application_status", "")
        if local_row.get("other_urls"):
            item["other_urls"] = _merge_other_urls(item, local_row["other_urls"])
        _merge_publications(item, local_row)
        if local_fp:
            item["fingerprint"] = local_fp
        refreshed_cit_keys.add(key)
        return True

    for asset, item in cit_extra_by_fp.items():
        if asset not in refreshed_fps:
            _attach_legacy(item, allow_fingerprinted=False)

    for item in unfp_cit_extra:
        key = origin_key(item)
        if _attach_legacy(item, allow_fingerprinted=True):
            other_extra.append(item)
        elif (
            len(local_cit_by_key.get(key, ())) != 1
            or legacy_extra_by_key.get(key, 0) > 1
        ):
            other_extra.append(item)

    merged = []
    for v in rows:
        if v["source"] != "CIT":
            if origin_key(v) not in refreshed_non_cit:
                merged.append(v)
            continue
        fp = v.get("fingerprint", "")
        if fp and (fp, role_key(v["role"])) in refreshed_fps:
            continue
        if origin_key(v) in refreshed_cit_keys:
            continue
        merged.append(v)
    merged.extend(cit_extra_by_fp.values())
    merged.extend(other_extra)
    rows = merged
    if not os.getenv("ATICMA_FILE") and not states.get("ATICMA", {}).get("error"):
        warnings.append("ATICMA sin archivo configurado para importar.")
    terms = [
        query_key(term)
        for term in re.split(r"[,;\n]|\s+o\s+", q, flags=re.IGNORECASE)
        if fold(term)
    ]
    groups = consolidate(rows, today, tracking)

    for group in groups:
        if "CIT" in group["sources"]:
            _review_cit(group)

    def keep(g):
        if bool(g["role"]) != (section == "jobs"):
            return False
        if hide_expired and section == "jobs" and g["status"] == "Vencida":
            return False
        if state and state != g["tracking"].get("state", "nueva"):
            return False
        if favorite and not g["tracking"].get("favorite"):
            return False
        if modality and not any(fold(o["modality"]) == fold(modality) for o in g["origins"]):
            return False
        if terms and not any(
            t in query_key(g["role"] + " " + g["employer"]) for t in terms
        ):
            return False
        if city and (
            not g["location"]
            and fold(city) != fold(CITY)
            or g["location"]
            and fold(city) not in fold(g["location"])
        ):
            return False
        if (
            source
            and source not in g["sources"]
            or channel
            and channel not in g["channels"]
        ):
            return False
        if shift and shift != (g["shift"] or UNKNOWN):
            return False
        if age == UNKNOWN:
            return g["days"] is None
        return not age or (g["days"] is not None and 0 <= g["days"] <= int(age))

    items = sorted(
        filter(keep, groups),
        key=lambda g: (g["published"] or g["detected"], g["role"], g["employer"]),
        reverse=True,
    )
    for item in items:
        item.update(rank(item, profile) if item["role"] and not item.get("uncertain_title") else {
            "score": None, "reasons": [], "score_coverage": None,
            "score_blocked": False, "score_version": 1,
        })
    if compatible:
        items = [item for item in items if not item["score_blocked"]]
    if sort == "score":
        items.sort(key=lambda g: (
            g["score_blocked"],
            -(g["score"] if g["score"] is not None else -1),
            g["first_published"] == "",
            -date.fromisoformat(g["first_published"]).toordinal() if g["first_published"] else 0,
            g["target_id"],
        ))
    companies = sum(not g["role"] for g in groups)
    return {
        "items": items,
        "warnings": warnings,
        "states": states,
        "ranking_profile_version": profile_version(profile),
        "total": len(items),
        "jobs": len(groups) - companies,
        "companies": companies,
        "sources": len({v["source"] for v in rows}),
    }
