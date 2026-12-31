"""Consulta local compartida. No inicializa bases, perfiles ni procesos de entrega."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import stat
from collections import Counter, defaultdict
from contextlib import closing, contextmanager
from contextvars import ContextVar
from datetime import date, datetime
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from .matching import (
    cit_asset_keys, fold, identity, matches, meaningful_role, reconcile_cit_targets, role_key, target_key,
)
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
_WORKSPACE_ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}")
_WORKSPACE_PATHS: ContextVar[tuple[Path, Path, Path] | None] = ContextVar(
    "jobbot_workspace_paths", default=None,
)


@contextmanager
def workspace_paths(root: Path, workspace_id: str):
    """Bind an existing workspace under a trusted local root for this context.

    The caller owns the root and selects the workspace. This helper neither
    provisions directories nor authorizes access.
    """
    if not isinstance(workspace_id, str) or not _WORKSPACE_ID.fullmatch(workspace_id):
        raise ValueError("Identificador de espacio inválido.")
    if not isinstance(root, Path) or not root.is_absolute():
        raise ValueError("La raíz del espacio debe ser una ruta absoluta.")
    folder = root / workspace_id
    try:
        if folder.resolve(strict=True) != folder or not folder.is_dir():
            raise ValueError("El espacio debe ser un directorio local sin enlaces simbólicos.")
        scoped = (folder / "jobbot-cit.db", folder / "jobbot.db", folder / "jobbot-search.sqlite")
        for database in scoped:
            for suffix in ("", "-journal", "-wal", "-shm"):
                try:
                    info = database.with_name(database.name + suffix).lstat()
                except FileNotFoundError:
                    continue
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise ValueError("Archivo de base inválido en el espacio.")
    except (OSError, RuntimeError) as exc:
        raise ValueError("No se pudo validar la ruta del espacio.") from exc
    token = _WORKSPACE_PATHS.set(scoped)
    try:
        yield
    finally:
        _WORKSPACE_PATHS.reset(token)


def paths():
    if (scoped := _WORKSPACE_PATHS.get()) is not None:
        return scoped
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


def schedule(value, *, structured=False):
    value = fold(text(value))
    context = (
        r"\b(?:jornada(?: laboral)?|turnos?|horarios?)\s*:?\s*(?:de\s+)?"
        r"(?:a tiempo |tiempo )?"
    )
    for name, explicit, label in (
        (r"parcial", r"\b(?:part[ _-]?time|media jornada)\b", "Parcial"),
        (r"complet[oa]", r"\bfull[ _-]?time\b", "Completa"),
        (r"rotativ[oa]s?", "", "Rotativa"),
    ):
        if structured and re.fullmatch(r"(?:(?:a )?tiempo )?" + name, value):
            return label
        if re.search(context + name + r"\b", value) or (explicit and re.search(explicit, value)):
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


def explicit_expiration(evidence, *, fallback=""):
    date_pattern = r"(?:\d{4}-\d{2}-\d{2}|\d{1,2}/\d{1,2}/\d{4})"
    if not isinstance(evidence, str):
        return ""
    evidence = "\n".join(fold(text(line)) for line in evidence.splitlines())[:4000]
    dates = set()
    # Anchor the label and its optional subject to the start of the clause.
    closing_label = (
        r"(?:^|(?<=[.!?;,\n]))\s*"
        r"(?:(?:(?:el|la|este|esta) )?(?:aviso|oferta|vacante|convocatoria) +)?"
        r"(?:vence|vigente hasta|postulaciones hasta)"
    )
    for match in re.finditer(
        rf"(?:{closing_label})(?:\s*:\s*|\s+)(?:el\s+)?(?P<date>{date_pattern})\b"
        r"(?P<suffix>[-/](?=\w))?"
        rf"(?P<alternative>\s*(?:(?:o|y|a|al)\s+|[-–—/]\s*)(?:el\s+)?{date_pattern}\b)?",
        evidence,
    ):
        if match["suffix"] or match["alternative"]:
            return ""
        stamp = match["date"]
        if "/" in stamp:
            day_part, month, year = map(int, stamp.split("/"))
            stamp = f"{year:04}-{month:02}-{day_part:02}"
        normalized = day(stamp)
        if not normalized:
            return ""
        dates.add(normalized)
    if not dates:
        return fallback
    return next(iter(dates)) if len(dates) == 1 else ""


def listing(source, data, *, company="", city="", detected="", url=""):
    raw_evidence = data.get("text") or data.get("evidence") or data.get("evidencia")
    evidence = text(raw_evidence)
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
    shift = data.get("shift") or data.get("jornada") or data.get("employmentType")
    normalized_shift = schedule(shift, structured=True) if shift else schedule(evidence)
    explicit_until = day(data.get("validThrough") or data.get("vence") or data.get("expires"))
    until = explicit_until or explicit_expiration(raw_evidence)
    provenance = {}
    if source in {"Web", "ATICMA"}:
        provenance = {
            "shift_provenance": ("explicit" if shift else "inferred") if normalized_shift else "unknown",
            "until_provenance": "explicit" if explicit_until else ("inferred" if until else "unknown"),
        }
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
        "shift": normalized_shift,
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
        "until": until,
        "status": fold(text(data.get("estado") or data.get("status"))),
        **provenance,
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


def cit_search_role(record):
    """Keep unreadable vacancies searchable without promoting ads or empty scans."""
    if record.get("reason") == "Publicidad":
        return ""
    role = text(record.get("role"))
    if not role and re.search(
        r"\b(?:buscamos|incorporamos|se busca|se necesita|enviar cv|postulate|requisitos)\b",
        fold(text(record.get("text"))),
    ):
        return "Puesto por identificar"
    return role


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
            record["role"] = cit_search_role(record)
            if not record["role"]:
                continue
            item = listing(
                "CIT", dict(record, published=posts[0][0] if posts else None),
                url=posts[0][1] if posts else "",
            )
            item.update(other_urls=other_urls, publications=publications,
                        _cit_discarded=bool(record.get("discarded")))
            if valid_id:
                item.update(notice_id=notice_id, application_status=status)
            if fp:
                item["fingerprint"] = fp
                if valid_id:
                    by_fingerprint[fp] = None if fp in by_fingerprint else item
            if posts:
                items.append(item)
    return items, {fp: meta for fp, meta in by_fingerprint.items() if meta is not None}


def local_cit(path):
    items, _ = _read_cit(path)
    for item in items:
        if not item["_cit_discarded"]:
            yield {key: value for key, value in item.items()
                   if key not in ("fingerprint", "_cit_discarded")}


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


def consolidate(
    rows, today, tracking=None, *, discards=None, discard_available=False, cit_link_data=False,
):
    tracking = tracking or {}
    discards = discards or {}
    known = tracking.keys() | discards.keys()

    def resolved(row):
        return row["_target_id"] if "_target_id" in row else target_key(row)

    def can_group(left, right):
        if left["source"] == right["source"] == "CIT":
            left_id, right_id = left.get("_canonical_id"), right.get("_canonical_id")
            if left_id and right_id and left_id != right_id:
                return False
        return matches(left, right)
    groups, index, possible = [], defaultdict(list), defaultdict(list)
    companies = {}
    for row in rows:
        digest = resolved(row)
        key = identity(row)
        if not row["role"] and digest and digest in companies:
            companies[digest]["origins"].append(row)
            continue
        candidates = (
            [
                g for g in index[key]
                if all(can_group(old, row) for old in g["origins"])
                and not (digest in known and g["saved"] - {digest})
            ]
            if all(key)
            else []
        )
        if len(candidates) == 1:
            candidates[0]["origins"].append(row)
            if digest in known:
                candidates[0]["saved"].add(digest)
            continue
        group = {"origins": [row], "review": bool(candidates),
                 "saved": {digest} if digest in known else set()}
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
            resolved(origin) for origin in sorted(
                origins, key=lambda origin: (
                    origin["source"] != "CIT", not origin["published"],
                    origin["published"], resolved(origin),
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
        target_id = group["target_id"]
        origins = group["origins"]
        decision = discards.get(target_id)
        legacy_discarded = any(origin.get("_cit_discarded") for origin in origins)
        ambiguous = any(origin.get("_discard_ambiguous") for origin in origins)
        if decision is None and not ambiguous:
            decision = next(
                (origin["_discard_decision"] for origin in origins
                 if origin.get("_discard_decision")), None
            )
        override = next(
            (origin["_override_record"] for origin in origins
             if origin.get("_override_record")), None,
        ) if not ambiguous else None
        alias_ids = tuple(dict.fromkeys(
            alias
            for origin in origins
            for alias in origin.get("_override_aliases", ())
            if alias and alias != target_id
        ))
        group.update(
            review=group["review"] or ambiguous,
            tracking=tracking.get(target_id, {}),
            discarded=decision["discarded"] if decision else legacy_discarded,
            discard_version=decision["version"] if decision else 0,
            discard_available=bool(
                discard_available and target_id.startswith("vac-") and not ambiguous
                and (not decision or decision["target_id"] == target_id)
            ),
            discard_operation_id=decision.get("discard_operation_id") if decision else None,
            discard_undo_until=decision.get("undo_until") if decision else None,
            _override_record=override,
            _override_ambiguous=ambiguous,
            _override_aliases=alias_ids,
        )
        hidden = {"catalog_key", "original_roles"}
        if not cit_link_data:
            hidden.update(("fingerprint", "cit_text"))
        group["origins"] = [
            {k: v for k, v in origin.items() if not k.startswith("_") and k not in hidden}
            for origin in origins
        ]
    return groups


def _apply_override(group, override, today, *, override_available=False):
    """Apply manual corrections on top of extracted fields without mutating origins or target_id."""
    target_id = group.get("target_id", "")
    ambiguous = bool(group.get("_override_ambiguous"))
    fields = override["fields"] if (override and not ambiguous and isinstance(override.get("fields"), dict)) else {}
    originals = {}
    applied = {}
    is_job = bool(group.get("role"))
    if is_job and fields.get("role"):
        if fields["role"] != group.get("role"):
            originals["role"] = group.get("role", "")
        group["role"] = fields["role"]
        applied["role"] = fields["role"]
        group["uncertain_title"] = False
    for key in ("employer", "location", "shift", "modality"):
        if fields.get(key):
            if fields[key] != group.get(key, ""):
                originals[key] = group.get(key, "")
            group[key] = fields[key]
            applied[key] = fields[key]
    if fields.get("until"):
        if fields["until"] != group.get("until", ""):
            originals["until"] = group.get("until", "")
        group["until"] = fields["until"]
        applied["until"] = fields["until"]
        group["status"] = "Vencida" if fields["until"] < today.isoformat() else "Vigente"
    if fields.get("channels"):
        current_channels = list(group.get("channels") or [])
        if list(fields["channels"]) != current_channels:
            originals["channels"] = current_channels
        group["channels"] = list(fields["channels"])
        applied["channels"] = list(fields["channels"])
    if fields.get("requirements"):
        orig_reqs = strings([req for o in group.get("origins", []) for req in (o.get("requirements") or [])])
        originals["requirements"] = orig_reqs
        group["requirements_override"] = list(fields["requirements"])
        applied["requirements"] = list(fields["requirements"])
    override_source_target_id = ""
    override_source_version = 0
    override_version = 0
    if override and not ambiguous:
        rec_target_id = override.get("target_id") or target_id
        if rec_target_id == target_id:
            override_version = override["version"]
        else:
            override_source_target_id = rec_target_id
            override_source_version = override["version"]
    group["override"] = applied
    group["original_fields"] = originals
    group["override_version"] = override_version
    group["override_source_target_id"] = override_source_target_id
    group["override_source_version"] = override_source_version
    group["override_updated_at"] = override["updated_at"] if (override and not ambiguous) else ""
    group["override_available"] = bool(override_available and target_id and not ambiguous)


def _rank_view(group):
    """Build a non-mutating view of a group so rank() reflects manual corrections."""
    applied = group.get("override") or {}
    if not applied:
        return group
    overlaid_origins = []
    for origin in group.get("origins", []):
        copy = dict(origin)
        for key in ("location", "shift", "modality", "channels", "requirements"):
            if key in applied:
                copy[key] = list(applied[key]) if isinstance(applied[key], list) else applied[key]
        overlaid_origins.append(copy)
    return {**group, "origins": overlaid_origins}


def _resolve_cit_targets(rows, tracking, discards, *, collections, overrides=None):
    overrides = overrides or {}
    plan = reconcile_cit_targets(
        rows,
        tracking,
        collections=collections,
        extra_known_ids=discards.keys(),
        extra_known_id_sets=(overrides.keys(),),
    )
    for index, row in enumerate(rows):
        if row["source"] != "CIT":
            continue
        canonical = plan.canonical_ids[index]
        effective = plan.target_ids[index]
        if index in plan.ambiguous_indices:
            row.update(_canonical_id=canonical, _target_id="", _discard_ambiguous=True)
            if any(discards.get(alias, {}).get("discarded")
                   for alias in (canonical, *plan.aliases_by_canonical.get(canonical, ()))):
                row["_cit_discarded"] = True
            continue
        historic = plan.historical_matches[index]
        aliases = tuple(dict.fromkeys(
            key
            for key in (
                effective,
                historic,
                canonical,
                *plan.aliases_by_canonical.get(canonical, ()),
            )
            if key
        ))
        tracked = next((key for key in (effective, historic, canonical) if key in tracking), "")
        decision = next((discards[key] for key in (effective, historic, canonical) if key in discards), None)
        override = next((overrides[key] for key in aliases if key in overrides), None)
        row.update(
            _canonical_id=canonical,
            _target_id=tracked or effective,
            _discard_decision=decision,
            _override_record=override,
            _override_aliases=aliases,
        )


_GENERIC_NOUN_RE = re.compile(
    r"^(?:(?:un(?:[ao]s?)?|el|la|los|las)\s+)?(?:personas?|personal|gente|perfil(?:es)?|talentos?)(?:\b(.*))?$"
)
_GENERIC_TRAIT_PHRASE = (
    r"(?:con|sin)\s+(?:o\s+sin\s+)?experiencia(?:\s+(?:previa|comprobable|minima|excluyente))?"
    r"(?:\s+en\s+el\s+(?:puesto|rubro|area|cargo))?"
    r"|(?:con\s+)?disponibilidad(?:\s+(?:horaria|inmediata|full[\s-]?time|part[\s-]?time|rotativa|total|amplia|para\s+viajar))?"
    r"|(?:con\s+)?referencias(?:\s+comprobables)?"
    r"|(?:con\s+)?(?:muy\s+)?(?:buena|excelente)\s+(?:presencia|predisposicion|actitud)"
    r"|(?:con\s+)?(?:ganas\s+de\s+(?:trabajar|aprender)|actitud\s+positiva|buen\s+trato|iniciativa|compromiso|"
    r"movilidad\s+propia|libreta\s+sanitaria|secundario(?:\s+completo)?|trabajo\s+en\s+equipo)"
    r"|para\s+(?:trabajar(?:\s+en\s+equipo)?|incorporarse(?:\s+de\s+inmediato|\s+inmediatamente|\s+ya)?|"
    r"sumarse(?:\s+al\s+equipo|\s+a\s+nuestro\s+equipo)?|el\s+equipo|nuestro\s+equipo|local|comercio|empresa|rubro|temporada)"
    r"|de\s+inmediato|incorporacion\s+inmediata|inmediat[oa]s?|urgente|a\s+convenir"
    r"|(?:turno|jornada|horarios?)(?:\s+(?:manana|tarde|noche|complet[oa]|parcial|rotativ[oa]s?|fij[oa]s?|"
    r"corrid[oa]s?|cortad[oa]s?|flexibles?|reducid[oa]|extendid[oa]|diurn[oa]|nocturn[oa]|laboral|mixt[oa]|"
    r"a\s+convenir|full[\s-]?time|part[\s-]?time))?"
    r"|full[\s-]?time|part[\s-]?time|media\s+jornada"
    r"|(?:mayor|menor)(?:es)?\s+de\s+\d+(?:\s+anos)?|de\s+\d+\s+a\s+\d+\s+anos|hasta\s+\d+\s+anos"
    r"|sexo\s+(?:femenino|masculino|indistinto)|femenino|masculino|indistinto"
    r"|resolutiv[oa]s?|proactiv[oa]s?|responsables?|dinamic[oa]s?|comprometid[oa]s?|puntuales?|organizad[oa]s?|"
    r"detallistas?|flexibles?|adaptables?|honest[oa]s?|cordiales?|amables?|empat(?:[ae]|ic[oa])s?|autonom[oa]s?|"
    r"versatil(?:es)?|polivalente(?:s)?|eficientes?|entusiastas?|capacidad\s+de\s+(?:trabajo|aprendizaje)"
    r"|en\s+el\s+(?:puesto|rubro|area|cargo)"
)
_GENERIC_TRAIT_RE = re.compile(rf"(?:{_GENERIC_TRAIT_PHRASE})")
_GENERIC_SEP_RE = re.compile(r"[\s,:;/–—-]+")
_GENERIC_CONJ_RE = re.compile(r"(?:y|o|e)\b")
_STANDALONE_EXPERIENCE_RE = re.compile(
    r"^(?:con|sin)\s+(?:o\s+sin\s+)?experiencia(?:\s+(?:previa|comprobable|minima|excluyente))?"
    r"(?:\s+en\s+el\s+(?:puesto|rubro|area|cargo))?$"
)


def _is_generic_tail(tail: str) -> bool:
    """Linear scan over separators, optional y/o/e conjunctions, and generic traits."""
    pos = 0
    end = len(tail)
    count = 0
    while pos < end:
        sep = _GENERIC_SEP_RE.match(tail, pos)
        sep_len = (sep.end() - pos) if sep else 0
        if count > 0 and sep_len == 0:
            return False
        pos += sep_len
        if pos >= end:
            break
        if count > 0:
            conj = _GENERIC_CONJ_RE.match(tail, pos)
            if conj:
                pos = conj.end()
                sep = _GENERIC_SEP_RE.match(tail, pos)
                if not sep or sep.end() == pos:
                    return False
                pos = sep.end()
                if pos >= end:
                    return False
        trait = _GENERIC_TRAIT_RE.match(tail, pos)
        if not trait or trait.end() == pos:
            return False
        if trait.end() < end and tail[trait.end()].isalnum():
            return False
        pos = trait.end()
        count += 1
    return count > 0


def _is_generic_role(value: str) -> bool:
    """True for generic placeholder role labels that identify no real job or area."""
    key = fold(value).strip(" .,;:-–—/")
    if not key:
        return False
    if _STANDALONE_EXPERIENCE_RE.fullmatch(key):
        return True
    match = _GENERIC_NOUN_RE.fullmatch(key)
    if not match:
        return False
    tail = (match.group(1) or "").strip(" .,;:-–—/")
    return not tail or _is_generic_tail(tail)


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
        if uncertain and fold(group["role"]) == fold(original):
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


DAILY_VIEWS = {
    "new": "Nuevas hoy",
    "affinity": "Afinidad ≥ 90%",
    "saved": "De las nuevas, guardadas",
}


def in_daily_view(item, published_on, daily, tracking=None):
    if not item.get("role") or item.get("status") == "Vencida" or item.get("first_published") != published_on:
        return False
    if daily == "affinity":
        score = item.get("score")
        return score is not None and score >= 90
    if daily == "saved":
        record = (item.get("tracking") or {}) if tracking is None else tracking
        return bool(record.get("favorite") or record.get("state") in ("guardada", "por_preparar"))
    return True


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
    known_location=False,
    known_validity=False,
    cit_path=None,
    today=None,
    sort="date",
    modality="",
    state="",
    favorite=False,
    compatible=False,
    discarded=False,
    tracking_db=None,
    cit_link_data=False,
    daily="",
    published_on="",
):
    return _search_impl(
        q, city, source, channel, shift, age, section,
        hide_expired=hide_expired, known_location=known_location, known_validity=known_validity,
        cit_path=cit_path, today=today, sort=sort,
        modality=modality, state=state, favorite=favorite, compatible=compatible,
        discarded=discarded, tracking_db=tracking_db, cit_link_data=cit_link_data,
        daily=daily, published_on=published_on,
    )


def override_alias_ids(target_id, *, cit_path=None, tracking_db=None):
    """Return known canonical/historical alias IDs bound to ``target_id`` (excluding itself)."""
    if not target_id or not (target_id.startswith("vac-") or target_id.startswith("emp-")):
        return ()
    aliases_by_target = _search_impl(
        "", "", "", "", "", "", "jobs",
        cit_path=cit_path, tracking_db=tracking_db, collect_aliases=True,
    )
    return aliases_by_target.get(target_id, ())


def _search_impl(
    q="",
    city=CITY,
    source="",
    channel="",
    shift="",
    age="",
    section="jobs",
    *,
    hide_expired=False,
    known_location=False,
    known_validity=False,
    cit_path=None,
    today=None,
    sort="date",
    modality="",
    state="",
    favorite=False,
    compatible=False,
    discarded=False,
    tracking_db=None,
    collect_aliases=False,
    cit_link_data=False,
    daily="",
    published_on="",
):
    from .db.tracking import STATES, get_profile, list_discards, list_overrides, list_tracking
    from .ranking import normalize_profile, profile_version, rank

    today = today or datetime.now(ZONE).date()
    if sort not in ("date", "score") or (state and state not in STATES):
        raise ValueError("Orden o estado inválido.")
    filters = {"source": source, "channel": channel, "shift": shift, "age": age}
    if section not in ("jobs", "companies") or any(
        v and v not in FILTERS[k] for k, v in filters.items()
    ):
        raise ValueError("Filtro inválido")
    if daily or published_on:
        if daily not in DAILY_VIEWS or date.fromisoformat(published_on).isoformat() != published_on:
            raise ValueError("Resumen diario inválido.")
    cit, catalog, cache = paths()
    if _WORKSPACE_PATHS.get() is not None:
        if (cit_path is not None and Path(cit_path) != cit) or (
            tracking_db is not None and Path(tracking_db) != catalog
        ):
            raise ValueError("Las rutas explícitas deben pertenecer al espacio activo.")
        cit_path, tracking_db = cit, catalog
    rows, warnings = [], []
    discard_available = True
    override_available = True
    db_path = tracking_db if tracking_db is not None else catalog
    try:
        profile = get_profile(db_path=db_path)
    except (sqlite3.Error, OSError, ValueError):
        profile = normalize_profile({})
        warnings.append("No se pudo leer el perfil local.")
    try:
        tracking = {item["target_id"]: item for item in list_tracking(db_path=db_path)}
    except (sqlite3.Error, OSError, ValueError):
        tracking, discard_available = {}, False
        warnings.append("No se pudo leer el seguimiento local.")
    try:
        discards = list_discards(db_path=db_path)
    except (sqlite3.Error, OSError, ValueError):
        discards, discard_available = {}, False
        warnings.append("No se pudieron leer los descartes locales.")
    try:
        overrides = list_overrides(db_path=db_path)
    except (sqlite3.Error, OSError, ValueError):
        overrides, override_available = {}, False
        warnings.append("No se pudieron leer las correcciones locales.")
    cit_by_fp = {}
    source_warnings = []
    local_source_readable = False
    local_errors = {}
    for path, reader, labels in (
        (cit_path if cit_path is not None else cit, _read_cit, ("CIT",)),
        (catalog, local_catalogue, ("Web", "ATICMA")),
    ):
        try:
            if path.is_file():
                if reader is _read_cit:
                    cit_items, cit_by_fp = reader(path)
                    rows.extend(cit_items)
                else:
                    rows.extend(reader(path))
                local_source_readable = True
        except (sqlite3.Error, OSError, ValueError):
            for label in labels:
                local_errors[label] = "No se pudo leer la base local."
    from .search_refresh import cached, configured, enabled

    extra, states = cached(cache)
    for item in extra:
        if item["source"] == "CIT":
            # CIT has no structured shift or deadline. Reparse cached evidence.
            item["shift"] = schedule(item["evidence"])
            if original := item.get("cit_text"):
                item["until"] = explicit_expiration(original)
            else:
                # Older rows can lose the line break that marks a closing label.
                item["until"] = explicit_expiration(item["evidence"], fallback=item["until"])
    selected = enabled()
    if states.get("Actualización"):
        source_warnings.append("No se pudo leer la caché local de fuentes.")
    for label in SOURCES:
        source_state = states.setdefault(label, {
            "stamp": "", "error": "", "status": "uninitialized",
        })
        source_state["configured"] = configured(label)
        errors = [message for message in (local_errors.get(label), source_state.get("local_error")) if message]
        if errors:
            if label in selected and source_state["error"] and source_state["error"] not in errors:
                errors.append(source_state["error"])
            source_state["local_error"] = " ".join(errors)
            diagnostic = "error"
        elif label not in selected:
            diagnostic = "disabled"
        elif not source_state["configured"]:
            diagnostic = "unconfigured"
        elif source_state.get("stale") and source_state["status"] in ("fresh", "empty"):
            diagnostic = "stale"
        else:
            diagnostic = source_state["status"]
        source_state["diagnostic_status"] = diagnostic
        if diagnostic == "disabled" or (source and label != source):
            continue
        detail = {
            "unconfigured": "Pendiente de configuración.",
            "uninitialized": "Sin lectura.",
            "stale": "Última lectura desactualizada.",
            "partial": source_state["error"] or "Lectura parcial.",
            "error": source_state.get("local_error") or source_state["error"] or "Falló la consulta.",
        }.get(diagnostic)
        if detail:
            source_warnings.append(label + " · " + detail)
    warnings.extend(source_warnings)
    indexed_by_source = Counter(item["source"] for item in (*rows, *extra) if item["role"])

    # A partial public refresh must never erase other roles at this employer.
    def origin_key(v):
        key = identity(v)
        if v["source"] == "CIT" and v["evidence"]:
            from .cit.extract import review_stored_title

            corrected, _ = review_stored_title(v["role"], v["evidence"])
            if corrected != "Puesto por identificar":
                key = (key[0], role_key(corrected), key[2])
        return (
            v["source"],
            key,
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

    local_origins = [*rows, *cit_by_fp.values()]
    cit_sources = [*local_origins, *extra]
    collections = (local_origins, extra)
    assets = dict(zip(map(id, cit_sources), cit_asset_keys(cit_sources, collections=collections)))
    local_by_asset = {
        assets[id(item)]: item for item in cit_by_fp.values() if assets[id(item)]
    }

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
            asset = assets[id(v)]
            meta = local_by_asset.get(asset)
            if meta:
                item["notice_id"] = meta["notice_id"]
                item["application_status"] = meta["application_status"]
                item["other_urls"] = _merge_other_urls(item, [meta["url"], *meta["other_urls"]])
                _merge_publications(item, meta)
                item["_cit_discarded"] = meta["_cit_discarded"]
                item["original_roles"] = strings([*item.get("original_roles", []), meta["role"]])
                if meaningful_role(meta["role"]) and not meaningful_role(item["role"]):
                    item["role"] = meta["role"]
                refreshed_fps.add(asset)
            if asset in cit_extra_by_fp:
                prev = cit_extra_by_fp[asset]
                newer, older = (
                    (item, prev)
                    if (meaningful_role(item["role"]), item["published"], item["detected"])
                    >= (meaningful_role(prev["role"]), prev["published"], prev["detected"])
                    else (prev, item)
                )
                newer["other_urls"] = _merge_other_urls(
                    newer,
                    [older["url"], *(older.get("other_urls") or [])],
                )
                _merge_publications(newer, older)
                newer["original_roles"] = strings([
                    *newer.get("original_roles", []), *older.get("original_roles", []), older["role"],
                ])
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
        local_asset = assets[id(local_row)]
        if local_fp and (not allow_fingerprinted or local_asset in refreshed_fps):
            return False
        if "notice_id" in local_row:
            item["notice_id"] = local_row["notice_id"]
            item["application_status"] = local_row.get("application_status", "")
        if local_row.get("other_urls"):
            item["other_urls"] = _merge_other_urls(item, local_row["other_urls"])
        _merge_publications(item, local_row)
        item["_cit_discarded"] = local_row["_cit_discarded"]
        if local_fp:
            item["fingerprint"] = local_fp
        refreshed_cit_keys.add(key)
        return True

    def inherit_ambiguous_discard(item):
        if any(row["_cit_discarded"] for row in local_cit_by_key.get(origin_key(item), [])):
            item["_cit_discarded"] = True
            item["_discard_ambiguous"] = True

    for asset, item in cit_extra_by_fp.items():
        if asset not in refreshed_fps and not _attach_legacy(item, allow_fingerprinted=False):
            if not cit_by_fp.get(item["fingerprint"]):
                inherit_ambiguous_discard(item)

    for item in unfp_cit_extra:
        key = origin_key(item)
        if _attach_legacy(item, allow_fingerprinted=True):
            other_extra.append(item)
        elif (
            len(local_cit_by_key.get(key, ())) != 1
            or legacy_extra_by_key.get(key, 0) > 1
        ):
            inherit_ambiguous_discard(item)
            other_extra.append(item)

    merged = []
    for v in rows:
        if v["source"] != "CIT":
            if origin_key(v) not in refreshed_non_cit:
                merged.append(v)
            continue
        if assets[id(v)] in refreshed_fps:
            continue
        if origin_key(v) in refreshed_cit_keys:
            continue
        merged.append(v)
    merged.extend(cit_extra_by_fp.values())
    merged.extend(other_extra)
    rows = merged
    _resolve_cit_targets(rows, tracking, discards, collections=collections, overrides=overrides)
    terms = [
        query_key(term)
        for term in re.split(r"[,;\n]|\s+o\s+", q, flags=re.IGNORECASE)
        if fold(term)
    ]
    groups = consolidate(
        rows, today, tracking, discards=discards, discard_available=discard_available, cit_link_data=cit_link_data,
    )

    alias_map = {}
    for group in groups:
        has_cit = "CIT" in group["sources"]
        if has_cit:
            _review_cit(group)
        has_directory = any(src in ("Web", "ATICMA") for src in group["sources"])
        cit_kept = (
            has_cit
            and not group.get("uncertain_title")
            and any(
                o["source"] == "CIT" and o["role"] and fold(o["role"]) == fold(group["role"])
                for o in group["origins"]
            )
        )
        if has_directory and not cit_kept:
            if _is_generic_role(group["role"]):
                group.update(role="Puesto por identificar", review=True, uncertain_title=True)
        elif not has_directory and fold(group["role"]) in {"persona", "personas"}:
            group.update(role="Puesto por identificar", review=True, uncertain_title=True)
        raw_override = group.pop("_override_record", None)
        override_rec = overrides.get(group["target_id"]) or raw_override
        _apply_override(group, override_rec, today, override_available=override_available)
        group_aliases = group.pop("_override_aliases", ())
        group_ambiguous = group.pop("_override_ambiguous", False)
        if collect_aliases and group["target_id"] and not group_ambiguous and group_aliases:
            alias_map[group["target_id"]] = group_aliases
    if collect_aliases:
        return alias_map

    def keep(g):
        if g["discarded"] != discarded:
            return False
        if not discarded and state != "archivada" and g["tracking"].get("state") == "archivada":
            return False
        if hide_expired and g["role"] and g["status"] == "Vencida":
            return False
        if known_validity and g["role"] and g["status"] not in ("Vigente", "Vencida"):
            return False
        if state and state != g["tracking"].get("state", "nueva"):
            return False
        if favorite and not g["tracking"].get("favorite"):
            return False
        if modality:
            if "modality" in g.get("override", {}):
                if fold(g["modality"]) != fold(modality):
                    return False
            elif not any(fold(o["modality"]) == fold(modality) for o in g["origins"]):
                return False
        if terms and not any(
            t in query_key(g["role"] + " " + g["employer"]) for t in terms
        ):
            return False
        if known_location and fold(g["location"]) in ("", fold(UNKNOWN)):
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

    filtered = []
    for item in filter(keep, groups):
        if daily and not in_daily_view(item, published_on, "new"):
            continue
        item.update(rank(_rank_view(item), profile) if item["role"] and not item.get("uncertain_title") else {
            "score": None, "reasons": [], "score_coverage": None,
            "score_blocked": False, "score_version": 1,
        })
        if compatible and item["score_blocked"]:
            continue
        if daily and not in_daily_view(item, published_on, daily):
            continue
        filtered.append(item)
    filtered_companies = sum(not item["role"] for item in filtered)
    items = sorted(
        (item for item in filtered if bool(item["role"]) == (section == "jobs")),
        key=lambda g: (g["published"] or g["detected"], g["role"], g["employer"]),
        reverse=True,
    )
    if sort == "score":
        items.sort(key=lambda g: (
            g["score_blocked"],
            -(g["score"] if g["score"] is not None else -1),
            g["first_published"] == "",
            -date.fromisoformat(g["first_published"]).toordinal() if g["first_published"] else 0,
            g["target_id"],
        ))
    catalog_counts = defaultdict(Counter)
    for group in groups:
        section_key = "jobs" if group["role"] else "companies"
        if group["discarded"]:
            bucket = "discarded"
        elif group["tracking"].get("state") == "archivada":
            bucket = "archived"
        else:
            bucket = "visible"
        for label in group["sources"]:
            catalog_counts[label, section_key][bucket] += 1
    last_detection = {}
    for row in rows:
        label = row["source"]
        last_detection[label] = max(last_detection.get(label, ""), row["detected"])
    visible_by_source = Counter(src for item in items if item["role"] for src in item["sources"])
    for label in SOURCES:
        jobs_by_status = catalog_counts[label, "jobs"]
        companies_by_status = catalog_counts[label, "companies"]
        consolidated = sum(jobs_by_status.values())
        visible = visible_by_source[label]
        # Snapshot totals include the historical catalogue, independently
        # of the last manual refresh. A merged group can have several origins.
        states[label]["catalog_jobs"] = consolidated
        states[label]["catalog_companies"] = sum(companies_by_status.values())
        states[label]["catalog_counts"] = {"jobs": jobs_by_status, "companies": companies_by_status}
        states[label]["last_detection"] = last_detection.get(label, "")
        states[label]["index_stages"] = {
            "duplicates": max(0, indexed_by_source[label] - consolidated),
            "excluded": consolidated - visible,
            "visible": visible,
        }
    companies = sum(not g["role"] for g in groups)
    return {
        "items": items,
        "warnings": warnings,
        "sources_partial": bool(source_warnings),
        "search_available": local_source_readable or bool(extra) or any(
            state["stamp"] and not state["error"] for state in states.values()
        ),
        "states": states,
        "ranking_profile_version": profile_version(profile),
        "total": len(items),
        "jobs": len(groups) - companies,
        "companies": companies,
        "filtered_counts": {"jobs": len(filtered) - filtered_companies, "companies": filtered_companies},
        "sources": len({v["source"] for v in rows}),
    }
