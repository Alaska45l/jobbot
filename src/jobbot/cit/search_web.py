"""The search entry point deliberately has no sender or background lifespan."""

from __future__ import annotations

import asyncio
import importlib
import inspect
import re
import secrets
import sqlite3
import uuid
from datetime import date
from html import escape
from pathlib import Path
from urllib.parse import parse_qs, parse_qsl, urlencode, urlsplit, urlunsplit

from fastapi import HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse

from ..himalayas import Preview
from ..jobicy import JobicyClient
from ..search import CITY, DAILY_VIEWS, FILTERS, UNKNOWN, paths, search
from ..search_refresh import enabled, refresh
from .site import local_app
from .store import Conflict, DiscardDecision

SORTS = ("date", "score")
TRACKING_STATES = (
    "nueva",
    "revisada",
    "guardada",
    "por_preparar",
    "postulada",
    "entrevista",
    "rechazada",
    "contratada",
    "archivada",
)
APPLIED_STATES = frozenset({"postulada", "entrevista", "rechazada", "contratada"})
ACTIVE_STATES = frozenset({"postulada", "entrevista"})
FINAL_STATES = frozenset({"rechazada", "contratada"})
STATE_LABELS = {
    "nueva": "Nueva",
    "revisada": "Revisada",
    "guardada": "Guardada",
    "por_preparar": "Por preparar",
    "postulada": "Postulada",
    "entrevista": "Entrevista",
    "rechazada": "Rechazada",
    "contratada": "Contratada",
    "archivada": "Archivada",
    "activas": "Activas",
    "finalizadas": "Finalizadas",
}
KIND_LABELS = {"vinculada": "Vinculada", "espontanea": "Espontánea"}
REASON_LABELS = {
    "cumplido": "Cumplido",
    "incompatible": "Incompatible",
    "desconocido": "Desconocido",
    "deseable": "Deseable",
}
WEIGHT_FIELDS = (
    ("puesto", "Puesto"),
    ("experiencia", "Experiencia"),
    ("habilidades", "Habilidades"),
    ("localidad", "Localidad"),
    ("jornada", "Jornada"),
    ("modalidad", "Modalidad"),
    ("antiguedad", "Antigüedad"),
    ("obligatorios", "Obligatorios"),
    ("canal", "Canal"),
    ("vigencia", "Vigencia"),
    ("disponibilidad", "Disponibilidad"),
)
PRESET_ROLES = (
    "Caja",
    "Reposición",
    "Atención al cliente",
    "Administración",
    "Comercial",
    "Sin experiencia",
)
SHIFT_OPTIONS = ("Completa", "Parcial", "Rotativa")
MODALITY_OPTIONS = ("Presencial", "Híbrida", "Remota")
AVAILABILITY_OPTIONS = ("Inmediata", "Mañana", "Tarde", "Noche", "Fines de semana")
CHANNEL_OPTIONS = ("Formulario", "Correo", "WhatsApp", "Presencial", "Teléfono")


def new_operation_id() -> str:
    return uuid.uuid4().hex


def validate_sort(value: str) -> str:
    sort = value or "date"
    if sort not in SORTS:
        raise HTTPException(400, "Orden inválido.")
    return sort


def tracking_module():
    """Return jobbot.db.tracking when available in this build, else None."""
    try:
        return importlib.import_module("jobbot.db.tracking")
    except ModuleNotFoundError as exc:
        if exc.name == "jobbot.db.tracking":
            return None
        raise


def _db_kwargs(db_path: Path | None) -> dict:
    return {"db_path": db_path} if db_path is not None else {}


def read_tracking_safe(*, db_path: Path | None = None) -> tuple[list[dict] | None, str]:
    mod = tracking_module()
    if mod is None:
        return None, "Seguimiento local no disponible todavía en este backend."
    try:
        rows = list(mod.list_tracking(**_db_kwargs(db_path)) or [])
        if any(not isinstance(row, dict) or not isinstance(row.get("target_id"), str)
               or not row["target_id"] for row in rows):
            raise ValueError("Seguimiento local inválido.")
        return rows, ""
    except (sqlite3.Error, OSError, ValueError, RuntimeError):
        return None, "No se pudo leer el seguimiento local."


def tracking_by_target(records: list[dict] | None) -> dict[str, dict]:
    return {rec["target_id"]: rec for rec in records or []}


def read_profile_safe(*, db_path: Path | None = None) -> tuple[dict | None, str]:
    mod = tracking_module()
    if mod is None:
        return None, "Perfil configurable no disponible todavía en este backend."
    try:
        return dict(mod.get_profile(**_db_kwargs(db_path)) or {}), ""
    except (sqlite3.Error, OSError, ValueError, RuntimeError):
        return {}, "No se pudo leer el perfil local."


def read_history_safe(
    target_id: str, *, db_path: Path | None = None
) -> tuple[list[dict], str]:
    mod = tracking_module()
    if mod is None:
        return [], "Historial no disponible todavía en este backend."
    try:
        rows = mod.history(target_id, **_db_kwargs(db_path))
        return list(rows or []), ""
    except (sqlite3.Error, OSError, ValueError, RuntimeError):
        return [], "No se pudo leer el historial local."


def read_discards_safe(*, db_path: Path | None = None) -> tuple[dict[str, dict] | None, str]:
    """Read reversible discard decisions without creating or migrating storage."""
    mod = tracking_module()
    if mod is None or not hasattr(mod, "list_discards"):
        return None, "Descarte local no disponible todavía en este backend."
    try:
        records = mod.list_discards(**_db_kwargs(db_path)) or {}
        if not isinstance(records, dict) or any(
            not isinstance(target_id, str)
            or not target_id
            or not isinstance(record, dict)
            or record.get("target_id") != target_id
            or type(record.get("discarded")) is not bool
            or type(record.get("version")) is not int
            for target_id, record in records.items()
        ):
            raise ValueError("Decisiones de descarte locales inválidas.")
        return records, ""
    except (sqlite3.Error, OSError, ValueError, RuntimeError):
        return None, "No se pudieron leer los descartes locales."


def annotate_discards(rows: list[dict], records: dict[str, dict] | None) -> list[dict]:
    """Apply explicit decisions over legacy flags and gate writes safely."""
    decisions = records or {}
    result = []
    for original in rows:
        row = dict(original)
        target_id = row.get("target_id")
        decision = decisions.get(target_id) if isinstance(target_id, str) else None
        if decision is not None:
            row["discarded"] = decision["discarded"]
            row["discard_version"] = decision["version"]
        else:
            row.setdefault("discarded", False)
            row.setdefault("discard_version", 0)
        row["discard_available"] = bool(
            records is not None
            and isinstance(target_id, str)
            and target_id
            and row.get("discard_available", True)
        )
        result.append(row)
    return result


def read_overrides_safe(*, db_path: Path | None = None) -> tuple[dict[str, dict] | None, str]:
    """Read manual extracted-field corrections without creating or migrating storage."""
    mod = tracking_module()
    if mod is None or not hasattr(mod, "list_overrides"):
        return None, "Correcciones locales no disponibles en este backend."
    try:
        records = mod.list_overrides(**_db_kwargs(db_path)) or {}
        if not isinstance(records, dict) or any(
            not isinstance(target_id, str)
            or not target_id
            or not isinstance(record, dict)
            or record.get("target_id") != target_id
            or not isinstance(record.get("fields"), dict)
            or type(record.get("version")) is not int
            for target_id, record in records.items()
        ):
            raise ValueError("Correcciones locales inválidas.")
        return records, ""
    except (sqlite3.Error, OSError, ValueError, RuntimeError):
        return None, "No se pudieron leer las correcciones locales."


def annotate_overrides(rows: list[dict], records: dict[str, dict] | None) -> list[dict]:
    """Gate manual correction forms safely when override storage cannot be read."""
    overrides = records or {}
    result = []
    for original in rows:
        row = dict(original)
        target_id = row.get("target_id")
        rec = overrides.get(target_id) if isinstance(target_id, str) else None
        row.setdefault("override", {})
        row.setdefault("original_fields", {})
        row.setdefault("override_updated_at", "")
        if rec is not None:
            row["override_version"] = rec["version"]
        else:
            row.setdefault("override_version", 0)
        row["override_available"] = bool(
            records is not None
            and isinstance(target_id, str)
            and target_id
            and row.get("override_available", True)
        )
        result.append(row)
    return result


OVERRIDE_NOTICE_MESSAGES = {
    "saved": "Corrección manual guardada. El aviso original y el historial se conservan intactos.",
    "reset": "Se restablecieron los datos originales extraídos.",
    "conflict": "La corrección cambió en otra vista. Recargá e intentá de nuevo.",
    "read": "No se pudo leer o guardar la corrección local. El aviso original sigue intacto.",
}


def override_problem(message: str, status: int, *, back: str = "/buscar") -> HTMLResponse:
    safe_back = safe_internal_return(back, "/buscar")
    return HTMLResponse(
        '<!doctype html><html lang="es-AR"><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        '<title>Corrección de datos · T.E.R.O · INVARIANT</title>'
        '<body style="margin:0;background:#232425;color:#efece7;'
        'font:14px/1.55 ui-monospace,Consolas,monospace;padding:20px">'
        '<main style="max-width:620px;margin:24px auto;background:#2e3031;'
        'border:1px solid #505355;border-radius:2px;padding:18px 20px">'
        '<div style="color:#ff783e;font-size:11px;font-weight:700;letter-spacing:1.2px">// CORRECCIÓN MANUAL</div>'
        '<h1 style="margin:4px 0 10px;font-size:20px">No se pudo guardar la corrección</h1>'
        f'<p role="alert" style="color:#f08078;background:#351d1b;border:1px solid #6b3430;'
        f'border-radius:2px;padding:10px 12px">{escape(message)}</p>'
        f'<p style="margin-top:14px"><a href="{escape(safe_back)}" style="color:#83d6b0">← {escape(return_label(safe_back))}</a></p>'
        '<p style="font-size:12px;color:#c5c8ca">El aviso original, tu historial y tus decisiones no fueron modificados.</p>'
        '</main></body></html>',
        status_code=status,
    )


DISCARD_SCOPE_NOTICE = "El cambio en Explorar conserva los borradores y envíos de la bandeja CIT."


def call_search(
    *,
    params: dict,
    hide_expired: bool,
    cit_path=None,
    sort: str = "date",
    discarded: bool = False,
    tracking_db: Path | None = None,
    cit_link_data: bool = False,
) -> dict:
    signature = inspect.signature(search).parameters
    supports_sort = "sort" in signature
    kwargs = {"hide_expired": hide_expired, "cit_path": cit_path}
    if supports_sort:
        kwargs["sort"] = sort
    if "discarded" in signature:
        kwargs["discarded"] = discarded
    if "tracking_db" in signature:
        kwargs["tracking_db"] = tracking_db
    if cit_link_data and "cit_link_data" in signature:
        kwargs["cit_link_data"] = True
    data = search(**params, **kwargs)
    if not supports_sort and sort == "score":
        ordered = sorted(
            data["items"],
            key=lambda g: (
                g.get("score") is not None,
                g.get("score") if isinstance(g.get("score"), (int, float)) else -1,
                g.get("published") or g.get("detected") or "",
                g.get("role") or "",
                g.get("employer") or "",
            ),
            reverse=True,
        )
        data = {**data, "items": ordered}
    return data


async def parse_form_urlencoded(
    request: Request,
    csrf_token: str,
    *,
    max_bytes: int = 48 * 1024,
    max_fields: int = 60,
    token_field: str = "token",
) -> dict[str, list[str]]:
    if (
        request.headers.get("content-type", "").split(";")[0].strip().lower()
        != "application/x-www-form-urlencoded"
    ):
        raise HTTPException(415, "Formato de formulario inválido.")
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > max_bytes:
            raise HTTPException(413, "Formulario demasiado grande.")
    try:
        fields = parse_qs(
            body.decode("utf-8"),
            keep_blank_values=True,
            max_num_fields=max_fields,
            errors="strict",
        )
    except (UnicodeError, ValueError) as exc:
        raise HTTPException(400, "Formulario inválido.") from exc
    token = fields.get(token_field, [""])[0]
    if not secrets.compare_digest(token.encode("utf-8"), csrf_token.encode("utf-8")):
        raise HTTPException(403, "Formulario vencido. Volvé a abrir la página.")
    return fields


def discard_items(*, cit_path, tracking_db, source=""):
    """Find opportunities and their CIT origins across all discard states."""
    for discarded, state in ((False, ""), (True, ""), (False, "archivada")):
        snapshot = call_search(
            params={"city": "", "source": source, "state": state},
            hide_expired=False, cit_path=cit_path, discarded=discarded, tracking_db=tracking_db,
        )
        for item in snapshot["items"]:
            origin_ids = {
                origin["notice_id"] for origin in item["origins"]
                if origin["source"] == "CIT" and origin.get("notice_id") is not None
            }
            yield item, origin_ids


_SAFE_FRAGMENT_RE = re.compile(r"^[A-Za-z0-9_-]{1,100}$")
_SAFE_NOTICE_PATH_RE = re.compile(r"^/avisos/[0-9]+$")
_SAFE_RETURN_PATHS = frozenset({
    "/",
    "/telefono",
    "/presenciales",
    "/historial",
    "/descartados",
    "/inicio",
    "/buscar",
    "/guardadas",
    "/oportunidades/detalle",
    "/seguimiento",
    "/seguimiento/detalle",
    "/preparar",
    "/curriculums",
    "/fuentes",
    "/configuracion",
})


def card_anchor(target_id: str | None) -> str:
    """Deterministic, CSS/HTML-safe anchor ID for an opportunity or tracking row."""
    raw = str(target_id or "").strip()
    if not raw:
        return ""
    slug = re.sub(r"[^A-Za-z0-9_-]", "-", raw).strip("-")[:80]
    return f"opp-{slug}" if slug else ""


def with_fragment(url: str, fragment: str) -> str:
    """Attach a validated anchor fragment to an internal URL."""
    clean = str(fragment or "").lstrip("#").strip()
    if not url or not clean or not _SAFE_FRAGMENT_RE.match(clean):
        return url
    parsed = urlsplit(url)
    return urlunsplit(("", "", parsed.path, parsed.query, clean))


def strip_fragment(url: str) -> str:
    parsed = urlsplit(url)
    return urlunsplit(("", "", parsed.path, parsed.query, ""))


def safe_internal_return(raw: str | None, fallback: str) -> str:
    """Accept only internal JobBot paths with optional query and safe #fragment."""
    value = str(raw or "").strip()
    if not value or not value.startswith("/") or value.startswith("//"):
        return fallback
    if any(ord(char) < 32 or char == "\\" for char in value):
        return fallback
    parsed = urlsplit(value)
    if parsed.scheme or parsed.netloc:
        return fallback
    if parsed.path not in _SAFE_RETURN_PATHS and not _SAFE_NOTICE_PATH_RE.match(parsed.path):
        return fallback
    if parsed.fragment and not _SAFE_FRAGMENT_RE.match(parsed.fragment):
        return fallback
    return urlunsplit(("", "", parsed.path, parsed.query, parsed.fragment))


def return_label(url: str) -> str:
    """Human-readable label for a validated internal back link."""
    parsed = urlsplit(url or "")
    path = parsed.path
    query = parse_qs(parsed.query)
    if path == "/inicio":
        return "Volver a Inicio"
    if path == "/buscar":
        if query.get("discarded") == ["1"]:
            return "Volver a Descartadas"
        if query.get("section") == ["companies"]:
            return "Volver a Empresas"
        return "Volver a Explorar"
    if path == "/guardadas":
        return "Volver a Guardadas"
    if path == "/oportunidades/detalle":
        return "Volver a la ficha"
    if path == "/seguimiento/detalle":
        return "Volver al seguimiento"
    if path == "/seguimiento":
        return "Volver a Postulaciones"
    if path == "/preparar":
        return "Volver a preparación"
    if _SAFE_NOTICE_PATH_RE.match(path):
        return "Volver al aviso CIT"
    labels = {
        "/": "Volver a Por revisar",
        "/telefono": "Volver a Teléfono",
        "/presenciales": "Volver a Presencial",
        "/historial": "Volver a Historial",
        "/descartados": "Volver a Descartados",
        "/curriculums": "Volver a Mis CV",
        "/fuentes": "Volver a Fuentes",
        "/configuracion": "Volver a Configuración",
    }
    return labels.get(path, "Volver")


def discard_problem(message, status, *, action=None, fields=None, back="/buscar"):
    safe_back = safe_internal_return(back, "/buscar")
    retry_form = ""
    if action and fields:
        inputs = "".join(
            f'<input type="hidden" name="{escape(key)}" value="{escape(value)}">'
            for key, value in fields.items()
        )
        retry_form = (
            f'<form method="post" action="{escape(action)}" style="margin:14px 0">{inputs}'
            '<button type="submit" style="background:#ff783e;color:#111214;border:1px solid #ff783e;'
            'padding:8px 14px;border-radius:2px;font:inherit;font-weight:700;cursor:pointer">'
            'Reintentar la sincronización</button></form>'
        )
    return HTMLResponse(
        '<!doctype html><html lang="es-AR"><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        '<title>Descartes CIT · T.E.R.O · INVARIANT</title>'
        '<body style="margin:0;background:#232425;color:#efece7;'
        'font:14px/1.55 ui-monospace,Consolas,monospace;padding:20px">'
        '<main style="max-width:620px;margin:24px auto;background:#2e3031;'
        'border:1px solid #505355;border-radius:2px;padding:18px 20px">'
        '<div style="color:#ff783e;font-size:11px;font-weight:700;letter-spacing:1.2px">// DESCARTES CIT</div>'
        '<h1 style="margin:4px 0 10px;font-size:20px">Descartes CIT</h1>'
        f'<p role="alert" style="color:#f08078;background:#351d1b;border:1px solid #6b3430;'
        f'border-radius:2px;padding:10px 12px">{escape(message)}</p>{retry_form}'
        f'<p style="margin-top:14px"><a href="{escape(safe_back)}" style="color:#83d6b0">← {escape(return_label(safe_back))}</a></p>'
        '<p style="font-size:12px;color:#c5c8ca"><a href="/buscar" style="color:#83d6b0">Ver Explorar</a> · '
        '<a href="/buscar?discarded=1" style="color:#83d6b0">Ver descartadas en Explorar</a></p></main></body></html>',
        status_code=status,
    )


def _safe_next_path(raw: str, fallback: str) -> str:
    candidate = safe_internal_return(raw, "")
    if not candidate:
        return fallback
    path = urlsplit(candidate).path
    if path in ("/inicio", "/buscar", "/guardadas", "/oportunidades/detalle", "/fuentes"):
        return candidate
    return fallback


def create_search_app(port=8766):
    app, views = local_app(port)
    install_search(app, views)

    @app.get("/")
    def home():
        return RedirectResponse("/buscar", 303)

    return app


def install_search(
    app,
    views,
    *,
    cit_path=None,
    sections=None,
    integrated: bool = False,
    tracking_db: Path | None = None,
    csrf: str | None = None,
    cit_store=None,
):
    token = csrf or secrets.token_urlsafe(32)
    remote_preview = Preview()
    jobicy_preview = JobicyClient()

    @app.get("/buscar")
    def results(
        request: Request,
        q: str = "",
        city: str | None = None,
        source: str = "",
        channel: str = "",
        shift: str = "",
        age: str = "",
        section: str = "jobs",
        hide_expired: str = "",
        known_location: str = "",
        known_validity: str = "",
        sort: str = "date",
        page: int = 1,
        ok: str = "",
        discarded: str = "",
        daily: str = "",
        published_on: str = "",
        discard_notice: str = "",
        override_notice: str = "",
        undo_target: str = "",
        undo_operation: str = "",
        undo_next: str = "",
    ):
        if hide_expired not in ("", "1") or discarded not in ("", "1"):
            raise HTTPException(400, "Filtro de vencimiento inválido.")
        if known_location not in ("", "1") or known_validity not in ("", "1"):
            raise HTTPException(400, "Filtro de localidad o vigencia inválido.")
        if discarded == "1":
            section = "jobs"
        daily_date = None
        if daily or published_on:
            try:
                daily_date = date.fromisoformat(published_on)
            except ValueError as exc:
                raise HTTPException(400, "Fecha del resumen inválida.") from exc
            if daily not in DAILY_VIEWS or daily_date.isoformat() != published_on or discarded:
                raise HTTPException(400, "Resumen diario inválido.")
        sort = validate_sort(sort)
        if city is None:
            if discarded == "1":
                resolved_city = ""
            elif integrated:
                profile, _ = read_profile_safe(db_path=tracking_db)
                resolved_city = (
                    str(profile.get("city", CITY))
                    if isinstance(profile, dict)
                    else CITY
                )
            else:
                resolved_city = CITY
        else:
            resolved_city = city
        params = {
            "q": q,
            "city": resolved_city,
            "source": source,
            "channel": channel,
            "shift": shift,
            "age": age,
            "section": section,
        }
        if any(len(value) > 240 for value in params.values()):
            raise HTTPException(400, "Consulta demasiado larga.")
        if daily_date:
            params.update(daily=daily, published_on=published_on)
        known_filters = {
            name: value for name, value in (
                ("known_location", known_location), ("known_validity", known_validity),
            ) if value
        }
        try:
            data = call_search(
                params={**params, **dict.fromkeys(known_filters, True)},
                hide_expired=bool(hide_expired),
                cit_path=cit_path,
                sort=sort,
                discarded=discarded == "1",
                tracking_db=tracking_db,
            )
        except ValueError as exc:
            raise HTTPException(400, "Filtro inválido.") from exc
        except (sqlite3.Error, OSError) as exc:
            raise HTTPException(503, "No se pudo leer la búsqueda local.") from exc
        pages = max(1, (data["total"] + 24) // 25)
        page = max(1, min(page, pages))
        # Preserve exact item dicts returned by search() for CLI/web parity.
        raw_rows = data.pop("items")[(page - 1) * 25 : page * 25]

        params.update(known_filters)
        if hide_expired:
            params["hide_expired"] = "1"
        if discarded:
            params["discarded"] = "1"
        ui_params = {**params, **({"sort": sort} if sort != "date" else {})}

        def link(**values):
            merged = {**ui_params, **values}
            if merged.get("sort") == "date":
                merged.pop("sort", None)
            return "/buscar?" + urlencode(merged)

        tracking_map = {}
        tracking_available = False
        tracking_error = ""
        discard_records = None
        discard_read_error = ""
        override_records = None
        override_read_error = ""
        if integrated:
            tracked, tracking_error = read_tracking_safe(db_path=tracking_db)
            tracking_available = tracked is not None
            tracking_map = tracking_by_target(tracked)
            discard_records, discard_read_error = read_discards_safe(db_path=tracking_db)
            override_records, override_read_error = read_overrides_safe(db_path=tracking_db)
        rows = annotate_discards(raw_rows, discard_records) if integrated else raw_rows
        if integrated:
            rows = annotate_overrides(rows, override_records)

        undo = None
        if integrated and undo_target and undo_operation and discard_records is not None:
            decision = discard_records.get(undo_target)
            if decision and decision.get("discarded") and decision.get("discard_operation_id") == undo_operation:
                try:
                    from datetime import datetime, timezone

                    until = datetime.fromisoformat(decision.get("undo_until", ""))
                    if until.tzinfo is not None and datetime.now(timezone.utc) < until:
                        undo = {
                            "target_id": undo_target,
                            "discard_operation_id": undo_operation,
                            "version": decision["version"],
                            "next": undo_next or "/buscar",
                        }
                except (TypeError, ValueError):
                    undo = None

        return views.TemplateResponse(
            request=request,
            name="search.html",
            context=dict(
                **data,
                rows=rows,
                params=params,
                daily_label=DAILY_VIEWS.get(daily, ""),
                daily_date=daily_date.strftime("%d/%m/%Y") if daily_date else "",
                sort=sort,
                sections=sections,
                integrated=integrated,
                active_nav="companies" if section == "companies" else "buscar",
                filters=FILTERS,
                unknown=UNKNOWN,
                enabled=enabled(),
                token=token,
                csrf=token,
                link=link,
                page=page,
                pages=pages,
                tracking_available=tracking_available,
                tracking_error=tracking_error,
                discard_error=discard_read_error,
                discard_records=discard_records or {},
                discarded=discarded == "1",
                discard_notice_kind=discard_notice,
                discard_notice=(
                    "No se pudo completar el descarte. Revisá el almacenamiento local."
                    if discard_read_error or discard_notice == "read"
                    else "El descarte cambió. Recargá la búsqueda e intentá de nuevo."
                    if discard_notice == "conflict"
                    else "Oportunidad descartada. " + DISCARD_SCOPE_NOTICE
                    if discard_notice == "discarded"
                    else "Oportunidad restaurada. " + DISCARD_SCOPE_NOTICE
                    if discard_notice == "restored"
                    else ""
                ),
                override_error=override_read_error,
                override_notice_kind=override_notice,
                override_notice=(
                    OVERRIDE_NOTICE_MESSAGES["read"]
                    if override_read_error or override_notice == "read"
                    else OVERRIDE_NOTICE_MESSAGES.get(override_notice, "")
                ),
                shift_options=SHIFT_OPTIONS,
                modality_options=MODALITY_OPTIONS,
                channel_options=CHANNEL_OPTIONS,
                undo=undo,
                tracking_map=tracking_map,
                flash_ok="Cambios guardados." if ok else "",
                tracking_states=TRACKING_STATES,
                state_labels=STATE_LABELS,
                reason_labels=REASON_LABELS,
                op_id_factory=new_operation_id,
            ),
        )

    @app.post("/buscar")
    async def explore_remote_jobs(request: Request):
        fields = await parse_form_urlencoded(request, token, max_fields=3)
        if (set(fields) != {"token", "intent", "next"}
                or fields["intent"] not in (["himalayas"], ["jobicy"])
                or len(fields["next"]) != 1 or len(fields["token"]) != 1):
            raise HTTPException(400, "Consulta externa inválida.")
        back = safe_internal_return(fields["next"][0], "/buscar")
        if urlsplit(back).path != "/buscar":
            back = "/buscar"
        provider = fields["intent"][0]
        is_jobicy = provider == "jobicy"
        back = with_fragment(back, f"consulta-{provider}")

        def consult():
            links = set()
            for item, _ in discard_items(cit_path=cit_path, tracking_db=tracking_db):
                for origin in item["origins"]:
                    links.update((origin.get("url"), origin.get("form")))
                    links.update(origin.get("other_urls") or ())
                    links.update(pub.get("url") for pub in origin.get("publications", ()))
            if is_jobicy:
                snapshot = jobicy_preview.snapshot(local_links=links)
                return snapshot.jobs, snapshot.unavailable
            return remote_preview.snapshot(local_links=links)

        try:
            remote_jobs, unavailable = await asyncio.to_thread(consult)
            error = ""
            if unavailable:
                error = f"{provider.capitalize()} no está disponible por el momento."
                if is_jobicy and remote_jobs:
                    error = "No se pudo confirmar la vigencia en Jobicy. Revisá cada aviso en origen."
        except (sqlite3.Error, OSError, ValueError):
            remote_jobs = ()
            error = "No se pudieron comprobar los enlaces del catálogo local."

        return views.TemplateResponse(
            request=request,
            name="himalayas.html",
            context=dict(
                integrated=integrated,
                active_nav="buscar",
                provider=provider,
                remote_jobs=remote_jobs,
                error=error,
                back=back,
            ),
        )

    @app.post("/buscar/actualizar")
    async def update(request: Request):
        fields = await parse_form_urlencoded(
            request, token, max_bytes=2048, max_fields=8, token_field="token"
        )
        try:
            await refresh(fields.get("only", [None])[0] or None, cit_path=cit_path)
        except (ValueError, sqlite3.Error, OSError) as exc:
            raise HTTPException(
                409, "No se pudo actualizar. La búsqueda local sigue disponible."
            ) from exc
        default_dest = "/buscar?" + urlencode(request.query_params)
        dest = _safe_next_path(fields.get("next", [""])[0], default_dest)
        return RedirectResponse(dest, 303)

    if integrated:
        @app.post("/oportunidades/descarte")
        async def change_opportunity_discard(request: Request):
            fields = await parse_form_urlencoded(
                request, token, max_bytes=4096, max_fields=10, token_field="csrf"
            )
            if any(len(values) != 1 for values in fields.values()):
                raise HTTPException(400, "Campos de descarte repetidos.")
            fields = {key: values[0] for key, values in fields.items()}
            intent = fields.get("intent", "")
            target_id = fields.get("target_id", "")
            operation_id = fields.get("operation_id", "")
            raw_version = fields.get("version", "")
            discard_operation_id = fields.get("discard_operation_id", "")
            if intent not in ("discard", "restore", "undo") or not target_id.startswith("vac-") or not operation_id:
                raise HTTPException(400, "Formulario de descarte inválido.")
            try:
                version = int(raw_version)
                if version < 0:
                    raise ValueError
            except ValueError as exc:
                raise HTTPException(400, "Versión de descarte inválida.") from exc
            fallback = "/buscar?discarded=1" if intent == "restore" else "/buscar"
            dest = _safe_next_path(fields.get("next", ""), fallback)
            mod = tracking_module()
            if mod is None:
                raise HTTPException(503, "Descarte local no disponible.")
            desired = intent == "discard"
            kwargs = _db_kwargs(tracking_db)
            result = None
            catalog_written = False

            def write_decision():
                nonlocal result, catalog_written
                records, _ = read_discards_safe(db_path=tracking_db)
                if records is None:
                    raise OSError("No se pudieron leer los descartes.")
                if intent == "undo":
                    result = mod.undo_discard(
                        target_id, discard_operation_id, operation_id=operation_id,
                        version=version, **kwargs,
                    )
                else:
                    result = mod.set_discarded(
                        target_id, desired, operation_id=operation_id, version=version, **kwargs,
                    )
                # The journal can return a successful replay after a newer decision.
                # Such a replay must never apply its old state to CIT.
                if (records.get(target_id) or {}).get("version", 0) > result["version"]:
                    raise RuntimeError("El descarte ya cambió.")
                catalog_written = True

            def synchronize():
                records, _ = read_discards_safe(db_path=tracking_db)
                if records is None:
                    raise OSError("No se pudieron leer los descartes.")
                if cit_store is not None:
                    matches = [
                        (item, origins)
                        for item, origins in discard_items(cit_path=cit_path, tracking_db=tracking_db)
                        if item["target_id"] == target_id
                    ]
                    if not matches:
                        raise Conflict("La oportunidad cambió. Volvé a abrir la búsqueda.")
                    item, origins = matches[0]
                    if len(matches) != 1 or len(origins) > 1 or not item["discard_available"]:
                        raise Conflict("No se pudo verificar una única coincidencia con CIT.")
                    if origins:
                        notice_id = next(iter(origins))
                        notice = cit_store.get_reconciled_notice(notice_id)
                        if notice is None:
                            raise Conflict("El aviso CIT dejó de estar disponible.")

                        def plan_decision():
                            current, _ = read_discards_safe(db_path=tracking_db)
                            if current is None:
                                raise OSError("No se pudieron leer los descartes.")
                            return DiscardDecision(
                                tracking_db or paths()[1], target_id, operation_id,
                                (current.get(target_id) or {}).get("version", 0), write_decision,
                            )

                        cit_store.set_discarded(
                            notice_id, desired, expected_fingerprint=notice["fingerprint"],
                            expected_discarded=bool(notice["discarded"]),
                            synchronize=plan_decision,
                        )
                        return
                write_decision()

            try:
                await asyncio.to_thread(synchronize)
            except Conflict as exc:
                return discard_problem(str(exc), 409, back=dest)
            except RuntimeError:
                return RedirectResponse(_discard_result_url(dest, "conflict"), 303)
            except ValueError as exc:
                raise HTTPException(400, "Formulario de descarte inválido.") from exc
            except (sqlite3.Error, OSError):
                if catalog_written:
                    return discard_problem(
                        "El cambio se guardó en Explorar. No se pudo confirmar en CIT.",
                        503, action="/oportunidades/descarte", fields=fields, back=dest,
                    )
                return RedirectResponse(_discard_result_url(dest, "read"), 303)
            if desired and result.get("discarded"):
                undo_next_clean = strip_fragment(dest)
                return RedirectResponse(
                    _discard_result_url(
                        undo_next_clean,
                        "discarded",
                        undo_target=target_id,
                        undo_operation=result.get("discard_operation_id") or operation_id,
                        undo_next=dest,
                    ),
                    303,
                )
            return RedirectResponse(_discard_result_url(strip_fragment(dest) if intent == "restore" else dest, "restored"), 303)

        @app.post("/oportunidades/corregir")
        async def correct_opportunity_fields(request: Request):
            fields = await parse_form_urlencoded(
                request, token, max_bytes=32 * 1024, max_fields=32, token_field="csrf"
            )
            intent = fields.get("intent", ["save"])[0].strip()
            target_id = fields.get("target_id", [""])[0].strip()
            operation_id = fields.get("operation_id", [""])[0].strip()
            raw_version = fields.get("version", [""])[0].strip()
            source_target_id = fields.get("source_target_id", [""])[0].strip()
            raw_source_version = fields.get("source_version", [""])[0].strip()
            fallback = "/buscar"
            dest = _safe_next_path(fields.get("next", [""])[0], fallback)
            if intent not in ("save", "reset") or not target_id or not (
                target_id.startswith("vac-") or target_id.startswith("emp-")
            ) or not operation_id:
                return override_problem("Formulario de corrección inválido.", 400, back=dest)
            try:
                version = int(raw_version)
                if version < 0:
                    raise ValueError
            except ValueError:
                return override_problem("Versión de corrección inválida.", 400, back=dest)
            source_version: int | None = None
            if source_target_id:
                if (
                    source_target_id == target_id
                    or not (source_target_id.startswith("vac-") or source_target_id.startswith("emp-"))
                ):
                    return override_problem("Alias de corrección inválido.", 400, back=dest)
                try:
                    source_version = int(raw_source_version)
                    if source_version < 1:
                        raise ValueError
                except ValueError:
                    return override_problem("Versión del alias de corrección inválida.", 400, back=dest)
            mod = tracking_module()
            if mod is None or not hasattr(mod, "save_override"):
                return override_problem("Correcciones locales no disponibles en este backend.", 503, back=dest)

            def val(name: str) -> str:
                return fields.get(name, [""])[0].strip()

            if intent == "reset":
                payload: dict = {}
            else:
                payload = {}
                if target_id.startswith("vac-"):
                    payload["role"] = val("override_role")
                payload["employer"] = val("override_employer")
                payload["location"] = val("override_location")
                payload["shift"] = val("override_shift")
                payload["modality"] = val("override_modality")
                payload["until"] = val("override_until")
                payload["channels"] = [c.strip() for c in fields.get("override_channels", []) if c.strip()]
                raw_reqs = fields.get("override_requirements", [""])[0]
                normalized_reqs = raw_reqs.replace("\r\n", "\n").replace("\r", "\n")
                payload["requirements"] = [line.strip() for line in normalized_reqs.splitlines() if line.strip()]

            try:
                from ..search import override_alias_ids

                records, read_err = await asyncio.to_thread(read_overrides_safe, db_path=tracking_db)
                if read_err or records is None:
                    return RedirectResponse(_override_result_url(dest, "read"), 303)
                aliases = await asyncio.to_thread(
                    override_alias_ids, target_id, cit_path=cit_path, tracking_db=tracking_db
                )
                if source_target_id and source_target_id not in aliases:
                    return override_problem(
                        "El alias de la corrección no coincide con esta oportunidad.", 409, back=dest
                    )
                save_kwargs = dict(_db_kwargs(tracking_db))
                if source_target_id:
                    save_kwargs["migrate_from"] = source_target_id
                    save_kwargs["migrate_version"] = source_version
                elif aliases:
                    save_kwargs["conflict_ids"] = aliases
                await asyncio.to_thread(
                    mod.save_override,
                    target_id,
                    payload,
                    operation_id=operation_id,
                    version=version,
                    **save_kwargs,
                )
            except RuntimeError:
                return RedirectResponse(_override_result_url(dest, "conflict"), 303)
            except ValueError as exc:
                return override_problem(str(exc) or "Revisá los datos ingresados.", 422, back=dest)
            except (sqlite3.Error, OSError):
                return RedirectResponse(_override_result_url(dest, "read"), 303)
            return RedirectResponse(_override_result_url(dest, "reset" if intent == "reset" else "saved"), 303)


def _discard_result_url(
    url: str,
    notice: str,
    *,
    undo_target: str = "",
    undo_operation: str = "",
    undo_next: str = "",
) -> str:
    parsed = urlsplit(url)
    preserved = [
        (key, value) for key, value in parse_qsl(parsed.query, keep_blank_values=True)
        if key not in {"discard_notice", "override_notice", "undo_target", "undo_operation", "undo_next"}
    ]
    preserved.append(("discard_notice", notice))
    if undo_target and undo_operation:
        preserved.extend((
            ("undo_target", undo_target),
            ("undo_operation", undo_operation),
            ("undo_next", undo_next),
        ))
    return urlunsplit(parsed._replace(query=urlencode(preserved)))


def _override_result_url(url: str, notice: str) -> str:
    parsed = urlsplit(url)
    preserved = [
        (key, value) for key, value in parse_qsl(parsed.query, keep_blank_values=True)
        if key not in {"override_notice", "discard_notice", "undo_target", "undo_operation", "undo_next", "ok"}
    ]
    preserved.append(("override_notice", notice))
    return urlunsplit(parsed._replace(query=urlencode(preserved)))
