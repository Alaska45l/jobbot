"""The search entry point deliberately has no sender or background lifespan."""

from __future__ import annotations

import importlib
import inspect
import secrets
import sqlite3
import uuid
from pathlib import Path
from urllib.parse import parse_qs, urlencode

from fastapi import HTTPException, Request
from fastapi.responses import RedirectResponse

from ..search import CITY, FILTERS, UNKNOWN, search
from ..search_refresh import enabled, refresh
from .site import local_app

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


def call_search(
    *,
    params: dict,
    hide_expired: bool,
    cit_path=None,
    sort: str = "date",
) -> dict:
    supports_sort = "sort" in inspect.signature(search).parameters
    kwargs = {"hide_expired": hide_expired, "cit_path": cit_path}
    if supports_sort:
        kwargs["sort"] = sort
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


def _safe_next_path(raw: str, fallback: str) -> str:
    if raw in ("/fuentes", "/fuentes#diagnostico"):
        return raw
    if raw == "/buscar" or raw.startswith("/buscar?"):
        return raw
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
):
    token = csrf or secrets.token_urlsafe(32)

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
        sort: str = "date",
        page: int = 1,
        ok: str = "",
    ):
        if hide_expired not in ("", "1"):
            raise HTTPException(400, "Filtro de vencimiento inválido.")
        sort = validate_sort(sort)
        if city is None:
            if integrated:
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
        try:
            data = call_search(
                params=params,
                hide_expired=bool(hide_expired),
                cit_path=cit_path,
                sort=sort,
            )
        except ValueError as exc:
            raise HTTPException(400, "Filtro inválido.") from exc
        except (sqlite3.Error, OSError) as exc:
            raise HTTPException(503, "No se pudo leer la búsqueda local.") from exc
        pages = max(1, (data["total"] + 24) // 25)
        page = max(1, min(page, pages))
        # Preserve exact item dicts returned by search() for CLI/web parity.
        rows = data.pop("items")[(page - 1) * 25 : page * 25]

        if hide_expired:
            params["hide_expired"] = "1"
        ui_params = {**params, **({"sort": sort} if sort != "date" else {})}

        def link(**values):
            merged = {**ui_params, **values}
            if merged.get("sort") == "date":
                merged.pop("sort", None)
            return "/buscar?" + urlencode(merged)

        tracking_map = {}
        tracking_available = False
        tracking_error = ""
        if integrated:
            tracked, tracking_error = read_tracking_safe(db_path=tracking_db)
            tracking_available = tracked is not None
            tracking_map = tracking_by_target(tracked)

        return views.TemplateResponse(
            request=request,
            name="search.html",
            context=dict(
                **data,
                rows=rows,
                params=params,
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
                tracking_map=tracking_map,
                flash_ok="Oportunidad guardada." if ok else "",
                tracking_states=TRACKING_STATES,
                state_labels=STATE_LABELS,
                reason_labels=REASON_LABELS,
                op_id_factory=new_operation_id,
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
