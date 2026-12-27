"""The search entry point deliberately has no sender or background lifespan."""

from __future__ import annotations

import asyncio
import importlib
import inspect
import secrets
import sqlite3
import uuid
from pathlib import Path
from urllib.parse import parse_qs, parse_qsl, urlencode, urlsplit, urlunsplit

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


def call_search(
    *,
    params: dict,
    hide_expired: bool,
    cit_path=None,
    sort: str = "date",
    discarded: bool = False,
    tracking_db: Path | None = None,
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
    if any(ord(char) < 32 or char == "\\" for char in raw):
        return fallback
    if raw == "/inicio":
        return raw
    if raw.startswith("/inicio?"):
        return raw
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
        discarded: str = "",
        discard_notice: str = "",
        undo_target: str = "",
        undo_operation: str = "",
        undo_next: str = "",
    ):
        if hide_expired not in ("", "1") or discarded not in ("", "1"):
            raise HTTPException(400, "Filtro de vencimiento inválido.")
        if discarded == "1":
            section = "jobs"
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
        try:
            data = call_search(
                params=params,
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
        if integrated:
            tracked, tracking_error = read_tracking_safe(db_path=tracking_db)
            tracking_available = tracked is not None
            tracking_map = tracking_by_target(tracked)
            discard_records, discard_read_error = read_discards_safe(db_path=tracking_db)
        rows = annotate_discards(raw_rows, discard_records) if integrated else raw_rows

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
                    else "Oportunidad descartada."
                    if discard_notice == "discarded"
                    else "Oportunidad restaurada."
                    if discard_notice == "restored"
                    else ""
                ),
                undo=undo,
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
            records, _ = read_discards_safe(db_path=tracking_db)
            if records is None:
                return RedirectResponse(_discard_result_url(dest, "read"), 303)
            kwargs = _db_kwargs(tracking_db)
            try:
                if intent == "undo":
                    result = await asyncio.to_thread(
                        mod.undo_discard,
                        target_id,
                        discard_operation_id,
                        operation_id=operation_id,
                        version=version,
                        **kwargs,
                    )
                    return RedirectResponse(_discard_result_url(dest, "restored"), 303)
                desired = intent == "discard"
                result = await asyncio.to_thread(
                    mod.set_discarded,
                    target_id,
                    desired,
                    operation_id=operation_id,
                    version=version,
                    **kwargs,
                )
            except RuntimeError:
                return RedirectResponse(_discard_result_url(dest, "conflict"), 303)
            except ValueError as exc:
                raise HTTPException(400, "Formulario de descarte inválido.") from exc
            except (sqlite3.Error, OSError):
                return RedirectResponse(_discard_result_url(dest, "read"), 303)
            if desired and result.get("discarded"):
                return RedirectResponse(
                    _discard_result_url(
                        dest,
                        "discarded",
                        undo_target=target_id,
                        undo_operation=result.get("discard_operation_id") or operation_id,
                        undo_next=dest,
                    ),
                    303,
                )
            return RedirectResponse(_discard_result_url(dest, "restored"), 303)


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
        if key not in {"discard_notice", "undo_target", "undo_operation", "undo_next"}
    ]
    preserved.append(("discard_notice", notice))
    if undo_target and undo_operation:
        preserved.extend((
            ("undo_target", undo_target),
            ("undo_operation", undo_operation),
            ("undo_next", undo_next),
        ))
    return urlunsplit(parsed._replace(query=urlencode(preserved)))
