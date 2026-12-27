"""Bandeja local para revisar un aviso, preparar el correo y confirmarlo."""

from __future__ import annotations

import asyncio
import os
import secrets
import sqlite3
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response

from jobbot.cit.application import (
    MANUAL_PROFILE, compile_application_cv, notice_keywords, prepare_draft,
    review_notice, sender_address, suggested_filename, suggested_message, suggested_whatsapp, whatsapp_url,
)
from jobbot.cit.search_web import (
    ACTIVE_STATES,
    APPLIED_STATES,
    AVAILABILITY_OPTIONS,
    CHANNEL_OPTIONS,
    FINAL_STATES,
    KIND_LABELS,
    MODALITY_OPTIONS,
    PRESET_ROLES,
    REASON_LABELS,
    SHIFT_OPTIONS,
    STATE_LABELS,
    TRACKING_STATES,
    WEIGHT_FIELDS,
    call_search,
    annotate_discards,
    install_search,
    new_operation_id,
    parse_form_urlencoded,
    read_history_safe,
    read_discards_safe,
    read_profile_safe,
    read_tracking_safe,
    tracking_by_target,
    tracking_module,
)
from jobbot.cit.service import DAILY_LIMIT, SEND_INTERVAL, collect_forever, dispatch_forever
from jobbot.cit.store import MOVE_SECTIONS, Conflict, Store
from jobbot.cv.builder import CVCompilationError, compilar_cv_dinamico
from jobbot.cv.profiles import CONTACT, PROFILES, perfil_configurado
from jobbot.db.applications import esta_excluido
from jobbot.search import CITY, SOURCES, UNKNOWN
from jobbot.search_refresh import enabled

_ZONE = ZoneInfo("America/Argentina/Buenos_Aires")
_EDITABLE = {None, "borrador", "rechazado", "obsoleto"}
_MAX_FORM = 48 * 1024
_SECTIONS = {
    "avisos": ("/", "Avisos"),
    "telefono": ("/telefono", "Teléfono"),
    "presenciales": ("/presenciales", "Entregas presenciales"),
    "historial": ("/historial", "Historial"),
    "descartados": ("/descartados", "Descartados"),
}
_SECTION_BY_PATH = {path: section for section, (path, _) in _SECTIONS.items()}
_SAFE_NEXT_PATHS = (
    "/inicio",
    "/buscar",
    "/guardadas",
    "/seguimiento",
    "/seguimiento/detalle",
    "/preparar",
    "/configuracion",
)
_QUICK_PATHS = {"/inicio", "/buscar"}
_SAVE_STATES = frozenset({"nueva", "revisada", "guardada"})
_TRACKING_FILTERS = {"activas": ACTIVE_STATES, "finalizadas": FINAL_STATES}


def _date(microseconds: int | None) -> str:
    return datetime.fromtimestamp(microseconds / 1_000_000, tz=_ZONE).strftime("%d/%m/%Y %H:%M") if microseconds else ""


def _split_list(raw: str) -> list[str]:
    return list(dict.fromkeys(part.strip() for part in raw.replace("\n", ",").split(",") if part.strip()))


def _safe_redirect(raw: str, fallback: str) -> str:
    if not raw or not raw.startswith("/") or raw.startswith("//"):
        return fallback
    parsed = urlsplit(raw)
    if parsed.scheme or parsed.netloc:
        return fallback
    if parsed.path in _SAFE_NEXT_PATHS:
        return raw
    return fallback


def _with_ok(url: str, value: str = "1") -> str:
    parsed = urlsplit(url)
    encoded_ok = urlencode({"ok": value})
    query = f"{parsed.query}&{encoded_ok}" if parsed.query else encoded_ok
    return urlunsplit(parsed._replace(query=query))


def _profile_form_from(profile: dict | None) -> dict:
    data = profile if isinstance(profile, dict) else {}
    roles = list(data.get("roles") or [])
    skills = list(data.get("skills") or [])
    weights_raw = data.get("weights") if isinstance(data.get("weights"), dict) else {}
    weights = {key: weights_raw.get(key, "") for key, _ in WEIGHT_FIELDS}
    for key, val in weights_raw.items():
        if key not in weights:
            weights[key] = val
    return {
        "city": str(data.get("city") or CITY),
        "roles_text": ", ".join(str(r) for r in roles),
        "skills_text": ", ".join(str(s) for s in skills),
        "experience_months": "" if data.get("experience_months") is None else data.get("experience_months"),
        "max_age_days": 30 if data.get("max_age_days") is None else data.get("max_age_days"),
        "shifts": [str(x) for x in (data.get("shifts") or [])],
        "modalities": [str(x) for x in (data.get("modalities") or [])],
        "availability": [str(x) for x in (data.get("availability") or [])],
        "channels": [str(x) for x in (data.get("channels") or [])],
        "weights": weights,
    }


def _empty_tracking_draft(*, kind: str = "espontanea", employer: str = "", role: str = "") -> dict:
    return {
        "operation_id": new_operation_id(),
        "kind": kind if kind in ("vinculada", "espontanea") else "espontanea",
        "employer": employer[:200],
        "role": role[:200],
        "state": "guardada" if kind == "vinculada" else "nueva",
        "favorite": False,
        "notes": "",
        "applied_on": "",
        "reminder": "",
        "next_action": "",
        "channel": "",
        "cv": "",
    }


def _tracking_counts(items: list[dict]) -> dict[str, int]:
    return {
        "total": len(items),
        "vinculada": sum(1 for r in items if r.get("kind") == "vinculada"),
        "espontanea": sum(1 for r in items if r.get("kind") == "espontanea"),
        "postulada": sum(1 for r in items if r.get("state") == "postulada"),
        "entrevista": sum(1 for r in items if r.get("state") == "entrevista"),
    }


def _guardadas_counts(items: list[dict]) -> dict[str, int]:
    return {
        "todas": sum(1 for r in items if r.get("favorite") or r.get("state") in ("guardada", "por_preparar")),
        "favoritas": sum(1 for r in items if r.get("favorite")),
        "guardada": sum(1 for r in items if r.get("state") == "guardada"),
        "por_preparar": sum(1 for r in items if r.get("state") == "por_preparar"),
    }


def _local_draft_for_channel(channel: str, *, role: str, employer: str, profile_code: str) -> tuple[str, str]:
    cv = PROFILES[profile_code]
    name = os.getenv("SENDER_NAME") or CONTACT["nombre"]
    sender = ""
    try:
        sender = sender_address(os.getenv("SMTP_USER"))
    except ValueError:
        sender = ""
    target_role = role or cv.title
    subject = f"Postulación - {target_role}" + (f" · {employer}" if employer else "")
    greeting = f"Hola, equipo de {employer}," if employer else "Hola,"
    if channel == "WhatsApp":
        body = (
            f"{greeting} te escribo por la búsqueda de {target_role}. "
            f"Te adjunto mi CV en PDF ({cv.title}) para que puedan revisarlo. "
            f"¡Muchas gracias!\n{name}"
        )
        return subject, body
    if channel == "Teléfono":
        body = (
            f"Guion breve para llamar a {employer or 'la empresa'} por {target_role}:\n\n"
            f"\"Hola, mi nombre es {name}. Llamaba por la búsqueda de {target_role} "
            f"para consultar si siguen recibiendo CV y por qué medio prefieren recibirlo.\""
        )
        return f"Llamada - {target_role}", body
    if channel == "Presencial":
        body = (
            f"Entrega presencial para {employer or 'la empresa'} ({target_role}):\n\n"
            f"Llevar CV impreso ({cv.title}). Presentación sugerida: "
            f"\"Hola, buen día. Vengo a acercar mi CV para el puesto de {target_role}. Quedo a disposición.\""
        )
        return f"Entrega presencial - {target_role}", body
    if channel == "Formulario":
        body = (
            f"Presentación breve para formulario ({target_role}):\n\n"
            f"Me interesa postularme al puesto de {target_role}"
            + (f" en {employer}." if employer else ".")
            + f" Adjunto mi CV ({cv.title}) y quedo a disposición para una entrevista. Saludos, {name}."
        )
        return subject, body
    body = "\n\n".join(filter(None, (
        greeting,
        f"Les escribo con interés en postularme para {target_role}." if role else "Les acerco mi CV para futuras búsquedas laborales.",
        f"Adjunto mi CV en PDF ({cv.title}). Quedo a disposición para conversar sobre la oportunidad. Muchas gracias por su tiempo.",
        "\n".join(filter(None, (name, sender))),
    )))
    return subject, body


def create_app(
    store: Store,
    profiles: frozenset[str],
    *,
    port: int,
    start_workers: bool = True,
    tracking_db: Path | None = None,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        tasks = []
        if start_workers:
            auto_ready = asyncio.Event()
            tasks = [
                asyncio.create_task(collect_forever(store, profiles, auto_ready)),
                asyncio.create_task(dispatch_forever(store, profiles, auto_ready)),
            ]
        try:
            yield
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    from .site import local_app

    app, views = local_app(port, lifespan)
    views.env.filters["date"] = _date
    csrf = secrets.token_urlsafe(32)
    install_search(
        app,
        views,
        cit_path=store.path,
        sections=_SECTIONS,
        integrated=True,
        tracking_db=tracking_db,
        csrf=csrf,
    )

    def view(request: Request, template: str, *, status_code: int = 200, **context):
        return views.TemplateResponse(
            request=request,
            name=template,
            context={
                "csrf": csrf,
                "token": csrf,
                "profiles": PROFILES,
                "fallback_profile": MANUAL_PROFILE,
                "sections": _SECTIONS,
                "integrated": True,
                "daily_limit": DAILY_LIMIT,
                "tracking_states": TRACKING_STATES,
                "state_labels": STATE_LABELS,
                "kind_labels": KIND_LABELS,
                "reason_labels": REASON_LABELS,
                "channel_options": CHANNEL_OPTIONS,
                "op_id_factory": new_operation_id,
                **context,
            },
            status_code=status_code,
        )

    def get_notice(notice_id: int):
        notice = store.get_notice(notice_id)
        if notice is None or notice["reason"] == "Publicidad":
            raise HTTPException(404, "Aviso inexistente")
        reviewed = review_notice(notice)
        # La segunda lectura puede no detectar el puesto. Sólo usar el
        # título original para mostrarlo, nunca para elegir un CV o enviar.
        reviewed["display_role"] = reviewed["role"] or notice["role"]
        return reviewed

    def select_profile(notice, requested: str | None = None) -> str:
        profile = requested or notice["profile"] or MANUAL_PROFILE
        if profile not in PROFILES:
            raise HTTPException(400, "Perfil de CV inválido")
        if notice["profile"] and profile != notice["profile"]:
            raise HTTPException(409, "El aviso tiene otro perfil detectado. Volvé a abrir el formulario.")
        return profile

    def can_prepare_email(notice) -> bool:
        return notice["section"] == "avisos" and bool(notice["source_url"]) and notice["status"] in _EDITABLE

    async def form(request: Request) -> dict[str, str]:
        if request.headers.get("content-type", "").split(";", 1)[0] != "application/x-www-form-urlencoded":
            raise HTTPException(415, "Formato de formulario inválido")
        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > _MAX_FORM:
                raise HTTPException(413, "Formulario demasiado grande")
        try:
            fields = parse_qs(body.decode("utf-8"), keep_blank_values=True, max_num_fields=10, errors="strict")
        except (UnicodeError, ValueError) as exc:
            raise HTTPException(400, "Formulario inválido") from exc
        if any(len(values) != 1 for values in fields.values()):
            raise HTTPException(400, "Campos repetidos")
        values = {key: values[0] for key, values in fields.items()}
        if not secrets.compare_digest(values.get("csrf", "").encode("utf-8"), csrf.encode("utf-8")):
            raise HTTPException(403, "Formulario vencido. Volvé a abrir la bandeja.")
        return values

    def render_notice(request: Request, notice, *, requested=None, regenerate=False, values=None, error="", status_code=200):
        can_edit = can_prepare_email(notice)
        direct = notice["section"] in ("avisos", "telefono") and bool(notice["source_url"])
        name = os.getenv("SENDER_NAME") or CONTACT["nombre"]
        mail = os.getenv("SMTP_USER")
        sender_error = ""
        try:
            address = sender_address(mail)
        except ValueError:
            address = ""
            sender_error = "Configurá una dirección de correo válida para el remitente."
        saved = store.preview(notice["id"]) if can_edit and notice["status"] == "borrador" else None
        stale = bool(saved and notice["profile"] and saved["profile"] != notice["profile"])
        profile = select_profile(notice, requested or (saved["profile"] if saved and not stale else None))
        subject, body = suggested_message(notice, profile, name, address)
        defaults = {
            "recipient": notice["email"] if notice["actionable"] else "",
            "subject": subject, "body": body, "filename": suggested_filename(name),
        }
        if saved and not stale and saved["profile"] == profile:
            defaults = {key: saved[key] for key in defaults}
            if regenerate:
                defaults.update(subject=subject, body=body)
        whatsapp_body = suggested_whatsapp(notice, profile, name) if direct and notice["whatsapp"] else ""
        pause = store.dispatch_pause(daily_limit=DAILY_LIMIT, interval=SEND_INTERVAL) if notice["status"] == "pendiente" else None
        return view(
            request, "notice.html", status_code=status_code, notice=notice, email=address, name=name,
            values=defaults if values is None else values,
            saved=saved if not stale and saved and saved["profile"] == profile else None, stale=stale,
            can_edit=can_edit,
            smtp_ready=bool(address and all(os.getenv(key) for key in ("SMTP_HOST", "SMTP_USER", "SMTP_PASS"))),
            error=error or (sender_error if can_edit else ""), selected_profile=profile, keywords=notice_keywords(notice, profile),
            whatsapp_body=whatsapp_body, whatsapp_link=whatsapp_url(notice["phone"], whatsapp_body) if whatsapp_body else "",
            section=notice["section"], dispatch_pause=pause, regenerated=regenerate,
        )

    def _safe_search_snapshot(*, section: str = "jobs", sort: str = "date", city: str = "") -> dict:
        try:
            return call_search(
                params={
                    "q": "",
                    "city": city,
                    "source": "",
                    "channel": "",
                    "shift": "",
                    "age": "",
                    "section": section,
                },
                hide_expired=False,
                cit_path=store.path,
                sort=sort,
                tracking_db=tracking_db,
            )
        except (ValueError, sqlite3.Error, OSError):
            return {
                "items": [],
                "warnings": ["No se pudo leer el índice de búsqueda local."],
                "states": {},
                "total": 0,
                "jobs": 0,
                "companies": 0,
                "sources": 0,
            }

    @app.get("/inicio", response_class=HTMLResponse)
    def inicio(
        request: Request,
        ok: str = "",
        discard_notice: str = "",
        undo_target: str = "",
        undo_operation: str = "",
        undo_next: str = "",
    ):
        profile, profile_error = read_profile_safe(db_path=tracking_db)
        city = (profile or {}).get("city", CITY)
        snapshot = _safe_search_snapshot(section="jobs", sort="score", city=city)
        tracked, tracking_error = read_tracking_safe(db_path=tracking_db)
        tracking_map = tracking_by_target(tracked)
        rows = tracked or []
        today_iso = datetime.now(_ZONE).date().isoformat()

        def tracked_state(item):
            return tracking_map.get(item.get("target_id"), {}).get("state", "nueva")

        matches = [
            item for item in snapshot["items"]
            if item.get("status") != "Vencida" and not item.get("score_blocked")
            and tracked_state(item) in (*_SAVE_STATES, "por_preparar")
        ]
        discard_records, discard_error = read_discards_safe(db_path=tracking_db)
        top_items = annotate_discards(matches[:6], discard_records)
        undo = None
        if undo_target and undo_operation and discard_records is not None:
            decision = discard_records.get(undo_target)
            if decision and decision.get("discarded") and decision.get("discard_operation_id") == undo_operation:
                try:
                    until = datetime.fromisoformat(decision.get("undo_until", ""))
                    if until.tzinfo is not None and datetime.now(timezone.utc) < until:
                        undo = {
                            "target_id": undo_target,
                            "discard_operation_id": undo_operation,
                            "version": decision["version"],
                            "next": undo_next or "/inicio",
                        }
                except (TypeError, ValueError):
                    undo = None
        reminders = []
        for rec in rows:
            rem = str(rec.get("reminder") or "")
            if rem:
                reminders.append({**rec, "reminder": rem, "overdue": rem < today_iso})
        reminders.sort(key=lambda r: r["reminder"])
        saved_count = sum(1 for r in rows if r.get("favorite") or r.get("state") in ("guardada", "por_preparar"))
        applied_count = sum(r.get("state") in ACTIVE_STATES for r in rows)
        counts = store.status_counts()
        return view(
            request,
            "inicio.html",
            active_nav="inicio",
            default_city=city,
            unknown=UNKNOWN,
            jobs=snapshot["jobs"],
            companies=snapshot["companies"],
            warnings=snapshot["warnings"],
            top_items=top_items,
            new_today=sum(1 for item in matches if item.get("first_published") == today_iso
                          and tracked_state(item) == "nueva"),
            interviews=sum(r.get("state") == "entrevista" for r in rows),
            reminder_count=len(reminders),
            saved_count=saved_count,
            applied_count=applied_count,
            reminders=reminders[:6],
            tracking_map=tracking_map,
            tracking_available=tracked is not None,
            tracking_error=" ".join(filter(None, (tracking_error, profile_error))),
            discard_error=discard_error,
            discard_notice=(
                "No se pudo completar el descarte. Revisá el almacenamiento local."
                if discard_error or discard_notice == "read"
                else "El descarte cambió. Recargá la búsqueda e intentá de nuevo."
                if discard_notice == "conflict"
                else "Oportunidad descartada."
                if discard_notice == "discarded"
                else "Oportunidad restaurada."
                if discard_notice == "restored"
                else ""
            ),
            discard_notice_kind=discard_notice,
            undo=undo,
            flash_ok="Oportunidad guardada." if ok else "",
            counts=counts,
        )

    @app.get("/guardadas", response_class=HTMLResponse)
    def guardadas(request: Request, filtro: str = "todas", ok: str = ""):
        if filtro not in ("todas", "favoritas", "guardada", "por_preparar"):
            raise HTTPException(400, "Filtro inválido.")
        tracked, tracking_error = read_tracking_safe(db_path=tracking_db)
        all_rows = tracked or []
        counts = _guardadas_counts(all_rows)
        if filtro == "favoritas":
            items = [r for r in all_rows if r.get("favorite")]
        elif filtro == "guardada":
            items = [r for r in all_rows if r.get("state") == "guardada"]
        elif filtro == "por_preparar":
            items = [r for r in all_rows if r.get("state") == "por_preparar"]
        else:
            items = [r for r in all_rows if r.get("favorite") or r.get("state") in ("guardada", "por_preparar")]
        return view(
            request,
            "guardadas.html",
            active_nav="guardadas",
            filtro=filtro,
            items=items,
            counts=counts,
            tracking_available=tracked is not None,
            tracking_error=tracking_error,
            flash_ok="Seguimiento actualizado." if ok else "",
            flash_err="",
        )

    def _render_seguimiento_board(
        request: Request,
        *,
        kind: str = "",
        state: str = "",
        draft: dict | None = None,
        flash_ok: str = "",
        flash_err: str = "",
        conflict_record: dict | None = None,
        status_code: int = 200,
    ):
        tracked, tracking_error = read_tracking_safe(db_path=tracking_db)
        all_rows = tracked or []
        counts = _tracking_counts(all_rows)
        states = _TRACKING_FILTERS.get(state, {state}) if state else None
        filtered = [
            r
            for r in all_rows
            if (not kind or r.get("kind") == kind) and (states is None or r.get("state") in states)
        ]
        return view(
            request,
            "seguimiento.html",
            status_code=status_code,
            active_nav="seguimiento",
            kind_filter=kind,
            state_filter=state,
            items=filtered,
            counts=counts,
            tracking_available=tracked is not None,
            tracking_error=tracking_error,
            draft=draft or _empty_tracking_draft(),
            flash_ok=flash_ok,
            flash_err=flash_err,
            conflict_record=conflict_record,
        )

    @app.get("/seguimiento", response_class=HTMLResponse)
    def seguimiento(
        request: Request,
        kind: str = "",
        state: str = "",
        employer: str = "",
        role: str = "",
        ok: str = "",
    ):
        if kind and kind not in ("vinculada", "espontanea"):
            raise HTTPException(400, "Tipo de seguimiento inválido.")
        if state and state not in TRACKING_STATES and state not in _TRACKING_FILTERS:
            raise HTTPException(400, "Estado de seguimiento inválido.")
        draft = _empty_tracking_draft(kind=kind or "espontanea", employer=employer, role=role)
        return _render_seguimiento_board(
            request,
            kind=kind,
            state=state,
            draft=draft,
            flash_ok="Seguimiento guardado." if ok else "",
        )

    def _render_seguimiento_detail(
        request: Request,
        target_id: str,
        *,
        form_data: dict | None = None,
        flash_ok: str = "",
        flash_err: str = "",
        conflict_err: str = "",
        status_code: int = 200,
    ):
        tracked, tracking_error = read_tracking_safe(db_path=tracking_db)
        default_kind = "espontanea" if target_id.startswith("emp-") else "vinculada"
        record = next((r for r in (tracked or []) if r.get("target_id") == target_id), None) or {
            "target_id": target_id,
            "kind": default_kind,
            "employer": "",
            "role": "",
            "state": "nueva",
            "favorite": False,
            "notes": "",
            "applied_on": "",
            "reminder": "",
            "next_action": "",
            "channel": "",
            "cv": "",
        }
        entries, hist_error = read_history_safe(target_id, db_path=tracking_db)
        default_form = {
            "kind": str(record.get("kind") or default_kind),
            "state": str(record.get("state") or "nueva"),
            "employer": str(record.get("employer") or ""),
            "role": "" if record.get("kind") == "espontanea" else str(record.get("role") or ""),
            "applied_on": str(record.get("applied_on") or ""),
            "channel": str(record.get("channel") or ""),
            "cv": str(record.get("cv") or ""),
            "reminder": str(record.get("reminder") or ""),
            "next_action": str(record.get("next_action") or ""),
            "notes": str(record.get("notes") or ""),
            "favorite": bool(record.get("favorite")),
        }
        return view(
            request,
            "seguimiento_detalle.html",
            status_code=status_code,
            active_nav="seguimiento",
            target_id=target_id,
            record=record,
            form_data=form_data or default_form,
            entries=entries,
            op_id=new_operation_id(),
            tracking_available=tracked is not None,
            tracking_error=tracking_error or hist_error,
            flash_ok=flash_ok,
            flash_err=flash_err,
            conflict_err=conflict_err,
        )

    @app.get("/seguimiento/detalle", response_class=HTMLResponse)
    def seguimiento_detalle(request: Request, target_id: str = "", ok: str = ""):
        if not target_id or len(target_id) > 240:
            raise HTTPException(400, "Identificador de seguimiento inválido.")
        return _render_seguimiento_detail(
            request,
            target_id,
            flash_ok="Cambios guardados." if ok else "",
        )

    @app.post("/seguimiento")
    async def save_tracking_route(request: Request):
        fields = await parse_form_urlencoded(
            request, csrf, max_bytes=_MAX_FORM, max_fields=32, token_field="csrf"
        )
        mod = tracking_module()
        if mod is None:
            return _render_seguimiento_board(
                request,
                flash_err="Seguimiento local no disponible todavía en este backend.",
                status_code=503,
            )

        def val(name: str, default: str = "") -> str:
            return fields.get(name, [default])[0].strip()

        target_id = val("target_id")
        op_id = val("operation_id") or new_operation_id()
        version_raw = val("version")
        next_dest = _safe_redirect(val("next"), "/seguimiento")
        quick = urlsplit(next_dest).path in _QUICK_PATHS
        direct_save = quick and val("state") == "guardada" and not fields.keys() - {
            "csrf", "operation_id", "target_id", "next", "version", "state", "kind", "employer", "role",
        }

        tracked, tracking_error = read_tracking_safe(db_path=tracking_db)
        existing = tracking_by_target(tracked).get(target_id)
        default_kind = "espontanea" if (not target_id or target_id.startswith("emp-")) else "vinculada"

        payload: dict = {"operation_id": op_id}
        for key in ("kind", "employer", "role", "state", "notes", "applied_on", "reminder", "next_action", "channel", "cv"):
            if key in fields:
                payload[key] = val(key)
        if "notes" in payload:
            # HTML forms serialize textarea line breaks as CRLF.
            payload["notes"] = payload["notes"].replace("\r\n", "\n").replace("\r", "\n")
        if "favorite" in fields:
            payload["favorite"] = any(v.strip().lower() in ("1", "true", "on") for v in fields["favorite"])

        effective_kind = payload.get("kind") or (str(existing.get("kind")) if existing and existing.get("kind") else default_kind)
        if effective_kind == "espontanea" and "role" in payload:
            payload["role"] = ""
        if version_raw in ("", "0") and "kind" not in payload:
            payload["kind"] = default_kind

        previous_state = existing.get("state") if existing else None
        if (
            quick and not direct_save and previous_state and previous_state not in _SAVE_STATES
            and payload.get("state") in (*_SAVE_STATES, "por_preparar")
            and not (previous_state == "por_preparar" and val("edit_state") == "1")
        ):
            # Quick notes and favorites preserve an opportunity already in the pipeline.
            payload.pop("state")
        effective_state = payload.get("state") or previous_state or "guardada"
        effective_employer = payload["employer"] if "employer" in payload else (str(existing.get("employer") or "") if existing else "")
        effective_role = payload["role"] if "role" in payload else (str(existing.get("role") or "") if existing else "")
        effective_applied_on = payload["applied_on"] if "applied_on" in payload else (str(existing.get("applied_on") or "") if existing else "")
        effective_channel = payload["channel"] if "channel" in payload else (str(existing.get("channel") or "") if existing else "")
        effective_cv = payload["cv"] if "cv" in payload else (str(existing.get("cv") or "") if existing else "")
        effective_reminder = payload["reminder"] if "reminder" in payload else (str(existing.get("reminder") or "") if existing else "")
        effective_next_action = payload["next_action"] if "next_action" in payload else (str(existing.get("next_action") or "") if existing else "")
        effective_notes = payload["notes"] if "notes" in payload else (str(existing.get("notes") or "") if existing else "")
        effective_favorite = payload["favorite"] if "favorite" in payload else (bool(existing.get("favorite")) if existing else False)

        submitted = {
            "operation_id": new_operation_id(),
            "kind": effective_kind,
            "state": effective_state,
            "employer": effective_employer,
            "role": "" if effective_kind == "espontanea" else effective_role,
            "notes": effective_notes,
            "applied_on": effective_applied_on,
            "reminder": effective_reminder,
            "next_action": effective_next_action,
            "channel": effective_channel,
            "cv": effective_cv,
            "favorite": effective_favorite,
        }

        def render_err(message: str, *, status_code: int = 422, conflict: bool = False):
            if target_id:
                return _render_seguimiento_detail(
                    request,
                    target_id,
                    form_data=submitted,
                    flash_err="" if conflict else message,
                    conflict_err=message if conflict else "",
                    status_code=status_code,
                )
            return _render_seguimiento_board(
                request,
                draft=submitted,
                flash_err=message,
                status_code=status_code,
            )

        if tracking_error:
            return render_err(tracking_error, status_code=503)
        if direct_save and (not target_id or not val("operation_id")):
            return render_err("Volvé a abrir la oportunidad antes de guardarla.")
        if effective_kind not in ("vinculada", "espontanea"):
            return render_err("Tipo de seguimiento inválido.")
        if effective_state not in TRACKING_STATES:
            return render_err("Estado de seguimiento inválido.")
        if "cv" in payload and payload["cv"] and payload["cv"] not in PROFILES:
            return render_err("Perfil de CV inválido.")
        if effective_state in APPLIED_STATES and (not effective_applied_on or not effective_channel):
            return render_err("Para registrar Postulada, Entrevista, Rechazada o Contratada debés indicar fecha de postulación y canal.")
        if not target_id and not effective_employer:
            return render_err("Indicá la empresa para el alta manual.")
        if not target_id and effective_kind == "vinculada" and not effective_role:
            return render_err("Indicá el puesto para una vacante vinculada manual.")

        if version_raw:
            try:
                payload["version"] = int(version_raw)
            except ValueError:
                return render_err("Versión de seguimiento inválida.")

        if direct_save and payload.get("version", 0) > 0:
            # An existing record already owns its company and job title.
            for key in ("kind", "employer", "role"):
                payload.pop(key, None)
            if (
                existing and payload["version"] == existing.get("version")
                and previous_state not in _SAVE_STATES
            ):
                return RedirectResponse(next_dest, status_code=303)

        kwargs = {"db_path": tracking_db} if tracking_db is not None else {}
        try:
            saved = await asyncio.to_thread(mod.save_tracking, target_id, payload, **kwargs)
        except ValueError as exc:
            return render_err(str(exc) or "Datos de seguimiento inválidos.", status_code=422)
        except RuntimeError as exc:
            return render_err(str(exc) or "Conflicto de versión al guardar.", status_code=409, conflict=True)
        except (sqlite3.Error, OSError):
            return render_err("No se pudo guardar el seguimiento local.", status_code=503)

        if next_dest == "/seguimiento/detalle" and isinstance(saved, dict) and saved.get("target_id"):
            next_dest = "/seguimiento/detalle?" + urlencode({"target_id": saved["target_id"]})
        return RedirectResponse(_with_ok(next_dest), status_code=303)

    @app.get("/preparar", response_class=HTMLResponse)
    def preparar(
        request: Request,
        target_id: str = "",
        role: str = "",
        employer: str = "",
        channel: str = "",
        profile: str = "",
        notice_id: str = "",
    ):
        tracked, tracking_error = read_tracking_safe(db_path=tracking_db)
        existing = (
            next((r for r in (tracked or []) if r.get("target_id") == target_id), None)
            if target_id
            else None
        )
        raw_profile = profile or (str(existing.get("cv") or "") if existing else "")
        selected_profile = raw_profile if raw_profile in PROFILES else MANUAL_PROFILE
        raw_channel = channel or (str(existing.get("channel") or "") if existing else "")
        active_channel = raw_channel if raw_channel in CHANNEL_OPTIONS else "Correo"
        resolved_role = role or (str(existing.get("role") or "") if existing else "")
        resolved_employer = employer or (str(existing.get("employer") or "") if existing else "")
        parsed_notice_id = int(notice_id) if notice_id.isdigit() else None
        if parsed_notice_id is not None and store.get_notice(parsed_notice_id) is None:
            parsed_notice_id = None
        draft_subject, draft_body = _local_draft_for_channel(
            active_channel,
            role=resolved_role[:200],
            employer=resolved_employer[:200],
            profile_code=selected_profile,
        )
        pdf_url = f"/curriculums/{selected_profile}/pdf?" + urlencode(
            {"puesto": resolved_role[:120], "empresa": resolved_employer[:120]}
        )
        return view(
            request,
            "preparar.html",
            active_nav="buscar",
            target_id=target_id[:240],
            role=resolved_role[:200],
            employer=resolved_employer[:200],
            channel=raw_channel[:40],
            active_channel=active_channel,
            selected_profile=selected_profile,
            profile_configured=perfil_configurado(selected_profile),
            notice_id=parsed_notice_id,
            draft_subject=draft_subject,
            draft_body=draft_body,
            pdf_url=pdf_url,
            tracking_available=tracked is not None,
            tracking_error=tracking_error,
            existing_record=existing,
            existing_version=existing.get("version") if existing else None,
            form_applied_on=str(existing.get("applied_on") or "") if existing else "",
            form_notes=str(existing.get("notes") or "") if existing else "",
            op_id=new_operation_id(),
        )

    @app.get("/curriculums", response_class=HTMLResponse)
    def curriculums(request: Request):
        items = [
            {
                "code": code,
                "title": prof.title,
                "configured": perfil_configurado(code),
                "emphasis": list(prof.emphasis),
            }
            for code, prof in PROFILES.items()
        ]
        return view(request, "curriculums.html", active_nav="curriculums", items=items)

    @app.get("/curriculums/{code}/pdf")
    async def curriculum_pdf(
        code: str,
        puesto: str = "",
        empresa: str = "",
        descargar: bool = False,
    ):
        if code not in PROFILES:
            raise HTTPException(404, "Perfil de CV inexistente.")
        try:
            pdf = await compilar_cv_dinamico(
                empresa[:120] or "Vista previa",
                [],
                perfil_cv=code,
                puesto_objetivo=puesto[:120],
                priorizar_requisitos=True,
            )
        except (CVCompilationError, OSError) as exc:
            raise HTTPException(422, "No se pudo generar el PDF con Typst.") from exc
        disposition = "attachment" if descargar else "inline"
        return Response(
            pdf,
            media_type="application/pdf",
            headers={"Content-Disposition": f'{disposition}; filename="{code}.pdf"'},
        )

    @app.get("/fuentes", response_class=HTMLResponse)
    def fuentes(request: Request):
        snapshot = _safe_search_snapshot(section="jobs", sort="date")
        return view(
            request,
            "fuentes.html",
            active_nav="fuentes",
            all_sources=SOURCES,
            enabled=enabled(),
            states=snapshot["states"],
            warnings=snapshot["warnings"],
            search_warnings=snapshot["warnings"],
            jobs=snapshot["jobs"],
            companies=snapshot["companies"],
            sources=snapshot["sources"],
        )

    def _render_configuracion(
        request: Request,
        *,
        form_state: dict | None = None,
        flash_ok: str = "",
        flash_err: str = "",
        status_code: int = 200,
    ):
        profile, profile_error = read_profile_safe(db_path=tracking_db)
        return view(
            request,
            "configuracion.html",
            status_code=status_code,
            active_nav="configuracion",
            form=form_state if form_state is not None else _profile_form_from(profile),
            tracking_available=profile is not None,
            profile_error=profile_error,
            flash_ok=flash_ok,
            flash_err=flash_err,
            preset_roles=PRESET_ROLES,
            shift_options=SHIFT_OPTIONS,
            modality_options=MODALITY_OPTIONS,
            availability_options=AVAILABILITY_OPTIONS,
            weight_fields=WEIGHT_FIELDS,
        )

    @app.get("/configuracion", response_class=HTMLResponse)
    def configuracion(request: Request, ok: str = ""):
        return _render_configuracion(
            request,
            flash_ok="Configuración guardada." if ok else "",
        )

    @app.post("/configuracion")
    async def save_configuracion(request: Request):
        fields = await parse_form_urlencoded(
            request, csrf, max_bytes=_MAX_FORM, max_fields=60, token_field="csrf"
        )
        mod = tracking_module()
        if mod is None:
            return _render_configuracion(
                request,
                flash_err="Perfil configurable no disponible todavía en este backend.",
                status_code=503,
            )

        city = fields.get("city", [CITY])[0].strip()
        roles_raw = fields.get("roles", [""])[0]
        skills_raw = fields.get("skills", [""])[0]
        exp_raw = fields.get("experience_months", [""])[0].strip()
        max_age_raw = fields.get("max_age_days", ["30"])[0].strip() or "30"
        shifts = [v for v in fields.get("shifts", []) if v in SHIFT_OPTIONS]
        modalities = [v for v in fields.get("modalities", []) if v in MODALITY_OPTIONS]
        availability = [v for v in fields.get("availability", []) if v in AVAILABILITY_OPTIONS]
        channels = [v for v in fields.get("channels", []) if v in CHANNEL_OPTIONS]
        weights_raw = {
            key: fields.get(f"weight__{key}", [""])[0].strip()
            for key, _ in WEIGHT_FIELDS
        }
        submitted = {
            "city": city,
            "roles_text": roles_raw,
            "skills_text": skills_raw,
            "experience_months": exp_raw,
            "max_age_days": max_age_raw,
            "shifts": shifts,
            "modalities": modalities,
            "availability": availability,
            "channels": channels,
            "weights": weights_raw,
        }
        try:
            experience_months = None if exp_raw == "" else int(exp_raw)
            if experience_months is not None and not 0 <= experience_months <= 1200:
                raise ValueError("La experiencia en meses debe estar entre 0 y 1200.")
            max_age_days = int(max_age_raw)
            if not 0 <= max_age_days <= 3650:
                raise ValueError("La antigüedad máxima debe estar entre 0 y 3650 días.")
            weights = {}
            for key, raw_val in weights_raw.items():
                if raw_val == "":
                    continue
                num = float(raw_val)
                if num < 0 or num > 100:
                    raise ValueError(f"El peso de {key} debe estar entre 0 y 100.")
                weights[key] = int(num) if num.is_integer() else num
        except ValueError as exc:
            return _render_configuracion(
                request,
                form_state=submitted,
                flash_err=str(exc) or "Revisá los valores numéricos ingresados.",
                status_code=422,
            )

        payload = {
            "city": city,
            "roles": _split_list(roles_raw),
            "skills": _split_list(skills_raw),
            "experience_months": experience_months,
            "max_age_days": max_age_days,
            "shifts": shifts,
            "modalities": modalities,
            "availability": availability,
            "channels": channels,
            "weights": weights,
        }
        kwargs = {"db_path": tracking_db} if tracking_db is not None else {}
        try:
            await asyncio.to_thread(mod.save_profile, payload, **kwargs)
        except ValueError as exc:
            return _render_configuracion(
                request,
                form_state=submitted,
                flash_err=str(exc) or "Configuración inválida.",
                status_code=422,
            )
        except RuntimeError as exc:
            return _render_configuracion(
                request,
                form_state=submitted,
                flash_err=str(exc) or "Conflicto al guardar la configuración.",
                status_code=409,
            )
        except (sqlite3.Error, OSError):
            return _render_configuracion(
                request, form_state=submitted,
                flash_err="No se pudo guardar el perfil. Revisá el almacenamiento e intentá de nuevo.",
                status_code=503,
            )
        return RedirectResponse("/configuracion?ok=1", status_code=303)

    @app.get("/", response_class=HTMLResponse)
    @app.get("/telefono", response_class=HTMLResponse)
    @app.get("/presenciales", response_class=HTMLResponse)
    @app.get("/historial", response_class=HTMLResponse)
    @app.get("/descartados", response_class=HTMLResponse)
    def index(request: Request, page: int = 1):
        if not 1 <= page <= 10000:
            raise HTTPException(400, "Página inválida")
        section = _SECTION_BY_PATH[request.url.path]
        notices = store.list_notices(page, section=section)
        counts = store.status_counts()
        pause = store.dispatch_pause(daily_limit=DAILY_LIMIT, interval=SEND_INTERVAL) if section == "avisos" and counts["queued"] else None
        return view(
            request, "index.html", notices=[review_notice(row) for row in notices[:50]], page=page,
            more=len(notices) == 51, automatic=profiles, counts=counts, section=section, dispatch_pause=pause,
        )

    @app.get("/avisos/{notice_id}", response_class=HTMLResponse)
    def detail(request: Request, notice_id: int, perfil: str | None = None, sugerencia: bool = False):
        return render_notice(request, get_notice(notice_id), requested=perfil, regenerate=sugerencia)

    @app.post("/avisos/{notice_id}/mover")
    async def move(request: Request, notice_id: int):
        destination = (await form(request)).get("section")
        if destination not in (*MOVE_SECTIONS, "automatica"):
            raise HTTPException(400, "Sección de avisos inválida.")
        await asyncio.to_thread(get_notice, notice_id)
        try:
            await asyncio.to_thread(store.move_notice, notice_id, None if destination == "automatica" else destination)
        except Conflict as exc:
            raise HTTPException(409, str(exc)) from exc
        updated = await asyncio.to_thread(get_notice, notice_id)
        return RedirectResponse(_SECTIONS[updated["section"]][0], status_code=303)

    @app.post("/avisos/{notice_id}/descartar")
    @app.post("/avisos/{notice_id}/restaurar")
    async def change_discarded(request: Request, notice_id: int):
        await form(request)
        notice = await asyncio.to_thread(get_notice, notice_id)
        if notice["section"] == "historial":
            raise HTTPException(409, "La postulación ya figura en el historial.")
        discarded = request.url.path.endswith("/descartar")
        try:
            await asyncio.to_thread(store.set_discarded, notice_id, discarded)
        except Conflict as exc:
            return render_notice(request, notice, error=str(exc), status_code=409)
        if not discarded:
            return RedirectResponse("/descartados", status_code=303)
        return RedirectResponse(_SECTIONS[notice["section"]][0], status_code=303)

    @app.get("/avisos/{notice_id}/cv")
    async def offline_cv(notice_id: int, perfil: str | None = None, descargar: bool = False):
        notice = await asyncio.to_thread(get_notice, notice_id)
        direct = notice["section"] in MOVE_SECTIONS or (notice["section"] == "avisos" and notice["whatsapp"])
        if not notice["source_url"] or not direct:
            raise HTTPException(404, "Este aviso no tiene un CV para entrega directa")
        profile = select_profile(notice, perfil)
        try:
            pdf = await compile_application_cv(notice, profile)
        except (CVCompilationError, OSError) as exc:
            raise HTTPException(422, "No se pudo generar el PDF con Typst") from exc
        disposition = "attachment" if descargar else "inline"
        return Response(pdf, media_type="application/pdf", headers={"Content-Disposition": f'{disposition}; filename="{profile}.pdf"'})

    @app.post("/avisos/{notice_id}/preparar", response_class=HTMLResponse)
    async def prepare(request: Request, notice_id: int):
        values = await form(request)
        notice = await asyncio.to_thread(get_notice, notice_id)
        if not can_prepare_email(notice):
            raise HTTPException(409, "El aviso cambió o ya tiene una postulación")
        profile = select_profile(notice, values.get("profile"))
        try:
            sender = sender_address(os.getenv("SMTP_USER"))
            draft = await prepare_draft(
                notice, name=os.getenv("SENDER_NAME") or CONTACT["nombre"], sender=sender,
                recipient=values.get("recipient", ""), profile=profile,
                subject=values.get("subject", ""), body=values.get("body", ""), filename=values.get("filename", ""),
            )
            token = await asyncio.to_thread(store.save_draft, notice_id, draft)
        except (Conflict, CVCompilationError, OSError, ValueError) as exc:
            message = "No se pudo generar el PDF con Typst." if isinstance(exc, (CVCompilationError, OSError)) else str(exc)
            return render_notice(request, notice, requested=profile, values=values, error=message, status_code=422)
        return RedirectResponse(f"/avisos/{notice_id}/previa/{token}", status_code=303)

    def get_draft(notice_id: int, token: str):
        draft = store.preview(notice_id, token)
        if draft is None:
            raise HTTPException(409, "La vista previa cambió, venció o ya fue confirmada.")
        notice = get_notice(notice_id)
        if not can_prepare_email(notice):
            raise HTTPException(409, "El aviso ya no admite un borrador por correo.")
        if notice["profile"] and draft["profile"] != notice["profile"]:
            raise HTTPException(409, "Volvé a generar el correo con el perfil detectado para este aviso.")
        return draft

    @app.get("/avisos/{notice_id}/previa/{token}", response_class=HTMLResponse)
    def preview(request: Request, notice_id: int, token: str):
        notice = get_notice(notice_id)
        return view(request, "preview.html", notice=notice, draft=get_draft(notice_id, token),
                    section=notice["section"])

    @app.get("/avisos/{notice_id}/previa/{token}/cv")
    def pdf(notice_id: int, token: str):
        draft = get_draft(notice_id, token)
        return Response(draft["pdf"], media_type="application/pdf")

    @app.post("/avisos/{notice_id}/confirmar")
    async def confirm(request: Request, notice_id: int):
        values = await form(request)
        token = values.get("token", "")
        draft = await asyncio.to_thread(get_draft, notice_id, token)
        if not perfil_configurado(draft["profile"]) or await asyncio.to_thread(esta_excluido, draft["recipient"]):
            raise HTTPException(409, "Verificá los datos privados del perfil y la lista de destinatarios excluidos.")
        try:
            await asyncio.to_thread(store.confirm, notice_id, token)
        except Conflict as exc:
            raise HTTPException(409, str(exc)) from exc
        return RedirectResponse(f"/avisos/{notice_id}", status_code=303)

    return app
