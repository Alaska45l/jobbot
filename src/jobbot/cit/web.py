"""Bandeja local para revisar un aviso, preparar el correo y confirmarlo."""

from __future__ import annotations

import asyncio
import os
import secrets
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from urllib.parse import parse_qs
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse, Response
from fastapi.templating import Jinja2Templates

from jobbot.cit.application import (
    MANUAL_PROFILE, compile_application_cv, notice_keywords, prepare_draft,
    review_notice, sender_address, suggested_filename, suggested_message, suggested_whatsapp, whatsapp_url,
)
from jobbot.cit.service import collect_forever, dispatch_forever
from jobbot.cit.store import Conflict, Store
from jobbot.cv.builder import CVCompilationError
from jobbot.cv.profiles import CONTACT, PROFILES, perfil_configurado
from jobbot.db.applications import esta_excluido

_TEMPLATES = Path(__file__).with_name("templates")
_ZONE = ZoneInfo("America/Argentina/Buenos_Aires")
_EDITABLE = {None, "borrador", "rechazado", "obsoleto"}
_MAX_FORM = 48 * 1024


def _date(microseconds: int | None) -> str:
    return datetime.fromtimestamp(microseconds / 1_000_000, tz=_ZONE).strftime("%d/%m/%Y %H:%M") if microseconds else ""


def create_app(store: Store, profiles: frozenset[str], *, port: int, start_workers: bool = True) -> FastAPI:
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

    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
    views = Jinja2Templates(directory=str(_TEMPLATES))
    views.env.filters["date"] = _date
    csrf = secrets.token_urlsafe(32)
    origin = f"http://127.0.0.1:{port}"

    @app.middleware("http")
    async def access(request: Request, call_next):
        if request.headers.get("host") != f"127.0.0.1:{port}":
            return PlainTextResponse("Abrí la bandeja en 127.0.0.1.", status_code=400)
        if request.method == "POST" and (
            request.headers.get("origin") != origin or request.headers.get("sec-fetch-site") == "cross-site"
        ):
            return PlainTextResponse("Origen del formulario inválido.", status_code=403)
        response = await call_next(request)
        response.headers.update({
            "Cache-Control": "no-store",
            "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
            "X-Content-Type-Options": "nosniff",
            "Referrer-Policy": "same-origin",
        })
        return response

    def view(request: Request, template: str, *, status_code: int = 200, **context):
        return views.TemplateResponse(
            request=request, name=template,
            context={"csrf": csrf, "profiles": PROFILES, "fallback_profile": MANUAL_PROFILE, **context},
            status_code=status_code,
        )

    def get_notice(notice_id: int):
        notice = store.get_notice(notice_id)
        if notice is None or notice["reason"] == "Publicidad":
            raise HTTPException(404, "Aviso inexistente")
        return review_notice(notice)

    def select_profile(notice, requested: str | None = None) -> str:
        profile = requested or notice["profile"] or MANUAL_PROFILE
        if profile not in PROFILES:
            raise HTTPException(400, "Perfil de CV inválido")
        if notice["profile"] and profile != notice["profile"]:
            raise HTTPException(409, "El aviso tiene otro perfil detectado. Volvé a abrir el formulario.")
        return profile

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

    def render_notice(request: Request, notice, *, requested=None, values=None, error="", status_code=200):
        name = os.getenv("SENDER_NAME") or CONTACT["nombre"]
        mail = os.getenv("SMTP_USER")
        sender_error = ""
        try:
            address = sender_address(mail)
        except ValueError:
            address = ""
            sender_error = "Configurá una dirección válida en SMTP_USER."
        saved = store.preview(notice["id"]) if notice["status"] == "borrador" else None
        stale = bool(saved and notice["profile"] and saved["profile"] != notice["profile"])
        profile = select_profile(notice, requested or (saved["profile"] if saved and not stale else None))
        subject, body = suggested_message(notice, profile, name, address)
        defaults = {
            "recipient": notice["email"] if notice["actionable"] else "",
            "subject": subject, "body": body, "filename": suggested_filename(name),
        }
        if saved and not stale and saved["profile"] == profile:
            defaults = {key: saved[key] for key in defaults}
        whatsapp_body = suggested_whatsapp(notice, profile, name) if not notice["discarded"] and notice["source_url"] and notice["whatsapp"] else ""
        return view(
            request, "notice.html", status_code=status_code, notice=notice, email=address, name=name,
            values=defaults if values is None else values,
            saved=saved if not stale and saved and saved["profile"] == profile else None, stale=stale,
            can_edit=not notice["discarded"] and bool(notice["source_url"]) and notice["status"] in _EDITABLE,
            smtp_ready=bool(address and all(os.getenv(key) for key in ("SMTP_HOST", "SMTP_USER", "SMTP_PASS"))),
            error=error or sender_error, selected_profile=profile, keywords=notice_keywords(notice, profile),
            whatsapp_body=whatsapp_body, whatsapp_link=whatsapp_url(notice["phone"], whatsapp_body) if whatsapp_body else "",
            section="descartados" if notice["discarded"] else "presenciales" if notice["physical_only"] else "avisos",
        )

    @app.get("/", response_class=HTMLResponse)
    @app.get("/presenciales", response_class=HTMLResponse)
    @app.get("/descartados", response_class=HTMLResponse)
    def index(request: Request, page: int = 1):
        if not 1 <= page <= 10000:
            raise HTTPException(400, "Página inválida")
        physical = request.url.path == "/presenciales"
        discarded = request.url.path == "/descartados"
        notices = store.list_notices(page, physical_only=None if discarded else physical, discarded=discarded)
        return view(
            request, "index.html", notices=[review_notice(row) for row in notices[:50]], page=page,
            more=len(notices) == 51, automatic=profiles, counts=store.status_counts(), physical=physical, archived=discarded,
            section="descartados" if discarded else "presenciales" if physical else "avisos",
        )

    @app.get("/avisos/{notice_id}", response_class=HTMLResponse)
    def detail(request: Request, notice_id: int, perfil: str | None = None):
        return render_notice(request, get_notice(notice_id), requested=perfil)

    @app.post("/avisos/{notice_id}/descartar")
    @app.post("/avisos/{notice_id}/restaurar")
    async def change_discarded(request: Request, notice_id: int):
        await form(request)
        notice = await asyncio.to_thread(get_notice, notice_id)
        discarded = request.url.path.endswith("/descartar")
        try:
            await asyncio.to_thread(store.set_discarded, notice_id, discarded)
        except Conflict as exc:
            return render_notice(request, notice, error=str(exc), status_code=409)
        if not discarded:
            return RedirectResponse("/descartados", status_code=303)
        return RedirectResponse("/presenciales" if notice["physical_only"] else "/", status_code=303)

    @app.get("/avisos/{notice_id}/cv")
    async def offline_cv(notice_id: int, perfil: str | None = None, descargar: bool = False):
        notice = await asyncio.to_thread(get_notice, notice_id)
        if notice["discarded"] or not notice["source_url"] or not (notice["physical_only"] or notice["whatsapp"]):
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
        if notice["discarded"] or notice["status"] not in _EDITABLE or not notice["source_url"]:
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
        if notice["profile"] and draft["profile"] != notice["profile"]:
            raise HTTPException(409, "Volvé a generar el correo con el perfil detectado para este aviso.")
        return draft

    @app.get("/avisos/{notice_id}/previa/{token}", response_class=HTMLResponse)
    def preview(request: Request, notice_id: int, token: str):
        notice = get_notice(notice_id)
        return view(request, "preview.html", notice=notice, draft=get_draft(notice_id, token),
                    section="presenciales" if notice["physical_only"] else "avisos")

    @app.get("/avisos/{notice_id}/previa/{token}/cv")
    def pdf(notice_id: int, token: str):
        draft = get_draft(notice_id, token)
        return Response(draft["pdf"], media_type="application/pdf")

    @app.post("/avisos/{notice_id}/confirmar")
    async def confirm(request: Request, notice_id: int):
        values = await form(request)
        token = values.get("token", "")
        draft = await asyncio.to_thread(get_draft, notice_id, token)
        notice = await asyncio.to_thread(get_notice, notice_id)
        if notice["physical_only"]:
            raise HTTPException(409, "El aviso indica entrega presencial.")
        if not perfil_configurado(draft["profile"]) or await asyncio.to_thread(esta_excluido, draft["recipient"]):
            raise HTTPException(409, "Verificá los datos privados del perfil y la lista de destinatarios excluidos.")
        try:
            await asyncio.to_thread(store.confirm, notice_id, token)
        except Conflict as exc:
            raise HTTPException(409, str(exc)) from exc
        return RedirectResponse(f"/avisos/{notice_id}", status_code=303)

    return app
