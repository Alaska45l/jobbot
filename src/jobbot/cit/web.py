"""Bandeja local para revisar un aviso, preparar el correo y confirmarlo."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
import hashlib
import hmac
import os
import re
import secrets
import sqlite3
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import date, datetime, timezone
from email.utils import parseaddr
from pathlib import Path
from urllib.parse import parse_qs, parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response

from jobbot.cit.application import (
    MANUAL_PROFILE, compile_application_cv, keywords_for_profile, notice_keywords, prepare_draft,
    review_notice, sender_address, suggested_filename, suggested_message, suggested_whatsapp,
)
from jobbot.cit.extract import extract_notice
from jobbot.cit.ocr import Line
from jobbot.cit.search_web import (
    ACTIVE_STATES,
    APPLIED_STATES,
    AVAILABILITY_OPTIONS,
    CHANNEL_OPTIONS,
    DISCARD_SCOPE_NOTICE,
    FINAL_STATES,
    KIND_LABELS,
    MODALITY_OPTIONS,
    OVERRIDE_NOTICE_MESSAGES,
    PRESET_ROLES,
    REASON_LABELS,
    SHIFT_OPTIONS,
    STATE_LABELS,
    TRACKING_STATES,
    WEIGHT_FIELDS,
    annotate_discards,
    annotate_overrides,
    call_search,
    card_anchor,
    discard_items,
    discard_problem,
    install_search,
    new_operation_id,
    parse_form_urlencoded,
    read_discards_safe,
    read_history_safe,
    read_overrides_safe,
    read_profile_safe,
    read_tracking_safe,
    return_label,
    safe_internal_return,
    strip_fragment,
    tracking_by_target,
    tracking_module,
    with_fragment,
)
from jobbot.cit.service import DAILY_LIMIT, SEND_INTERVAL, collect_forever, dispatch_forever
from jobbot.cit.source import allowed_url
from jobbot.cit.store import MOVE_SECTIONS, Conflict, DiscardDecision, Store
from jobbot.cv.builder import CVCompilationError, compilar_cv_dinamico
from jobbot.cv.importer import CVImportError, MAX_DOCX_BYTES, MAX_PDF_BYTES, import_cv, pdf_page_count, pdf_preview_page
from jobbot.cv.local_catalog import CatalogError, LocalCatalog, is_local_cv
from jobbot.cv.manager import MAX_PHOTO_BYTES, ManagerError, ProfileManager, VersionConflict, validate_photo_bytes
from jobbot.cv.profiles import (
    CONTACT, DEFAULT_SECTIONS, PROFILE_ALIASES, PROFILES, perfil_configurado, validate_candidate_payload,
)
from jobbot.db.applications import esta_excluido
from jobbot.matching import cit_asset_keys, reconcile_cit_targets
from jobbot.outreach.mailer import ConfigSMTP
from jobbot.outreach.wa_sender import whatsapp_url
from jobbot.search import CITY, DAILY_VIEWS, SOURCES, UNKNOWN, cit_search_role, in_daily_view, listing, paths
from jobbot.search_refresh import cached, configured_origins, enabled, refresh_periodically, verification_status

_ZONE = ZoneInfo("America/Argentina/Buenos_Aires")
_EDITABLE = {None, "borrador", "rechazado", "obsoleto"}
_MAX_FORM = 48 * 1024
_MAX_IMPORT_REQUEST_BYTES = MAX_PDF_BYTES + 64 * 1024
_MAX_PHOTO_REQUEST_BYTES = MAX_PHOTO_BYTES + 64 * 1024
_MAX_IMPORT_PARTS = 8
_BOUNDARY_RE = re.compile(rb"^[A-Za-z0-9'()+_,-./:=? ]{1,70}$")
_DOCX_MIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
_CV_DEFAULT_ACCENT = "#234B72"
_CV_ACCENT_SWATCHES = (
    ("#234B72", "Azul petróleo"),
    ("#1F5C4A", "Verde pino"),
    ("#7A2E3A", "Bordó"),
    ("#333A42", "Grafito"),
    ("#8C5A1E", "Ocre"),
    ("#39407A", "Índigo"),
)
_PHOTO_MIME_BY_EXT = {"png": "image/png", "jpg": "image/jpeg", "webp": "image/webp"}
_PHOTO_FORMAT_BY_EXT = {"png": "PNG", "jpg": "JPEG", "webp": "WEBP"}
_PHOTO_FRAMINGS = frozenset({"original", "arriba", "centro", "abajo"})


def _apply_photo_framing(data: bytes, ext: str, framing: str) -> tuple[bytes, str]:
    """Validate photo bytes and optionally crop to square anchored vertically."""
    framing = (framing or "original").strip().lower()
    if framing not in _PHOTO_FRAMINGS:
        raise _ImportRequestError(422, "El encuadre vertical seleccionado no es válido.")
    if framing == "original":
        return data, ext
    from io import BytesIO
    from PIL import Image

    with Image.open(BytesIO(data)) as img:
        width, height = img.size
        side = min(width, height)
        if width == height:
            return data, ext
        left = (width - side) // 2
        if framing == "arriba":
            top = 0
        elif framing == "abajo":
            top = height - side
        else:
            top = (height - side) // 2
        cropped = img.crop((left, top, left + side, top + side))
        if ext == "jpg" and cropped.mode not in ("RGB", "L"):
            cropped = cropped.convert("RGB")
        buf = BytesIO()
        cropped.save(buf, format=_PHOTO_FORMAT_BY_EXT[ext])
        out = buf.getvalue()
    new_ext = validate_photo_bytes(out)
    return out, new_ext


class _ImportRequestError(ValueError):
    def __init__(self, status_code: int, message: str):
        super().__init__(message)
        self.status_code = status_code
        self.message = message


def _strip_url_scheme(value: str) -> str:
    lowered = value.lower()
    if lowered.startswith("https://"):
        return value[8:]
    if lowered.startswith("http://"):
        return value[7:]
    return value


async def _parse_cv_photo_multipart(request: Request, csrf_token: str) -> dict:
    """Parse a bounded private CV photo upload/remove multipart form."""
    boundary = _extract_multipart_boundary(request.headers.get("content-type", ""))
    raw_length = request.headers.get("content-length")
    if raw_length is not None:
        raw_length = raw_length.strip()
        if not raw_length.isdigit():
            raise _ImportRequestError(400, "Solicitud de carga inválida.")
        if int(raw_length) > _MAX_PHOTO_REQUEST_BYTES:
            raise _ImportRequestError(413, "La foto supera el límite máximo de 2 MiB.")

    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > _MAX_PHOTO_REQUEST_BYTES:
            raise _ImportRequestError(413, "La foto supera el límite máximo de 2 MiB.")

    opening = b"--" + boundary + b"\r\n"
    delimiter = b"\r\n--" + boundary
    if not body.startswith(opening):
        raise _ImportRequestError(400, "Solicitud de carga inválida.")

    cursor = len(opening)
    fields: dict[str, str] = {}
    photo_bytes: bytes | None = None
    part_count = 0
    while True:
        part_count += 1
        if part_count > 12:
            raise _ImportRequestError(400, "Demasiados campos en la carga.")
        end_pos = body.find(delimiter, cursor)
        if end_pos == -1:
            raise _ImportRequestError(400, "Solicitud de carga incompleta.")
        part = bytes(body[cursor:end_pos])
        after = bytes(body[end_pos + len(delimiter):end_pos + len(delimiter) + 2])
        if after == b"--":
            finished = True
        elif after == b"\r\n":
            finished = False
            cursor = end_pos + len(delimiter) + 2
        else:
            raise _ImportRequestError(400, "Solicitud de carga inválida.")

        header_blob, sep, payload = part.partition(b"\r\n\r\n")
        if not sep:
            raise _ImportRequestError(400, "Encabezado de archivo inválido.")
        headers: dict[str, str] = {}
        try:
            for line in header_blob.decode("utf-8", errors="strict").split("\r\n"):
                hkey, hsep, hval = line.partition(":")
                if not hsep:
                    raise _ImportRequestError(400, "Encabezado de archivo inválido.")
                headers[hkey.strip().lower()] = hval.strip()
        except UnicodeError as exc:
            raise _ImportRequestError(400, "Encabezado de archivo inválido.") from exc

        from email.message import Message
        msg = Message()
        msg["Content-Disposition"] = headers.get("content-disposition", "")
        if msg.get_content_disposition() != "form-data":
            raise _ImportRequestError(400, "Encabezado de archivo inválido.")
        field_name = msg.get_param("name", header="content-disposition") or ""
        if field_name == "foto":
            if photo_bytes is not None:
                raise _ImportRequestError(422, "Subí una sola foto por vez.")
            photo_bytes = payload
        elif field_name in ("csrf", "profile_id", "expected_version", "accion", "draft_photo_token", "encuadre"):
            if field_name in fields:
                raise _ImportRequestError(400, "Campo duplicado.")
            try:
                fields[field_name] = payload.decode("utf-8", errors="strict").strip()
            except UnicodeError as exc:
                raise _ImportRequestError(400, "Solicitud de carga inválida.") from exc

        if finished:
            break

    token = fields.get("csrf", "")
    if not token or not secrets.compare_digest(token.encode("utf-8"), csrf_token.encode("utf-8")):
        raise _ImportRequestError(403, "Formulario vencido. Volvé a abrir la página.")
    accion = fields.get("accion", "subir")
    if accion not in ("subir", "quitar"):
        raise _ImportRequestError(422, "Acción de foto inválida.")
    framing = (fields.get("encuadre", "original") or "original").strip().lower()
    if framing not in _PHOTO_FRAMINGS:
        raise _ImportRequestError(422, "El encuadre vertical seleccionado no es válido.")
    if accion == "subir":
        if not photo_bytes:
            raise _ImportRequestError(422, "Elegí una imagen PNG, JPG o WebP.")
        try:
            validate_photo_bytes(photo_bytes)
        except ManagerError as exc:
            status = 413 if "2 MiB" in str(exc) else 422
            raise _ImportRequestError(status, str(exc)) from None
    return {
        "profile_id": fields.get("profile_id", ""),
        "expected_version": fields.get("expected_version", ""),
        "accion": accion,
        "draft_photo_token": fields.get("draft_photo_token", ""),
        "encuadre": framing,
        "photo_bytes": photo_bytes or b"",
    }


def _cv_form_from_import(draft) -> dict:
    contact = {
        field: (
            _strip_url_scheme(str(draft.contact.get(field) or ""))
            if field in ("portfolio", "github")
            else str(draft.contact.get(field) or "")
        )
        for field in _CV_CONTACT_FIELDS
    }
    return {
        "profile_id": "",
        "independent_contact": True,
        "contact": contact,
        "name": "",
        "code": MANUAL_PROFILE,
        "title": str(draft.profile.get("title") or ""),
        "summary": str(draft.profile.get("summary") or ""),
        "accent": "#234B72",
        "experience_text": "",
        "education_text": "",
        "projects_text": "",
        "skills_text": "\n".join(str(s) for s in (draft.profile.get("skills") or [])),
        "idiomas": str(draft.profile.get("idiomas") or ""),
        "emphasis_text": "",
        "sections": list(DEFAULT_SECTIONS),
        "sections_order": list(DEFAULT_SECTIONS),
        "photo_meta": None,
        "show_portfolio": bool(contact["portfolio"]),
        "show_github": bool(contact["github"]),
        "show_photo": False,
        "food_handling": False,
    }


def _detect_import_kind(filename: str, content_type: str) -> str:
    base = filename.rsplit("/", 1)[-1].rsplit("\\", 1)[-1].lower()
    ext_kind = "pdf" if base.endswith(".pdf") else "docx" if base.endswith(".docx") else ""
    mime = content_type.split(";", 1)[0].strip().lower()
    mime_kind = "pdf" if mime == "application/pdf" else "docx" if mime == _DOCX_MIME else ""
    if ext_kind and mime_kind and ext_kind != mime_kind:
        raise _ImportRequestError(422, "La extensión y el tipo del archivo no coinciden.")
    kind = ext_kind or mime_kind
    if not kind:
        raise _ImportRequestError(422, "Elegí un PDF con texto o un DOCX.")
    return kind


def _extract_multipart_boundary(content_type: str) -> bytes:
    if not content_type:
        raise _ImportRequestError(415, "Formato de carga inválido.")
    head, *params = content_type.split(";")
    if head.strip().lower() != "multipart/form-data":
        raise _ImportRequestError(415, "Formato de carga inválido.")
    boundary = ""
    for raw_param in params:
        key, sep, val = raw_param.partition("=")
        if sep and key.strip().lower() == "boundary":
            boundary = val.strip()
            if len(boundary) >= 2 and boundary[0] == '"' and boundary[-1] == '"':
                boundary = boundary[1:-1]
            break
    raw_boundary = boundary.encode("ascii", errors="ignore")
    if not raw_boundary or raw_boundary.decode("ascii") != boundary or not _BOUNDARY_RE.fullmatch(raw_boundary):
        raise _ImportRequestError(415, "Formato de carga inválido.")
    return raw_boundary


async def _parse_cv_import_multipart(request: Request, csrf_token: str) -> tuple[bytes, str]:
    boundary = _extract_multipart_boundary(request.headers.get("content-type", ""))
    raw_length = request.headers.get("content-length")
    if raw_length is not None:
        raw_length = raw_length.strip()
        if not raw_length.isdigit():
            raise _ImportRequestError(400, "Solicitud de carga inválida.")
        if int(raw_length) > _MAX_IMPORT_REQUEST_BYTES:
            raise _ImportRequestError(413, "El archivo supera el límite permitido (PDF 10 MiB / DOCX 5 MiB).")

    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > _MAX_IMPORT_REQUEST_BYTES:
            raise _ImportRequestError(413, "El archivo supera el límite permitido (PDF 10 MiB / DOCX 5 MiB).")

    opening = b"--" + boundary + b"\r\n"
    delimiter = b"\r\n--" + boundary
    if not body.startswith(opening):
        raise _ImportRequestError(400, "Solicitud de carga inválida.")

    cursor = len(opening)
    token: str | None = None
    file_bytes: bytes | None = None
    file_kind = ""
    part_count = 0
    while True:
        part_count += 1
        if part_count > _MAX_IMPORT_PARTS:
            raise _ImportRequestError(400, "Demasiados campos en la carga.")
        end_pos = body.find(delimiter, cursor)
        if end_pos == -1:
            raise _ImportRequestError(400, "Solicitud de carga incompleta.")
        part = bytes(body[cursor:end_pos])
        after = bytes(body[end_pos + len(delimiter):end_pos + len(delimiter) + 2])
        if after == b"--":
            finished = True
        elif after == b"\r\n":
            finished = False
            cursor = end_pos + len(delimiter) + 2
        else:
            raise _ImportRequestError(400, "Solicitud de carga inválida.")

        header_blob, sep, payload = part.partition(b"\r\n\r\n")
        if not sep:
            raise _ImportRequestError(400, "Encabezado de archivo inválido.")
        headers: dict[str, str] = {}
        try:
            for line in header_blob.decode("utf-8", errors="strict").split("\r\n"):
                hkey, hsep, hval = line.partition(":")
                if not hsep:
                    raise _ImportRequestError(400, "Encabezado de archivo inválido.")
                headers[hkey.strip().lower()] = hval.strip()
        except UnicodeError as exc:
            raise _ImportRequestError(400, "Encabezado de archivo inválido.") from exc

        disp = headers.get("content-disposition", "")
        from email.message import Message
        msg = Message()
        msg["Content-Disposition"] = disp
        if msg.get_content_disposition() != "form-data":
            raise _ImportRequestError(400, "Encabezado de archivo inválido.")
        field_name = msg.get_param("name", header="content-disposition") or ""
        if field_name == "csrf":
            if token is not None:
                raise _ImportRequestError(400, "Token duplicado.")
            try:
                token = payload.decode("utf-8", errors="strict")
            except UnicodeError as exc:
                raise _ImportRequestError(400, "Solicitud de carga inválida.") from exc
        elif field_name == "archivo":
            if file_bytes is not None:
                raise _ImportRequestError(422, "Subí un solo archivo por vez.")
            filename = msg.get_param("filename", header="content-disposition") or ""
            if isinstance(filename, tuple):
                filename = filename[2]
            file_kind = _detect_import_kind(str(filename), headers.get("content-type", ""))
            file_bytes = payload

        if finished:
            break

    if token is None or not secrets.compare_digest(token.encode("utf-8"), csrf_token.encode("utf-8")):
        raise _ImportRequestError(403, "Formulario vencido. Volvé a abrir la página.")
    if file_bytes is None or not file_bytes:
        raise _ImportRequestError(422, "El archivo está vacío o no se pudo leer.")
    max_bytes = MAX_PDF_BYTES if file_kind == "pdf" else MAX_DOCX_BYTES
    if len(file_bytes) > max_bytes:
        limit_mib = max_bytes // (1024 * 1024)
        raise _ImportRequestError(413, f"El archivo supera el límite de {limit_mib} MiB.")
    return file_bytes, file_kind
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
    "/oportunidades/detalle",
    "/seguimiento",
    "/seguimiento/detalle",
    "/preparar",
    "/configuracion",
)
_QUICK_PATHS = {"/inicio", "/buscar"}
_SAVE_STATES = frozenset({"nueva", "revisada", "guardada"})
_TRACKING_FILTERS = {"activas": ACTIVE_STATES, "finalizadas": FINAL_STATES}
_MANAGED_CV_PREFIX = "pm-"
_CV_CONTACT_FIELDS = ("nombre", "ubicacion", "email", "telefono", "portfolio", "github")
_CV_SECTION_OPTIONS = (
    ("experience", "Experiencia"),
    ("education", "Educación"),
    ("projects", "Proyectos"),
    ("skills", "Herramientas y conocimientos"),
    ("idiomas", "Idiomas"),
)
_CV_OK_MESSAGES = {
    "contacto": "Contacto compartido guardado.",
    "creado": "CV creado y guardado localmente.",
    "editado": "Cambios del CV guardados.",
    "duplicado": "Copia del CV creada.",
    "archivado": "CV archivado. Se conserva en el historial.",
    "restaurado": "CV restaurado y disponible nuevamente.",
    "predeterminado": "CV predeterminado actualizado.",
    "vinculado": "CV vinculado al catálogo local.",
    "catalogo-actualizado": "Catálogo local actualizado.",
    "local-renombrado": "Nombre del CV local actualizado. El archivo original no cambió.",
    "local-asociado": "Asociación de perfil actualizada. El adjunto original no cambió.",
    "foto": "Foto privada del CV guardada.",
    "foto-quitada": "Foto privada del CV retirada.",
}
_SAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _managed_cv_ref(profile_id: str) -> str:
    return f"{_MANAGED_CV_PREFIX}{profile_id}"


def _managed_cv_id(ref: str) -> str | None:
    if ref.startswith(_MANAGED_CV_PREFIX) and len(ref) > len(_MANAGED_CV_PREFIX):
        return ref[len(_MANAGED_CV_PREFIX):]
    return None


def _safe_pdf_filename(ref: str, name: str = "") -> str:
    base = _SAFE_FILENAME_RE.sub("_", (name or ref).strip()).strip("._-")[:80]
    return f"{base or 'cv'}.pdf"


def _normalize_multiline(raw: str) -> str:
    return raw.replace("\r\n", "\n").replace("\r", "\n")


def _format_cv_entries(entries: list[dict] | None) -> str:
    blocks = []
    for item in entries or []:
        header = str(item.get("name") or "").strip()
        period = str(item.get("period") or "").strip()
        detail = str(item.get("detail") or "").strip()
        if period or detail:
            header = f"{header} | {period}"
        if detail:
            header = f"{header} | {detail}"
        lines = [header]
        url = str(item.get("url") or "").strip()
        if url:
            lines.append(f"URL: {url}")
        for point in item.get("points") or []:
            text = str(point).strip()
            if text:
                lines.append(f"- {text}")
        blocks.append("\n".join(lines))
    return "\n\n".join(blocks)


def _parse_cv_entries(raw: str, label: str) -> list[dict]:
    normalized = _normalize_multiline(raw).strip()
    if not normalized:
        return []
    entries = []
    for block in re.split(r"\n\s*\n", normalized):
        lines = [line.strip() for line in block.splitlines() if line.strip()]
        if not lines:
            continue
        header_parts = [part.strip() for part in lines[0].split("|", 2)]
        name = header_parts[0]
        if not name:
            raise ManagerError(f"Cada bloque de {label} debe empezar con un nombre.")
        period = header_parts[1] if len(header_parts) > 1 else ""
        detail = header_parts[2] if len(header_parts) > 2 else ""
        url = ""
        points = []
        for line in lines[1:]:
            if line.lower().startswith("url:"):
                url = line[4:].strip()
            elif line.startswith("-"):
                point = line[1:].strip()
                if point:
                    points.append(point)
            else:
                points.append(line)
        entries.append({
            "name": name,
            "period": period,
            "detail": detail,
            "url": url,
            "points": points,
        })
    return entries


def _parse_cv_lines(raw: str) -> list[str]:
    return [line.strip() for line in _normalize_multiline(raw).splitlines() if line.strip()]


def _parse_cv_emphasis(raw: str) -> list[str]:
    return _split_list(_normalize_multiline(raw))


def _cv_contact_form(contact: dict | None) -> dict:
    data = contact if isinstance(contact, dict) else {}
    return {field: str(data.get(field) or "") for field in _CV_CONTACT_FIELDS}


def _ordered_section_keys(raw_order: list[str] | tuple[str, ...] | None) -> list[str]:
    allowed = [key for key, _ in _CV_SECTION_OPTIONS]
    ordered: list[str] = []
    for key in raw_order or ():
        if key in allowed and key not in ordered:
            ordered.append(key)
    for key in allowed:
        if key not in ordered:
            ordered.append(key)
    return ordered


def _cv_form_from_record(record: dict | None) -> dict:
    if record is None:
        return {
            "profile_id": "",
            "independent_contact": False,
            "contact": _cv_contact_form(None),
            "name": "",
            "code": MANUAL_PROFILE,
            "title": "",
            "summary": "",
            "accent": "#234B72",
            "experience_text": "",
            "education_text": "",
            "projects_text": "",
            "skills_text": "",
            "idiomas": "",
            "emphasis_text": "",
            "sections": list(DEFAULT_SECTIONS),
            "sections_order": list(DEFAULT_SECTIONS),
            "photo_meta": None,
            "show_portfolio": False,
            "show_github": False,
            "show_photo": False,
            "food_handling": False,
        }
    prof = record.get("profile") if isinstance(record.get("profile"), dict) else {}
    active_sections = [str(s) for s in (prof.get("sections") or DEFAULT_SECTIONS)]
    return {
        "profile_id": str(record.get("id") or ""),
        "independent_contact": bool(record.get("contact")),
        "contact": _cv_contact_form(record.get("contact")),
        "name": str(record.get("name") or ""),
        "code": str(prof.get("code") or MANUAL_PROFILE),
        "title": str(prof.get("title") or ""),
        "summary": str(prof.get("summary") or ""),
        "accent": str(prof.get("accent") or "#234B72"),
        "experience_text": _format_cv_entries(prof.get("experience")),
        "education_text": _format_cv_entries(prof.get("education")),
        "projects_text": _format_cv_entries(prof.get("projects")),
        "skills_text": "\n".join(str(s) for s in (prof.get("skills") or [])),
        "idiomas": str(prof.get("idiomas") or ""),
        "emphasis_text": ", ".join(str(e) for e in (prof.get("emphasis") or [])),
        "sections": active_sections,
        "sections_order": _ordered_section_keys(active_sections),
        "photo_meta": record.get("photo") if isinstance(record.get("photo"), dict) else None,
        "show_portfolio": bool(prof.get("show_portfolio")),
        "show_github": bool(prof.get("show_github")),
        "show_photo": bool(prof.get("show_photo")),
        "food_handling": bool(prof.get("food_handling")),
    }


def _cv_form_from_fields(fields: dict[str, list[str]]) -> dict:
    def val(name: str, default: str = "") -> str:
        return fields.get(name, [default])[0].strip()

    def checked(name: str) -> bool:
        return any(v.strip().lower() in ("1", "true", "on", "yes") for v in fields.get(name, []))

    allowed_sections = {key for key, _ in _CV_SECTION_OPTIONS}
    raw_order = val("sections_order")
    order_list = [part.strip() for part in raw_order.split(",") if part.strip()] if raw_order else []
    return {
        "profile_id": val("profile_id"),
        "independent_contact": checked("independent_contact"),
        "contact": {field: val(f"contact_{field}") for field in _CV_CONTACT_FIELDS},
        "name": val("name"),
        "code": val("code", MANUAL_PROFILE),
        "title": val("title"),
        "summary": _normalize_multiline(fields.get("summary", [""])[0]).strip(" \n"),
        "accent": val("accent", "#234B72") or "#234B72",
        "experience_text": _normalize_multiline(fields.get("experience_text", [""])[0]).strip(),
        "education_text": _normalize_multiline(fields.get("education_text", [""])[0]).strip(),
        "projects_text": _normalize_multiline(fields.get("projects_text", [""])[0]).strip(),
        "skills_text": _normalize_multiline(fields.get("skills_text", [""])[0]).strip(),
        "idiomas": val("idiomas"),
        "emphasis_text": _normalize_multiline(fields.get("emphasis_text", [""])[0]).strip(),
        "sections": [s for s in fields.get("sections", []) if s in allowed_sections],
        "sections_order": _ordered_section_keys(order_list) if order_list else [],
        "photo_meta": None,
        "draft_photo_token": val("draft_photo_token"),
        "draft_photo_removed": checked("draft_photo_removed"),
        "show_portfolio": checked("show_portfolio"),
        "show_github": checked("show_github"),
        "show_photo": checked("show_photo"),
        "food_handling": checked("food_handling"),
    }


def _cv_payload_from_form(form_state: dict, *, previous_sections: list[str] | None = None) -> dict:
    selected_sections = set(form_state["sections"])
    explicit_order = form_state.get("sections_order") or []
    base_order = explicit_order if explicit_order else (previous_sections or [])
    ordered_sections = [s for s in base_order if s in selected_sections]
    for key, _ in _CV_SECTION_OPTIONS:
        if key in selected_sections and key not in ordered_sections:
            ordered_sections.append(key)
    return {
        "code": form_state["code"],
        "title": form_state["title"],
        "summary": form_state["summary"],
        "accent": form_state["accent"],
        "experience": _parse_cv_entries(form_state["experience_text"], "Experiencia"),
        "education": _parse_cv_entries(form_state["education_text"], "Educación"),
        "projects": _parse_cv_entries(form_state["projects_text"], "Proyectos"),
        "skills": _parse_cv_lines(form_state["skills_text"]),
        "idiomas": form_state["idiomas"],
        "emphasis": _parse_cv_emphasis(form_state["emphasis_text"]),
        "sections": ordered_sections,
        "show_portfolio": bool(form_state["show_portfolio"]),
        "show_github": bool(form_state["show_github"]),
        "show_photo": bool(form_state["show_photo"]),
        "food_handling": bool(form_state["food_handling"]),
    }


def _read_cv_store_safe(cv_manager: ProfileManager | None) -> tuple[dict | None, str]:
    if cv_manager is None:
        return None, ""
    try:
        return cv_manager.snapshot(), ""
    except (ManagerError, OSError):
        return None, "No se pudo leer el almacenamiento privado de CV."


def _read_local_catalog(catalog: LocalCatalog | None) -> tuple[dict, str]:
    if catalog is None:
        return {}, ""
    try:
        return catalog.options(), ""
    except (CatalogError, OSError):
        return {}, "No se pudo leer el catálogo de documentos locales."


def _build_cv_catalog(
    cv_manager: ProfileManager | None,
    *,
    preserve_ref: str = "",
    local_catalog: LocalCatalog | None = None,
) -> tuple[list[dict], dict[str, str], str, str]:
    """Return (options, labels_map, default_ref, error) without mutating disk."""
    snapshot, error = _read_cv_store_safe(cv_manager)
    options: list[dict] = []
    labels: dict[str, str] = {}
    default_ref = ""
    records_by_ref: dict[str, dict] = {}
    if snapshot is not None:
        default_id = snapshot.get("default_id")
        for rec in snapshot.get("profiles") or []:
            ref = _managed_cv_ref(rec["id"])
            records_by_ref[ref] = rec
            labels[ref] = f"{rec['name']} (archivado)" if rec.get("archived") else rec["name"]
            if rec.get("archived"):
                continue
            is_default = rec["id"] == default_id
            if is_default:
                default_ref = ref
            prof = rec.get("profile") or {}
            options.append({
                "ref": ref,
                "name": rec["name"],
                "title": str(prof.get("title") or rec["name"]),
                "code": str(prof.get("code") or ""),
                "label": f"{rec['name']} — {prof.get('title', '')}" + (" (predeterminado)" if is_default else ""),
                "managed": True,
                "archived": False,
                "default": is_default,
                "configured": True,
            })
    local_options, local_error = _read_local_catalog(local_catalog)
    for ref, item in local_options.items():
        labels[ref] = item["name"]
    local_default = snapshot["default_id"] if snapshot else None
    if local_default and is_local_cv(local_default):
        default_ref = local_default
    for ref, item in local_options.items():
        if not item["available"] and ref not in (preserve_ref, default_ref):
            continue
        is_default = ref == default_ref
        label = item["name"]
        if is_default:
            label += " (predeterminado)"
        if not item["available"]:
            label += " (PDF no disponible)"
        options.append({
            "ref": ref, "name": item["name"], "title": item["name"], "label": label,
            "managed": False, "archived": False, "default": is_default, "configured": item["available"],
        })
    for code, prof in PROFILES.items():
        labels[code] = prof.title
        options.append({
            "ref": code,
            "name": prof.title,
            "title": prof.title,
            "code": code,
            "label": f"{prof.title} ({code})",
            "managed": False,
            "archived": False,
            "default": False,
            "configured": perfil_configurado(code),
        })
    if preserve_ref and not any(opt["ref"] == preserve_ref for opt in options):
        if preserve_ref in records_by_ref:
            rec = records_by_ref[preserve_ref]
            prof = rec.get("profile") or {}
            options.insert(0, {
                "ref": preserve_ref,
                "name": rec["name"],
                "title": str(prof.get("title") or rec["name"]),
                "code": str(prof.get("code") or ""),
                "label": f"{rec['name']} (archivado)",
                "managed": True,
                "archived": True,
                "default": False,
                "configured": True,
            })
        else:
            alias_target = PROFILE_ALIASES.get(preserve_ref)
            base_title = PROFILES[alias_target].title if alias_target in PROFILES else preserve_ref
            if is_local_cv(preserve_ref):
                base_title = "CV local (PDF no disponible)"
            labels.setdefault(preserve_ref, base_title)
            options.insert(0, {
                "ref": preserve_ref,
                "name": preserve_ref,
                "title": base_title,
                "code": preserve_ref,
                "label": base_title if is_local_cv(preserve_ref) else f"{base_title} (anterior: {preserve_ref})",
                "managed": False,
                "archived": False,
                "default": False,
                "configured": False,
            })
    return options, labels, default_ref, " ".join(filter(None, (error, local_error)))


def _date(microseconds: int | None) -> str:
    return datetime.fromtimestamp(microseconds / 1_000_000, tz=_ZONE).strftime("%d/%m/%Y %H:%M") if microseconds else ""


def _split_list(raw: str) -> list[str]:
    return list(dict.fromkeys(part.strip() for part in raw.replace("\n", ",").split(",") if part.strip()))


def _safe_redirect(raw: str, fallback: str) -> str:
    candidate = safe_internal_return(raw, "")
    if not candidate:
        return fallback
    if urlsplit(candidate).path in _SAFE_NEXT_PATHS:
        return candidate
    return fallback


def _with_ok(url: str, value: str = "1") -> str:
    parsed = urlsplit(url)
    pairs = [(k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True) if k != "ok"]
    pairs.append(("ok", value))
    return urlunsplit(("", "", parsed.path, urlencode(pairs), parsed.fragment))


def _allow_local_original(request: Request, port: int) -> bool:
    return (
        request.client is not None
        and request.client.host == "127.0.0.1"
        and request.headers.get("x-forwarded-for") is None
        and request.headers.get("forwarded") is None
        and request.headers.get("sec-fetch-site") in (None, "none", "same-origin")
        and request.headers.get("origin") in (None, f"http://127.0.0.1:{port}")
    )


def _preparar_opportunity(
    target_id: str, *, cit_path: Path, tracking_db: Path | None,
) -> dict:
    """Resolve an exact catalog identity with the same reconciliation used by Explore."""
    if not target_id or target_id.startswith("emp-"):
        return {}
    for state in ("", "archivada"):
        try:
            snapshot = call_search(
                params={"city": "", "source": "", "state": state},
                hide_expired=False,
                cit_path=cit_path,
                discarded=False,
                tracking_db=tracking_db,
                cit_link_data=True,
            )
        except (ValueError, sqlite3.Error, OSError):
            return {}
        matches = [item for item in snapshot.get("items", []) if item.get("target_id") == target_id]
        if matches:
            return matches[0] if len(matches) == 1 else {}
    return {}


def _persistent_cit_origins(item: dict) -> dict[int, dict]:
    return {
        origin["notice_id"]: origin
        for origin in item.get("origins", [])
        if origin.get("source") == "CIT" and origin.get("notice_id") is not None
    }


def _cache_cit_origins(item: dict) -> list[dict]:
    return [
        origin for origin in item.get("origins", [])
        if origin.get("source") == "CIT"
        and origin.get("notice_id") is None
        and re.fullmatch(r"[0-9a-f]{64}", origin.get("fingerprint") or "")
        and allowed_url(origin.get("url") or "")
        and origin.get("cit_text")
        and origin.get("published")
    ]


def _verify_preparar_notice(
    target_id: str, notice_id: int, *, cit_path: Path, tracking_db: Path | None,
) -> bool:
    """Check explicit selection against the current origins; direct CIT links have no target."""
    return not target_id or notice_id in _persistent_cit_origins(
        _preparar_opportunity(target_id, cit_path=cit_path, tracking_db=tracking_db)
    )


def _cit_explore_discard(notice, records, *, cit_path, tracking_db):
    """Find an explicit decision only through an exact, actionable CIT origin."""
    notice_id = notice["id"]
    matches = [
        (item, origins) for item, origins in discard_items(cit_path=cit_path, tracking_db=tracking_db, source="CIT")
        if notice_id in origins
    ]
    if not matches:
        # A title or ready post can disappear from search while its decision survives.
        # Check canonical and historical IDs before treating the action as local.
        fingerprint = notice["fingerprint"]
        origins = [
            item for item in cached(paths()[2])[0]
            if item["source"] == "CIT" and item.get("fingerprint") == fingerprint
        ]
        role = cit_search_role(dict(notice)) or "Puesto por identificar"
        local = dict(listing("CIT", dict(notice, role=role)), fingerprint=fingerprint, notice_id=notice_id)
        plan = reconcile_cit_targets([local, *origins], collections=([local], origins), extra_known_ids=records.keys())
        ids = set(cit_asset_keys([local], collections=([local],)))
        ids.update(plan.canonical_ids)
        ids.update(plan.target_ids)
        ids.update(plan.historical_matches)
        ids.update(alias for aliases in plan.aliases_by_canonical.values() for alias in aliases)
        if ids.intersection(records):
            raise Conflict("Este aviso tiene una decisión en Explorar, pero el vínculo ya no se puede verificar.")
        return None
    item, origins = matches[0]
    if len(matches) != 1 or origins != {notice_id}:
        raise Conflict("Hay más de una coincidencia CIT en Explorar. Revisá los avisos antes de cambiarlos.")
    if not item.get("discard_available"):
        raise Conflict("No se pudo vincular el descarte de Explorar con este aviso CIT. Revisá ambas vistas.")
    decision = records.get(item["target_id"])
    if item["discard_version"] != (decision["version"] if decision else 0):
        raise Conflict("El descarte cambió en Explorar. Recargá el aviso CIT e intentá de nuevo.")
    return decision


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


def _local_draft_for_channel(
    channel: str,
    *,
    role: str,
    employer: str,
    profile_code: str,
    cv_title: str | None = None,
    candidate_name: str | None = None,
    candidate_email: str | None = None,
) -> tuple[str, str]:
    title = cv_title if cv_title is not None else PROFILES[profile_code].title
    name = candidate_name if candidate_name is not None else (os.getenv("SENDER_NAME") or CONTACT["nombre"])
    if candidate_email is not None:
        sender = candidate_email
    else:
        try:
            sender = sender_address(os.getenv("SMTP_USER"))
        except ValueError:
            sender = ""
    target_role = role or title
    subject = f"Postulación - {target_role}" + (f" · {employer}" if employer else "")
    greeting = f"Hola, equipo de {employer}," if employer else "Hola,"
    if channel == "WhatsApp":
        body = (
            f"{greeting} te escribo por la búsqueda de {target_role}. "
            f"Te adjunto mi CV en PDF ({title}) para que puedan revisarlo. "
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
            f"Llevar CV impreso ({title}). Presentación sugerida: "
            f"\"Hola, buen día. Vengo a acercar mi CV para el puesto de {target_role}. Quedo a disposición.\""
        )
        return f"Entrega presencial - {target_role}", body
    if channel == "Formulario":
        body = (
            f"Presentación breve para formulario ({target_role}):\n\n"
            f"Me interesa postularme al puesto de {target_role}"
            + (f" en {employer}." if employer else ".")
            + f" Adjunto mi CV ({title}) y quedo a disposición para una entrevista. Saludos, {name}."
        )
        return subject, body
    body = "\n\n".join(filter(None, (
        greeting,
        f"Les escribo con interés en postularme para {target_role}." if role else "Les acerco mi CV para futuras búsquedas laborales.",
        f"Adjunto mi CV en PDF ({title}). Quedo a disposición para conversar sobre la oportunidad. Muchas gracias por su tiempo.",
        "\n".join(filter(None, (name, sender))),
    )))
    return subject, body


def create_app(
    store: Store,
    profiles: frozenset[str],
    *,
    port: int,
    start_workers: bool = True,
    manual_dispatch: bool = False,
    tracking_db: Path | None = None,
    cv_store_path: Path | None = None,
    cv_local_catalog: LocalCatalog | None = None,
) -> FastAPI:
    resolved_cv_path: Path | None = None
    if cv_store_path is not None:
        resolved_cv_path = Path(cv_store_path)
    else:
        env_cv_path = os.getenv("JOBBOT_CV_STORE_PATH", "").strip()
        if env_cv_path:
            resolved_cv_path = Path(env_cv_path).expanduser()
    cv_manager = ProfileManager(resolved_cv_path) if resolved_cv_path is not None else None
    checkout = Path(__file__).resolve().parents[3]
    local_catalog = cv_local_catalog
    if local_catalog is None and cv_manager is not None and (checkout / ".git").exists():
        local_catalog = LocalCatalog.for_checkout(checkout)

    def cv_catalog(*, preserve_ref: str = ""):
        return _build_cv_catalog(cv_manager, preserve_ref=preserve_ref, local_catalog=local_catalog)

    # Short-lived, bounded cache for unsaved draft photos (never written to disk until saved).
    _draft_photos: OrderedDict[str, dict] = OrderedDict()
    _draft_photos_lock = threading.Lock()
    _DRAFT_PHOTO_CACHE_MAX = 8
    _DRAFT_PHOTO_TTL = 1800.0

    def _prune_draft_photos(now: float) -> None:
        expired = [k for k, v in _draft_photos.items() if v["expires_at"] <= now]
        for k in expired:
            _draft_photos.pop(k, None)

    def _store_draft_photo(data: bytes, ext: str, *, replace_token: str = "") -> dict:
        now = time.monotonic()
        token = secrets.token_urlsafe(24)
        digest = hashlib.sha256(data).hexdigest()
        entry = {
            "data": data,
            "ext": ext,
            "sha256": digest,
            "size": len(data),
            "expires_at": now + _DRAFT_PHOTO_TTL,
        }
        with _draft_photos_lock:
            _prune_draft_photos(now)
            if replace_token:
                _draft_photos.pop(replace_token, None)
            while len(_draft_photos) >= _DRAFT_PHOTO_CACHE_MAX:
                _draft_photos.popitem(last=False)
            _draft_photos[token] = entry
        return {"token": token, "ext": ext, "sha256": digest, "size": len(data)}

    def _get_draft_photo(token: str) -> dict | None:
        if not token:
            return None
        now = time.monotonic()
        with _draft_photos_lock:
            _prune_draft_photos(now)
            entry = _draft_photos.get(token)
            if entry is not None:
                _draft_photos.move_to_end(token)
            return entry

    def _drop_draft_photo(token: str) -> None:
        if not token:
            return
        with _draft_photos_lock:
            _draft_photos.pop(token, None)

    # Short-lived, bounded cache binding HTML preview page counts to exact compiled PDF bytes.
    _pdf_previews: OrderedDict[str, dict] = OrderedDict()
    _pdf_previews_lock = threading.Lock()
    _PREVIEW_CACHE_MAX = 8
    _PREVIEW_CACHE_TTL = 60.0
    _PREVIEW_CACHE_MAX_BYTES = 10 * 1024 * 1024
    _preview_page_slots = asyncio.Semaphore(2)
    _STALE_PREVIEW_MSG = "La vista previa venció o el CV cambió. Recargá Mis CV o Preparar para actualizar la vista previa."

    def _prune_pdf_previews(now: float) -> None:
        expired = [k for k, v in _pdf_previews.items() if v["expires_at"] <= now]
        for k in expired:
            _pdf_previews.pop(k, None)

    def _store_pdf_preview(
        *, code: str, puesto: str, empresa: str, pdf: bytes | None = None,
        digest: str = "", filename: str, store_version: int | None, private: bool,
        pages: int | None = None,
    ) -> str:
        if pdf is not None and len(pdf) > _PREVIEW_CACHE_MAX_BYTES:
            return ""
        if pdf is None and not digest:
            return ""
        now = time.monotonic()
        token = secrets.token_urlsafe(24)
        with _pdf_previews_lock:
            _prune_pdf_previews(now)
            while len(_pdf_previews) >= _PREVIEW_CACHE_MAX:
                _pdf_previews.popitem(last=False)
            _pdf_previews[token] = {
                "code": code,
                "puesto": puesto,
                "empresa": empresa,
                "pdf": pdf,
                "pages": pages,
                "digest": digest,
                "filename": filename,
                "store_version": store_version,
                "private": private,
                "expires_at": now + _PREVIEW_CACHE_TTL,
            }
        return token

    def _take_pdf_preview(
        token: str, *, code: str, puesto: str, empresa: str,
        current_store_version: int | None, is_loopback: bool,
    ) -> dict | None:
        if not token:
            return None
        now = time.monotonic()
        with _pdf_previews_lock:
            _prune_pdf_previews(now)
            entry = _pdf_previews.get(token)
            if entry is None:
                return None
            if entry["private"] and not is_loopback:
                return None
            if entry["code"] != code or entry["puesto"] != puesto or entry["empresa"] != empresa:
                return None
            if entry["store_version"] is not None and entry["store_version"] != current_store_version:
                _pdf_previews.pop(token, None)
                return None
            _pdf_previews.move_to_end(token)
            return entry

    async def _compile_preview_pdf(
        *, code: str, puesto: str, empresa: str,
        filename: str, store_version: int | None, private: bool,
        render_data: dict | None = None, perfil_cv: str | None = None,
        keywords: list[str] | tuple[str, ...] = (),
    ) -> tuple[int | None, str]:
        try:
            kwargs: dict = {
                "puesto_objetivo": puesto,
                "priorizar_requisitos": True,
            }
            if render_data is not None:
                kwargs["render_data"] = render_data
            else:
                kwargs["perfil_cv"] = perfil_cv
            pdf_bytes = await compilar_cv_dinamico(empresa or "Vista previa", list(keywords), **kwargs)
        except (CVCompilationError, OSError):
            return None, ""
        token = _store_pdf_preview(
            code=code, puesto=puesto, empresa=empresa, pdf=pdf_bytes,
            filename=filename, store_version=store_version, private=private,
        )
        if not token:
            # Never publish a page count tied to bytes that were not retained.
            return None, ""
        pages = await asyncio.to_thread(pdf_page_count, pdf_bytes)
        return pages, token

    async def _load_local_preview_pdf(
        *, code: str, puesto: str, empresa: str, allow_local: bool,
    ) -> tuple[int | None, str]:
        if local_catalog is None or not allow_local:
            return None, ""
        try:
            raw_pdf = await asyncio.to_thread(
                local_catalog.pdf, code, allow_original=allow_local,
            )
        except (CatalogError, FileNotFoundError, OSError):
            return None, ""
        pages = await asyncio.to_thread(pdf_page_count, raw_pdf)
        digest = hashlib.sha256(raw_pdf).hexdigest()
        token = _store_pdf_preview(
            code=code, puesto=puesto, empresa=empresa,
            pdf=None, digest=digest, filename="cv-local.pdf",
            store_version=None, private=True,
        )
        return pages, token

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        tasks = []
        if start_workers:
            auto_ready = asyncio.Event()
            tasks = [
                asyncio.create_task(collect_forever(store, profiles, auto_ready)),
                asyncio.create_task(dispatch_forever(store, profiles, auto_ready)),
            ]
        elif manual_dispatch:
            # Never set auto_ready and pass empty profiles so Store.claim only dispatches mode='manual'.
            tasks = [
                asyncio.create_task(dispatch_forever(store, frozenset(), asyncio.Event())),
            ]
        _app.state.dispatch_task = tasks[-1] if tasks else None
        if os.getenv("JOBBOT_PUBLIC_ORIGINS_PERIODIC") == "1":
            tasks.append(asyncio.create_task(refresh_periodically(store.path)))
        try:
            yield
        finally:
            _app.state.dispatch_task = None
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    from .site import local_app

    app, views = local_app(port, lifespan)
    views.env.filters["date"] = _date
    views.env.globals.update(
        card_anchor=card_anchor,
        with_fragment=with_fragment,
        return_label=return_label,
    )
    csrf = secrets.token_urlsafe(32)
    install_search(
        app,
        views,
        cit_path=store.path,
        sections=_SECTIONS,
        integrated=True,
        tracking_db=tracking_db,
        csrf=csrf,
        cit_store=store,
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
                "shift_options": SHIFT_OPTIONS,
                "modality_options": MODALITY_OPTIONS,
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

    def smtp_issue() -> str:
        try:
            ConfigSMTP.from_env()
        except ValueError:
            return "Falta configurar el correo de salida (SMTP) o su configuración es inválida."
        task = getattr(app.state, "dispatch_task", None)
        if task is None or task.done():
            return "El despachador SMTP está detenido. El borrador queda disponible para revisión."
        return ""

    def _safe_cv_label(cv_ref: str) -> str:
        _, labels, _, _ = cv_catalog(preserve_ref=cv_ref)
        return labels.get(cv_ref, "CV seleccionado")

    async def _resolve_cv_attachment(
        cv_ref: str, *, profile: str, notice, allow_original: bool,
    ) -> tuple[bytes | None, str, int | None]:
        raw = cv_ref.strip()
        if not raw or raw == profile:
            return None, "", None
        managed_id = _managed_cv_id(raw)
        if managed_id is not None:
            if not allow_original:
                raise ValueError("El PDF privado sólo está disponible desde el equipo local.")
            if cv_manager is None:
                raise ValueError("El CV seleccionado no está disponible.")
            render_data = await asyncio.to_thread(cv_manager.get_render_data, managed_id)
            target_role = ((notice["role"] or "") if (not notice["profile"] or notice["profile"] == profile) else "")[:120]
            matched_keywords = list(keywords_for_profile(notice, render_data["profile"]))
            pdf = await compilar_cv_dinamico(
                (notice["employer"] or "")[:120] or "Vista previa",
                matched_keywords,
                puesto_objetivo=target_role,
                priorizar_requisitos=True,
                render_data=render_data,
            )
            return pdf, raw, render_data["store_version"]
        if is_local_cv(raw):
            if not allow_original:
                raise ValueError("El PDF privado sólo está disponible desde el equipo local.")
            if local_catalog is None:
                raise ValueError("El catálogo local de CV no está disponible.")
            try:
                pdf = await asyncio.to_thread(local_catalog.pdf, raw, allow_original=allow_original)
            except FileNotFoundError:
                raise ValueError("El PDF vinculado no está disponible.") from None
            except (CatalogError, OSError):
                raise ValueError("El PDF vinculado es inaccesible o incompatible.") from None
            return pdf, raw, None
        raise ValueError("El CV seleccionado no es válido.")

    def render_notice(request: Request, notice, *, requested=None, regenerate=False, values=None, error="", status_code=200, return_to: str = ""):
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
        saved_cv_ref = (saved["cv_ref"] if saved and "cv_ref" in saved.keys() else "") or ""
        stale = bool(saved and notice["profile"] and saved["profile"] != notice["profile"])
        profile = select_profile(notice, requested or (saved["profile"] if saved and not stale else None))
        active_cv_ref = (values.get("cv_ref", "") if values is not None else (saved_cv_ref if not stale and saved and saved["profile"] == profile else "")).strip()
        if active_cv_ref == profile:
            active_cv_ref = ""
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
        raw_back = return_to if return_to else request.query_params.get("return_to", "")
        if not raw_back:
            referer = request.headers.get("referer", "")
            if referer:
                ref_parts = urlsplit(referer)
                expected_origin = f"http://127.0.0.1:{port}"
                if f"{ref_parts.scheme}://{ref_parts.netloc}" == expected_origin:
                    ref_rel = urlunsplit(("", "", ref_parts.path, ref_parts.query, ref_parts.fragment))
                    if ref_parts.path in ("/inicio", "/buscar", "/guardadas", "/oportunidades/detalle"):
                        raw_back = ref_rel
        clean_return = safe_internal_return(raw_back, "")
        back_url = clean_return or _SECTIONS[notice["section"]][0]
        back_text = return_label(clean_return) if clean_return else f"Volver a {_SECTIONS[notice['section']][1]}"
        return view(
            request, "notice.html", status_code=status_code, notice=notice, email=address, name=name,
            values=defaults if values is None else values,
            saved=saved if not stale and saved and saved["profile"] == profile else None, stale=stale,
            can_edit=can_edit,
            smtp_unavailable_reason=smtp_issue(),
            linked_target_id=(
                values.get("target_id", "") if values is not None else saved["target_id"] if saved else ""
            ),
            error=error or (sender_error if can_edit else ""), selected_profile=profile, keywords=notice_keywords(notice, profile),
            cv_ref=active_cv_ref, cv_ref_label=_safe_cv_label(active_cv_ref) if active_cv_ref else "",
            whatsapp_body=whatsapp_body, whatsapp_link=whatsapp_url(notice["phone"], whatsapp_body) if whatsapp_body else "",
            section=notice["section"], dispatch_pause=pause, regenerated=regenerate,
            return_to=clean_return, back_url=back_url, back_label=back_text,
        )

    def _safe_search_snapshot(*, section: str = "jobs", sort: str = "date", city: str = "", hide_expired: bool = False) -> dict:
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
                hide_expired=hide_expired,
                cit_path=store.path,
                sort=sort,
                tracking_db=tracking_db,
            )
        except (ValueError, sqlite3.Error, OSError):
            return {
                "items": [],
                "warnings": ["No se pudo leer el índice de búsqueda local."],
                "search_available": False,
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
        updated: bool = False,
        discard_notice: str = "",
        override_notice: str = "",
        undo_target: str = "",
        undo_operation: str = "",
        undo_next: str = "",
    ):
        profile, profile_error = read_profile_safe(db_path=tracking_db)
        city = (profile or {}).get("city", CITY)
        snapshot = _safe_search_snapshot(section="jobs", sort="date", city=city, hide_expired=True)
        tracked, tracking_error = read_tracking_safe(db_path=tracking_db)
        tracking_map = tracking_by_target(tracked)
        rows = tracked or []
        today_iso = datetime.now(_ZONE).date().isoformat()

        matches = [item for item in snapshot["items"] if item.get("status") != "Vencida"]
        today_items = [item for item in matches if in_daily_view(item, today_iso, "new")]

        discard_records, discard_error = read_discards_safe(db_path=tracking_db)
        override_records, override_error = read_overrides_safe(db_path=tracking_db)
        top_items = annotate_overrides(annotate_discards(matches[:5], discard_records), override_records)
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
        visible_reminders = reminders[:6]
        resume_reminder_url = ""
        for index, rec in enumerate(reminders):
            if rec["reminder"] > today_iso:
                break
            target_id = rec["target_id"]
            if not target_id.strip() or len(target_id) > 240:
                continue
            try:
                if date.fromisoformat(rec["reminder"]).isoformat() != rec["reminder"]:
                    continue
            except ValueError:
                continue
            anchor = (
                f"rem-{card_anchor(target_id) or index + 1}"
                if index < len(visible_reminders) else "proximas-acciones"
            )
            resume_reminder_url = "/seguimiento/detalle?" + urlencode({
                "target_id": target_id,
                "return_to": f"/inicio#{anchor}",
            })
            break
        search_available = snapshot.get("search_available", True)
        warnings = list(dict.fromkeys(
            warning for warning in (*snapshot["warnings"], profile_error) if warning and warning != tracking_error
        ))
        dates_partial = any(not item.get("first_published") for item in matches)
        scores = [item["score"] for item in today_items if item.get("score") is not None]
        daily_values = {
            "new": len(today_items) if search_available else None,
            "affinity": (
                sum(in_daily_view(item, today_iso, "affinity") for item in today_items)
                if search_available and not profile_error and (scores or not today_items) else None
            ),
            "saved": (
                sum(in_daily_view(item, today_iso, "saved", tracking_map.get(item.get("target_id"), {}))
                    for item in today_items)
                if search_available and tracked is not None else None
            ),
        }
        metrics = tuple(
            (
                "/buscar?" + urlencode({
                    "city": city, "daily": daily, "published_on": today_iso,
                    "sort": "score" if daily == "affinity" else "date",
                }),
                label, daily_values[daily], daily == "affinity" and len(scores) != len(today_items),
            )
            for daily, label in DAILY_VIEWS.items()
        )
        counts = store.status_counts()
        return view(
            request,
            "inicio.html",
            active_nav="inicio",
            default_city=city,
            unknown=UNKNOWN,
            jobs=snapshot["jobs"],
            companies=snapshot["companies"],
            warnings=warnings,
            top_items=top_items,
            search_available=search_available,
            sources_partial=search_available and snapshot.get("sources_partial", False),
            dates_partial=search_available and dates_partial,
            metrics=metrics,
            refresh_enabled=bool(enabled()),
            refresh_complete=updated,
            source_diagnostics=snapshot["states"],
            all_sources=SOURCES,
            reminder_count=len(reminders),
            reminders=visible_reminders,
            resume_reminder_url=resume_reminder_url,
            tracking_map=tracking_map,
            tracking_available=tracked is not None,
            tracking_error=tracking_error,
            discard_error=discard_error,
            discard_notice=(
                "No se pudo completar el descarte. Revisá el almacenamiento local."
                if discard_error or discard_notice == "read"
                else "El descarte cambió. Recargá la búsqueda e intentá de nuevo."
                if discard_notice == "conflict"
                else "Oportunidad descartada. " + DISCARD_SCOPE_NOTICE
                if discard_notice == "discarded"
                else "Oportunidad restaurada. " + DISCARD_SCOPE_NOTICE
                if discard_notice == "restored"
                else ""
            ),
            discard_notice_kind=discard_notice,
            override_error=override_error,
            override_notice_kind=override_notice,
            override_notice=(
                OVERRIDE_NOTICE_MESSAGES["read"]
                if override_error or override_notice == "read"
                else OVERRIDE_NOTICE_MESSAGES.get(override_notice, "")
            ),
            undo=undo,
            flash_ok="Cambios guardados." if ok else "",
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
        _cv_opts, cv_labels, _default_cv, cv_err = cv_catalog()
        return view(
            request,
            "guardadas.html",
            active_nav="guardadas",
            filtro=filtro,
            items=items,
            counts=counts,
            cv_labels=cv_labels,
            tracking_available=tracked is not None,
            tracking_error=" ".join(filter(None, (tracking_error, cv_err))),
            flash_ok="Seguimiento actualizado." if ok else "",
            flash_err="",
        )

    @app.get("/oportunidades/detalle", response_class=HTMLResponse)
    def opportunity_detail(
        request: Request,
        target_id: str = "",
        return_to: str = "",
        ok: str = "",
        override_notice: str = "",
    ):
        clean_tid = target_id.strip()[:240]
        clean_return = safe_internal_return(return_to, "")
        back_url = clean_return or "/buscar"
        back_text = return_label(back_url)
        back_list_url = strip_fragment(back_url)
        if not clean_tid:
            return view(
                request,
                "opportunity_detail.html",
                status_code=400,
                active_nav="buscar",
                found=False,
                target_id="",
                row=None,
                tr=None,
                is_company=False,
                return_to=clean_return,
                back_url=back_list_url,
                back_label=back_text,
                unknown=UNKNOWN,
                flash_ok="",
                tracking_available=False,
                tracking_error="Falta el identificador de la oportunidad.",
                detail_return_url="/buscar",
            )

        found_row = None
        is_company = clean_tid.startswith("emp-")
        try:
            for section, discarded_flag in (("jobs", False), ("jobs", True), ("companies", False), ("companies", True)):
                snap = call_search(
                    params={"q": "", "city": "", "source": "", "channel": "", "shift": "", "age": "", "section": section},
                    hide_expired=False,
                    cit_path=store.path,
                    discarded=discarded_flag,
                    tracking_db=tracking_db,
                )
                hit = next((item for item in snap["items"] if item.get("target_id") == clean_tid), None)
                if hit is not None:
                    found_row = hit
                    is_company = section == "companies"
                    break
        except (ValueError, sqlite3.Error, OSError):
            found_row = None

        tracked, tracking_error = read_tracking_safe(db_path=tracking_db)
        tr = tracking_by_target(tracked).get(clean_tid)
        discard_records, discard_error = read_discards_safe(db_path=tracking_db)
        override_records, override_error = read_overrides_safe(db_path=tracking_db)
        if found_row is not None:
            found_row = annotate_overrides(annotate_discards([found_row], discard_records), override_records)[0]

        if found_row is None and tr is None:
            return view(
                request,
                "opportunity_detail.html",
                status_code=404,
                active_nav="buscar",
                found=False,
                target_id=clean_tid,
                row=None,
                tr=None,
                is_company=is_company,
                return_to=clean_return,
                back_url=back_list_url,
                back_label=back_text,
                unknown=UNKNOWN,
                flash_ok="",
                tracking_available=tracked is not None,
                tracking_error=" ".join(filter(None, (tracking_error, discard_error))),
                detail_return_url="/buscar",
            )

        if found_row is None and tr is not None:
            # Synthesize a minimal read view from tracking history when the source post disappeared.
            is_company = tr.get("kind") == "espontanea"
            found_row = {
                "target_id": clean_tid,
                "role": tr.get("role") or "",
                "employer": tr.get("employer") or "Sin informar",
                "location": "",
                "shift": "",
                "status": "Sin aviso activo",
                "published": tr.get("applied_on") or "",
                "detected": "",
                "sources": ["Seguimiento local"],
                "channels": [tr["channel"]] if tr.get("channel") else [],
                "origins": [],
                "conditions": ["El aviso original ya no figura en el índice local. Se conserva tu seguimiento."],
                "profile": tr.get("cv") or "",
                "score": None,
                "reasons": [],
                "discard_available": False,
                "discarded": False,
                "discard_version": 0,
                "override": {},
                "original_fields": {},
                "override_version": 0,
                "override_updated_at": "",
                "override_available": False,
            }

        detail_self = "/oportunidades/detalle?" + urlencode(
            {"target_id": clean_tid, **({"return_to": clean_return} if clean_return else {})}
        )
        nav_path = urlsplit(back_url).path
        active_nav = "inicio" if nav_path == "/inicio" else ("guardadas" if nav_path == "/guardadas" else "buscar")
        _cv_opts, cv_labels, _default_cv, _cv_err = cv_catalog()
        return view(
            request,
            "opportunity_detail.html",
            active_nav=active_nav,
            found=True,
            target_id=clean_tid,
            row=found_row,
            tr=tr,
            is_company=is_company,
            cv_labels=cv_labels,
            return_to=clean_return,
            back_url=back_url,
            back_label=back_text,
            detail_return_url=detail_self,
            unknown=UNKNOWN,
            flash_ok="Cambios guardados." if ok else "",
            override_error=override_error,
            override_notice_kind=override_notice,
            override_notice=(
                OVERRIDE_NOTICE_MESSAGES["read"]
                if override_error or override_notice == "read"
                else OVERRIDE_NOTICE_MESSAGES.get(override_notice, "")
            ),
            tracking_available=tracked is not None,
            tracking_error=" ".join(filter(None, (tracking_error, discard_error))),
            op_id=new_operation_id(),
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
        return_to: str = "",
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
        cv_options, cv_labels, default_cv_ref, cv_error = cv_catalog()
        board_draft = dict(draft) if draft is not None else _empty_tracking_draft()
        if draft is None and default_cv_ref and not board_draft.get("cv"):
            board_draft["cv"] = default_cv_ref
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
            tracking_error=" ".join(filter(None, (tracking_error, cv_error))),
            draft=board_draft,
            cv_options=cv_options,
            cv_labels=cv_labels,
            default_cv_ref=default_cv_ref,
            flash_ok=flash_ok,
            flash_err=flash_err,
            conflict_record=conflict_record,
            return_to=return_to,
            back_url=return_to,
            back_label=return_label(return_to) if return_to else "",
        )

    @app.get("/seguimiento", response_class=HTMLResponse)
    def seguimiento(
        request: Request,
        kind: str = "",
        state: str = "",
        employer: str = "",
        role: str = "",
        return_to: str = "",
        ok: str = "",
    ):
        if kind and kind not in ("vinculada", "espontanea"):
            raise HTTPException(400, "Tipo de seguimiento inválido.")
        if state and state not in TRACKING_STATES and state not in _TRACKING_FILTERS:
            raise HTTPException(400, "Estado de seguimiento inválido.")
        draft = _empty_tracking_draft(kind=kind or "espontanea", employer=employer, role=role)
        _, _, default_cv_ref, _ = cv_catalog()
        if default_cv_ref:
            draft["cv"] = default_cv_ref
        clean_return = safe_internal_return(return_to, "")
        return _render_seguimiento_board(
            request,
            kind=kind,
            state=state,
            draft=draft,
            flash_ok="Seguimiento guardado." if ok else "",
            return_to=clean_return,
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
        return_to: str = "",
    ):
        tracked, tracking_error = read_tracking_safe(db_path=tracking_db)
        default_kind = "espontanea" if target_id.startswith("emp-") else "vinculada"
        existing = next((r for r in (tracked or []) if r.get("target_id") == target_id), None)
        record = existing or {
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
        preserve_cv = str((form_data or record).get("cv") or "")
        cv_options, cv_labels, default_cv_ref, cv_error = cv_catalog(
            preserve_ref=str(existing.get("cv") or "") if existing else preserve_cv,
        )
        entries, hist_error = read_history_safe(target_id, db_path=tracking_db)
        default_form = {
            "kind": str(record.get("kind") or default_kind),
            "state": str(record.get("state") or "nueva"),
            "employer": str(record.get("employer") or ""),
            "role": "" if record.get("kind") == "espontanea" else str(record.get("role") or ""),
            "applied_on": str(record.get("applied_on") or ""),
            "channel": str(record.get("channel") or ""),
            "cv": str(record.get("cv") or "") if existing else default_cv_ref,
            "reminder": str(record.get("reminder") or ""),
            "next_action": str(record.get("next_action") or ""),
            "notes": str(record.get("notes") or ""),
            "favorite": bool(record.get("favorite")),
        }
        raw_back = return_to if return_to else request.query_params.get("return_to", "")
        if not raw_back:
            referer = request.headers.get("referer", "")
            if referer:
                ref_parts = urlsplit(referer)
                expected_origin = f"http://127.0.0.1:{port}"
                if f"{ref_parts.scheme}://{ref_parts.netloc}" == expected_origin:
                    ref_rel = urlunsplit(("", "", ref_parts.path, ref_parts.query, ref_parts.fragment))
                    if ref_parts.path in ("/inicio", "/buscar", "/guardadas", "/oportunidades/detalle"):
                        raw_back = ref_rel
        clean_return = safe_internal_return(raw_back, "")
        back_url = clean_return or "/seguimiento"
        back_text = return_label(back_url)
        return view(
            request,
            "seguimiento_detalle.html",
            status_code=status_code,
            active_nav="seguimiento",
            target_id=target_id,
            record=record,
            form_data=form_data or default_form,
            cv_options=cv_options,
            cv_labels=cv_labels,
            entries=entries,
            op_id=new_operation_id(),
            tracking_available=tracked is not None,
            tracking_error=" ".join(filter(None, (tracking_error, hist_error, cv_error))),
            flash_ok=flash_ok,
            flash_err=flash_err,
            conflict_err=conflict_err,
            return_to=clean_return,
            back_url=back_url,
            back_label=back_text,
        )

    @app.get("/seguimiento/detalle", response_class=HTMLResponse)
    def seguimiento_detalle(request: Request, target_id: str = "", return_to: str = "", ok: str = ""):
        if not target_id or len(target_id) > 240:
            raise HTTPException(400, "Identificador de seguimiento inválido.")
        return _render_seguimiento_detail(
            request,
            target_id,
            flash_ok="Cambios guardados." if ok else "",
            return_to=return_to,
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
        if "cv" in payload and payload["cv"]:
            chosen_cv = payload["cv"]
            preserved_cv = str(existing.get("cv") or "") if existing else ""
            if chosen_cv != preserved_cv and is_local_cv(chosen_cv):
                assets, _ = _read_local_catalog(local_catalog)
                if not assets.get(chosen_cv, {}).get("available"):
                    return render_err("El PDF del CV local no está disponible.")
            elif chosen_cv != preserved_cv and chosen_cv not in PROFILES:
                managed_id = _managed_cv_id(chosen_cv)
                if not managed_id or cv_manager is None:
                    return render_err("Perfil de CV inválido.")
                try:
                    managed_rec = cv_manager.get_profile(managed_id)
                except (ManagerError, OSError):
                    return render_err("Perfil de CV inválido.")
                if managed_rec.get("archived"):
                    return render_err("Un CV archivado no se puede elegir para una nueva postulación.")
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
    async def preparar(
        request: Request,
        target_id: str = "",
        role: str = "",
        employer: str = "",
        channel: str = "",
        profile: str = "",
        notice_id: str = "",
        return_to: str = "",
    ):
        tracked, tracking_error = read_tracking_safe(db_path=tracking_db)
        existing = (
            next((r for r in (tracked or []) if r.get("target_id") == target_id), None)
            if target_id
            else None
        )
        opportunity = _preparar_opportunity(
            target_id, cit_path=store.path, tracking_db=tracking_db,
        )
        origins = _persistent_cit_origins(opportunity)
        requested_notice_id = (
            int(notice_id) if notice_id.isascii() and notice_id.isdecimal() and len(notice_id) <= 18 else None
        )
        parsed_notice_id = requested_notice_id
        if not notice_id and len(origins) == 1:
            parsed_notice_id = next(iter(origins))
        cit_link_ok = parsed_notice_id is not None and (
            not target_id or parsed_notice_id in origins
        )
        raw_notice = store.get_notice(parsed_notice_id) if cit_link_ok else None
        cit_notice = (
            review_notice(raw_notice)
            if raw_notice is not None and raw_notice["reason"] != "Publicidad"
            else None
        )
        cit_can_prepare = bool(cit_notice is not None and can_prepare_email(cit_notice))
        raw_profile = profile
        saved_peek = (
            store.preview(parsed_notice_id)
            if cit_can_prepare and cit_notice["status"] == "borrador"
            else None
        )
        saved_peek_stale = bool(
            saved_peek and cit_notice["profile"] and saved_peek["profile"] != cit_notice["profile"]
        )
        if not raw_profile and saved_peek and not saved_peek_stale:
            saved_peek_ref = (saved_peek["cv_ref"] if "cv_ref" in saved_peek.keys() else "") or ""
            raw_profile = saved_peek_ref or saved_peek["profile"]
        if not raw_profile:
            raw_profile = (existing or {}).get("cv") or opportunity.get("profile") or ""
        cv_options, _cv_labels, default_cv_ref, cv_error = cv_catalog(
            preserve_ref=raw_profile if _managed_cv_id(raw_profile) or is_local_cv(raw_profile) else "",
        )
        cv_warning = ""
        selected_profile = ""
        selected_profile_title = ""
        selected_profile_managed = False
        selected_profile_archived = False
        explicit_managed_unavailable = False
        managed_profile_code = ""
        profile_configured = False
        cv_version = None
        selected_render_data: dict | None = None
        candidate_name: str | None = None
        candidate_email: str | None = None

        def _try_select_managed(ref: str) -> bool:
            nonlocal selected_profile, selected_profile_title, selected_profile_managed
            nonlocal selected_profile_archived, managed_profile_code, profile_configured
            nonlocal candidate_name, candidate_email, cv_version, selected_render_data
            managed_id = _managed_cv_id(ref)
            if not managed_id or cv_manager is None:
                return False
            try:
                rec = cv_manager.get_profile(managed_id)
            except (ManagerError, OSError):
                return False
            selected_profile = ref
            selected_profile_managed = True
            profile_configured = True
            if rec.get("archived"):
                selected_profile_archived = True
                selected_profile_title = f"{rec['name']} (archivado)"
                return True
            try:
                render_data = cv_manager.get_render_data(managed_id)
            except (ManagerError, OSError):
                return False
            selected_profile_title = rec["name"]
            selected_render_data = render_data
            cv_version = render_data["version"]
            managed_profile_code = str(render_data["profile"].code)
            candidate_name = render_data["contact"]["nombre"]
            candidate_email = render_data["contact"]["email"]
            return True

        if raw_profile:
            if is_local_cv(raw_profile):
                selected_profile = raw_profile
            elif _managed_cv_id(raw_profile):
                if not _try_select_managed(raw_profile):
                    explicit_managed_unavailable = True
                    cv_warning = "El CV seleccionado no está disponible. Se muestra el CV predeterminado."
            elif raw_profile in PROFILES:
                selected_profile = raw_profile
            elif raw_profile in PROFILE_ALIASES:
                selected_profile = PROFILE_ALIASES[raw_profile]

        if not selected_profile and default_cv_ref:
            if is_local_cv(default_cv_ref):
                selected_profile = default_cv_ref
            else:
                _try_select_managed(default_cv_ref)

        if not selected_profile:
            selected_profile = MANUAL_PROFILE

        selected_local_cv = is_local_cv(selected_profile)
        local_pdf_unavailable = False
        selected_original_pdf = False
        if selected_local_cv:
            assets, _ = _read_local_catalog(local_catalog)
            item = assets.get(selected_profile, {})
            selected_original_pdf = item.get("standalone", False)
            selected_profile_title = item.get("name", "CV local")
            profile_configured = item.get("available", False)
            local_pdf_unavailable = not profile_configured
            if local_pdf_unavailable:
                cv_warning = "El PDF de este CV local está ausente o es inaccesible. Elegí otro CV para continuar."
            candidate_name = ""
            candidate_email = ""
        elif not selected_profile_managed:
            selected_profile_title = PROFILES[selected_profile].title
            profile_configured = perfil_configurado(selected_profile)

        # Ensure the currently selected option is always present in the picker.
        if not any(opt["ref"] == selected_profile for opt in cv_options):
            cv_options, _, _, _ = cv_catalog(preserve_ref=selected_profile)

        raw_channel = channel or (str(existing.get("channel") or "") if existing else "")
        active_channel = raw_channel if raw_channel in CHANNEL_OPTIONS else "Correo"
        resolved_role = role or (str(existing.get("role") or "") if existing else "")
        resolved_employer = employer or (str(existing.get("employer") or "") if existing else "")
        draft_subject, draft_body = _local_draft_for_channel(
            active_channel,
            role=resolved_role[:200],
            employer=resolved_employer[:200],
            profile_code=MANUAL_PROFILE if selected_profile_managed or selected_local_cv else selected_profile,
            cv_title=selected_profile_title if selected_profile_managed or selected_local_cv else None,
            candidate_name=candidate_name,
            candidate_email=candidate_email,
        )
        wa_recipient = ""
        if active_channel == "WhatsApp" and cit_notice and cit_notice["whatsapp"]:
            phone = cit_notice["phone"]
            if whatsapp_url(phone, ""):
                wa_recipient = phone
        cit_email_mode = bool(cit_can_prepare and active_channel == "Correo")
        cit_profile = ""
        cit_cv_ref = ""
        cit_profile_mismatch = False
        cit_original_not_local = False
        cit_profile_configured = False
        cit_sender_error = ""
        cit_saved = None
        cit_saved_stale = False
        cit_values: dict[str, str] = {}
        cit_submit_blocked = False
        cit_email_unavailable_reason = ""
        if active_channel == "Correo" and not cit_can_prepare:
            if len(origins) > 1 and not cit_link_ok:
                cit_email_unavailable_reason = "Elegí el aviso CIT que querés usar para preparar el correo."
            elif notice_id and not cit_link_ok:
                cit_email_unavailable_reason = "El aviso elegido no tiene un vínculo único verificado con esta oportunidad."
            elif cit_notice is None and not _cache_cit_origins(opportunity) and "CIT" in opportunity.get("sources", ()):
                cit_email_unavailable_reason = "Actualizá la fuente CIT para recuperar un origen que se pueda vincular."
            elif cit_notice is None:
                cit_email_unavailable_reason = (
                    "El envío SMTP requiere un aviso CIT persistente y vinculado a esta oportunidad."
                )
            elif cit_notice["status"] not in _EDITABLE:
                cit_email_unavailable_reason = {
                    "pendiente": "La postulación está en cola para envío por SMTP.",
                    "enviando": "El despachador está procesando la postulación.",
                    "aceptado": "El servidor SMTP ya aceptó la postulación.",
                    "incierto": "El resultado del envío es incierto. Revisá gestión CIT antes de tomar otra acción.",
                }.get(cit_notice["status"], "Este aviso CIT ya tiene una postulación registrada.")
            elif cit_notice["section"] != "avisos":
                cit_email_unavailable_reason = "Este aviso CIT está en otra sección y no admite envío directo por correo."
            else:
                cit_email_unavailable_reason = (
                    "Este aviso CIT no admite preparación directa por correo. Usá el borrador local o abrí gestión CIT."
                )
        if cit_email_mode:
            if explicit_managed_unavailable:
                cv_warning = (
                    "El CV seleccionado no está disponible. "
                    "Elegí otro CV válido antes de previsualizar o confirmar el correo."
                )
            if cit_notice["profile"]:
                cit_profile = cit_notice["profile"]
            elif selected_profile_managed and managed_profile_code in PROFILES:
                cit_profile = managed_profile_code
            elif selected_profile in PROFILES:
                cit_profile = selected_profile
            else:
                cit_profile = MANUAL_PROFILE
            cit_cv_ref = selected_profile if (selected_profile_managed or selected_local_cv) else ""
            cit_profile_mismatch = bool(
                not selected_profile_managed
                and not selected_local_cv
                and cit_notice["profile"]
                and selected_profile != cit_notice["profile"]
            )
            cit_original_not_local = bool(selected_original_pdf and not _allow_local_original(request, port))
            cit_profile_configured = perfil_configurado(cit_profile)
            sender_name = os.getenv("SENDER_NAME") or CONTACT["nombre"]
            try:
                cit_sender = sender_address(os.getenv("SMTP_USER"))
            except ValueError:
                cit_sender = ""
                cit_sender_error = "Configurá una dirección de correo válida para el remitente."
            cit_saved_stale = saved_peek_stale
            saved_cv_ref = (saved_peek["cv_ref"] if saved_peek and "cv_ref" in saved_peek.keys() else "") or ""
            saved_matches = bool(
                saved_peek
                and not cit_saved_stale
                and saved_peek["profile"] == cit_profile
                and saved_cv_ref == cit_cv_ref
            )
            cit_saved = saved_peek if saved_matches else None
            cit_subj, cit_body = suggested_message(cit_notice, cit_profile, sender_name, cit_sender)
            cit_values = {
                "recipient": cit_notice["email"] if cit_notice["actionable"] else "",
                "subject": cit_subj,
                "body": cit_body,
                "filename": suggested_filename(sender_name),
            }
            if saved_matches:
                cit_values = {key: saved_peek[key] for key in cit_values}
            cit_submit_blocked = bool(
                not _allow_local_original(request, port)
                or not cit_profile_configured
                or cit_sender_error
                or selected_profile_archived
                or local_pdf_unavailable
                or explicit_managed_unavailable
                or cit_profile_mismatch
                or cit_original_not_local
            )
        pdf_url = ""
        pdf_pages: int | None = None
        allow_local = _allow_local_original(request, port)
        pdf_restricted = not allow_local and (
            selected_local_cv or selected_profile_managed or profile_configured
        )
        if not (selected_profile_archived or local_pdf_unavailable or pdf_restricted or explicit_managed_unavailable):
            pdf_url = f"/curriculums/{selected_profile}/pdf"
            if selected_local_cv:
                qparams = {}
                pdf_role = ""
                pdf_employer = ""
                if not selected_original_pdf:
                    pdf_role = ((cit_notice["role"] or resolved_role) if cit_email_mode else resolved_role)[:120]
                    pdf_employer = ((cit_notice["employer"] or resolved_employer) if cit_email_mode else resolved_employer)[:120]
                    qparams = {"puesto": pdf_role, "empresa": pdf_employer}
                pdf_pages, vista = await _load_local_preview_pdf(
                    code=selected_profile,
                    puesto=pdf_role,
                    empresa=pdf_employer,
                    allow_local=allow_local,
                )
                if vista:
                    qparams["vista"] = vista
                if qparams:
                    pdf_url += "?" + urlencode(qparams)
            else:
                if cit_email_mode and cit_notice is not None:
                    pdf_role = (
                        (cit_notice["role"] or "")
                        if (not cit_notice["profile"] or cit_notice["profile"] == cit_profile)
                        else ""
                    )[:120]
                    pdf_employer = (cit_notice["employer"] or resolved_employer)[:120]
                    preview_keywords = (
                        list(keywords_for_profile(cit_notice, selected_render_data["profile"]))
                        if selected_profile_managed and selected_render_data is not None
                        else list(notice_keywords(cit_notice, selected_profile))
                        if selected_profile in PROFILES
                        else []
                    )
                else:
                    pdf_role = resolved_role[:120]
                    pdf_employer = resolved_employer[:120]
                    preview_keywords = []
                qparams = {"puesto": pdf_role, "empresa": pdf_employer}
                vista = ""
                if selected_profile_managed and selected_render_data is not None:
                    pdf_pages, vista = await _compile_preview_pdf(
                        code=selected_profile,
                        puesto=pdf_role,
                        empresa=pdf_employer,
                        render_data=selected_render_data,
                        store_version=selected_render_data["store_version"],
                        filename=_safe_pdf_filename(selected_profile, selected_render_data.get("name", "")),
                        private=True,
                        keywords=preview_keywords,
                    )
                elif selected_profile in PROFILES:
                    pdf_pages, vista = await _compile_preview_pdf(
                        code=selected_profile,
                        puesto=pdf_role,
                        empresa=pdf_employer,
                        perfil_cv=selected_profile,
                        store_version=None,
                        filename=f"{selected_profile}.pdf",
                        private=profile_configured,
                        keywords=preview_keywords,
                    )
                if vista:
                    qparams["vista"] = vista
                pdf_url += "?" + urlencode(qparams)
        clean_return = safe_internal_return(return_to, "")
        back_url = clean_return or "/buscar"
        back_text = return_label(back_url)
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
            selected_profile_title=selected_profile_title,
            selected_profile_managed=selected_profile_managed,
            selected_profile_archived=selected_profile_archived,
            profile_configured=profile_configured,
            local_pdf_unavailable=local_pdf_unavailable,
            selected_local_cv=selected_local_cv,
            selected_original_pdf=selected_original_pdf,
            cv_options=cv_options,
            cv_warning=" ".join(filter(None, (cv_warning, cv_error))),
            notice_id=parsed_notice_id if cit_link_ok and cit_notice is not None else None,
            smtp_notice_choices=tuple(
                (identifier, " · ".join(filter(None, (
                    origin.get("role") or "Puesto por identificar",
                    origin.get("employer"), origin.get("published"), f"Aviso {identifier}",
                ))))
                for identifier, origin in origins.items()
            ) if len(origins) > 1 else (),
            smtp_import_choices=_cache_cit_origins(opportunity) if not origins and active_channel == "Correo" else (),
            smtp_unavailable_reason=cit_email_unavailable_reason or (smtp_issue() if cit_email_mode else ""),
            cit_email_mode=cit_email_mode,
            cit_profile=cit_profile,
            cit_cv_ref=cit_cv_ref,
            cit_profile_mismatch=cit_profile_mismatch,
            cit_managed_unavailable=explicit_managed_unavailable,
            cit_original_not_local=cit_original_not_local,
            cit_profile_configured=cit_profile_configured,
            cit_sender_error=cit_sender_error,
            cit_saved=cit_saved,
            cit_saved_stale=cit_saved_stale,
            cit_values=cit_values,
            cit_submit_blocked=cit_submit_blocked,
            draft_subject=draft_subject,
            draft_body=draft_body,
            wa_recipient=wa_recipient,
            pdf_url=pdf_url,
            pdf_restricted=pdf_restricted,
            pdf_version=cv_version,
            pdf_pages=pdf_pages,
            pdf_kind=("Original" if selected_local_cv else
                      "Versión editada" if selected_profile_managed or profile_configured else "Demostración"),
            tracking_available=tracked is not None,
            tracking_error=tracking_error,
            existing_record=existing,
            existing_version=existing.get("version") if existing else None,
            form_applied_on=str(existing.get("applied_on") or "") if existing else "",
            form_notes=str(existing.get("notes") or "") if existing else "",
            op_id=new_operation_id(),
            return_to=clean_return,
            back_url=back_url,
            back_label=back_text,
        )

    @app.post("/preparar/whatsapp", response_class=HTMLResponse)
    async def prepare_whatsapp(request: Request):
        if not _allow_local_original(request, port):
            raise HTTPException(403, "Abrí T.E.R.O en 127.0.0.1 para preparar WhatsApp.")
        values = await form(request)
        recipient = values.get("recipient", "").strip()
        body = _normalize_multiline(values.get("body", ""))
        link = whatsapp_url(recipient, body)
        error = ""
        if not link:
            error = "Ingresá un número internacional con + y código de país, sin espacios."
        elif not body.strip() or len(body) > 2000 or re.search(r"[\x00-\x09\x0b-\x1f\x7f]", body):
            error = "Escribí un mensaje de hasta 2000 caracteres. Podés usar saltos de línea."
        return view(
            request, "whatsapp_review.html", active_nav="buscar",
            status_code=422 if error else 200, error=error,
            recipient=recipient if not error else "", body=body if not error else "",
            chat_url=link if not error else "",
        )

    @app.post("/preparar/vincular-cit")
    async def prepare_import_cit(request: Request):
        values = await form(request)
        if not _allow_local_original(request, port):
            raise HTTPException(403, "Abrí T.E.R.O en 127.0.0.1 para vincular un aviso.")
        target_id = values.get("target_id", "")
        fingerprint = values.get("fingerprint", "")
        opportunity = await asyncio.to_thread(
            _preparar_opportunity, target_id, cit_path=store.path, tracking_db=tracking_db,
        )
        origins = _persistent_cit_origins(opportunity)
        existing = [identifier for identifier, origin in origins.items() if origin.get("fingerprint") == fingerprint]
        candidates = [origin for origin in _cache_cit_origins(opportunity) if origin["fingerprint"] == fingerprint]
        if len(existing) == 1:
            notice_id = existing[0]
        elif not origins and len(candidates) == 1:
            origin = candidates[0]
            lines = tuple(Line(line.strip()) for line in origin["cit_text"].splitlines() if line.strip())
            notice = extract_notice(lines)
            if not notice.text or notice.reason == "Publicidad":
                raise HTTPException(422, "El aviso en caché no tiene texto apto para vincular.")
            published = datetime.fromisoformat(origin["published"]).replace(tzinfo=_ZONE)
            try:
                notice_id = await asyncio.to_thread(
                    store.import_reviewed_notice, fingerprint, replace(notice, actionable=False), url=origin["url"],
                    published=int(published.timestamp() * 1_000_000),
                )
            except Conflict as exc:
                raise HTTPException(409, str(exc)) from exc
        else:
            raise HTTPException(409, "El origen en caché cambió. Volvé a abrir la oportunidad.")
        params = {key: values[key] for key in ("role", "employer", "profile", "return_to") if values.get(key)}
        params.update(target_id=target_id, notice_id=str(notice_id), channel="Correo")
        return RedirectResponse("/preparar?" + urlencode(params), status_code=303)

    def _render_curriculums(
        request: Request,
        *,
        edit_id: str = "",
        preview_ref: str = "",
        preview_url_override: str | None = None,
        pdf_pages_override: int | None = None,
        contact_form: dict | None = None,
        cv_form: dict | None = None,
        open_editor: bool = False,
        open_contact: bool = False,
        open_import: bool = False,
        import_draft: dict | None = None,
        from_import: bool = False,
        flash_ok: str = "",
        flash_err: str = "",
        conflict_err: str = "",
        status_code: int = 200,
    ):
        catalog_items = [
            {
                "code": code,
                "title": prof.title,
                "configured": perfil_configurado(code),
                "emphasis": list(prof.emphasis),
            }
            for code, prof in PROFILES.items()
        ]
        snapshot, store_error = _read_cv_store_safe(cv_manager)
        managed_active: list[dict] = []
        managed_archived: list[dict] = []
        default_id = None
        store_version = 0
        contact_data = None
        editing_record = None
        if snapshot is not None:
            store_version = snapshot["version"]
            default_id = snapshot.get("default_id")
            contact_data = snapshot.get("contact")
            for rec in snapshot.get("profiles") or []:
                enriched = {
                    **rec,
                    "ref": _managed_cv_ref(rec["id"]),
                    "is_default": rec["id"] == default_id,
                }
                if rec.get("archived"):
                    managed_archived.append(enriched)
                else:
                    managed_active.append(enriched)
                if edit_id and rec["id"] == edit_id and not rec.get("archived"):
                    editing_record = rec

        if cv_form is None:
            cv_form_state = _cv_form_from_record(editing_record)
        else:
            cv_form_state = dict(cv_form)
            if not cv_form_state.get("sections_order"):
                base_sections = list((editing_record.get("profile") or {}).get("sections") or []) if editing_record else []
                cv_form_state["sections_order"] = _ordered_section_keys(base_sections or cv_form_state.get("sections"))
            if cv_form_state.get("photo_meta") is None and editing_record is not None:
                cv_form_state["photo_meta"] = editing_record.get("photo") if isinstance(editing_record.get("photo"), dict) else None
        section_labels = dict(_CV_SECTION_OPTIONS)
        ordered_section_options = [
            (key, section_labels[key])
            for key in _ordered_section_keys(cv_form_state.get("sections_order"))
        ]
        if editing_record is not None or (cv_form is not None and cv_form.get("profile_id")):
            open_editor = True
        editing_ref = _managed_cv_ref(editing_record["id"]) if editing_record is not None else (
            _managed_cv_ref(cv_form_state["profile_id"]) if cv_form_state.get("profile_id") else ""
        )
        editing_version = editing_record["version"] if editing_record is not None else None
        if edit_id and editing_record is None and cv_form is None and not flash_err:
            flash_err = "El CV solicitado no está disponible para edición."

        if contact_form is None:
            contact_form_state = _cv_contact_form(contact_data)
        else:
            contact_form_state = contact_form

        local_assets, local_error = _read_local_catalog(local_catalog)
        associable_profiles = [
            {"ref": rec["ref"], "label": f"{rec['name']} (CV guardado)"}
            for rec in managed_active
        ] + [
            {"ref": code, "label": f"{prof.title} ({code})"}
            for code, prof in PROFILES.items()
        ]
        associable_labels = {entry["ref"]: entry["label"] for entry in associable_profiles}
        enriched_local_assets = []
        for item in local_assets.values():
            linked_ref = item.get("linked_profile_ref", "")
            enriched = dict(item)
            if linked_ref:
                enriched["linked_profile_label"] = associable_labels.get(
                    linked_ref, "Perfil asociado no disponible"
                )
            else:
                enriched["linked_profile_label"] = ""
            enriched_local_assets.append(enriched)
        preview_url = ""
        preview_title = ""
        pdf_kind = ""
        pdf_version = None
        if preview_ref:
            managed_id = _managed_cv_id(preview_ref)
            if managed_id and cv_manager is not None and snapshot is not None:
                match = next((r for r in managed_active if r["id"] == managed_id), None)
                if match is not None:
                    preview_url = f"/curriculums/{preview_ref}/pdf"
                    preview_title = match["name"]
                    pdf_kind = "Versión editada"
                    pdf_version = match["version"]
                else:
                    flash_err = flash_err or "El CV seleccionado no está disponible para vista previa."
            elif is_local_cv(preview_ref):
                item = local_assets.get(preview_ref, {})
                if item.get("available"):
                    preview_url = f"/curriculums/{preview_ref}/pdf"
                    preview_title = item["name"]
                    pdf_kind = "Original"
                else:
                    flash_err = flash_err or "El PDF del CV local no está disponible."
            elif preview_ref in PROFILES:
                preview_url = f"/curriculums/{preview_ref}/pdf"
                preview_title = PROFILES[preview_ref].title
                pdf_kind = "Versión editada" if perfil_configurado(preview_ref) else "Demostración"
        allow_local = _allow_local_original(request, port)
        pdf_restricted = bool(preview_url and pdf_kind != "Demostración" and not allow_local)
        if pdf_restricted:
            preview_url = ""
        pdf_pages: int | None = None
        if preview_url:
            if preview_url_override is not None:
                preview_url = preview_url_override
            pdf_pages = pdf_pages_override

        return view(
            request,
            "curriculums.html",
            status_code=status_code,
            active_nav="curriculums",
            items=catalog_items,
            cv_manager_enabled=cv_manager is not None,
            cv_store_error=store_error,
            local_catalog_enabled=local_catalog is not None,
            local_assets=enriched_local_assets,
            local_catalog_error=local_error,
            associable_profiles=associable_profiles,
            store_version=store_version,
            contact_data=contact_data,
            contact_form=contact_form_state,
            open_contact=open_contact or (cv_manager is not None and contact_data is None and not store_error),
            managed_active=managed_active,
            managed_archived=managed_archived,
            default_id=default_id,
            cv_form=cv_form_state,
            is_editing=bool(cv_form_state.get("profile_id")),
            editing_ref=editing_ref,
            editing_version=editing_version,
            live_preview_enabled=bool(allow_local and cv_manager is not None),
            open_editor=open_editor,
            open_import=open_import,
            import_draft=import_draft,
            from_import=from_import or bool(import_draft),
            section_options=ordered_section_options,
            accent_swatches=_CV_ACCENT_SWATCHES,
            default_accent=_CV_DEFAULT_ACCENT,
            draft_photo_meta=(
                {
                    "token": cv_form_state["draft_photo_token"],
                    "ext": dp["ext"],
                    "size": dp["size"],
                    "sha256": dp["sha256"],
                }
                if (dp := _get_draft_photo(str(cv_form_state.get("draft_photo_token") or "")))
                else None
            ),
            preview_ref=preview_ref,
            preview_url=preview_url,
            preview_title=preview_title,
            pdf_kind=pdf_kind,
            pdf_version=pdf_version,
            pdf_pages=pdf_pages,
            pdf_restricted=pdf_restricted,
            flash_ok=flash_ok,
            flash_err=flash_err,
            conflict_err=conflict_err,
        )

    def _parse_expected_version(fields: dict[str, list[str]]) -> int:
        raw = fields.get("expected_version", [""])[0].strip()
        if not raw.isdigit():
            raise ManagerError("La versión del editor es inválida. Recargá Mis CV.")
        return int(raw)

    @app.get("/curriculums", response_class=HTMLResponse)
    async def curriculums(
        request: Request,
        editar: str = "",
        preview: str = "",
        ok: str = "",
    ):
        flash_ok = _CV_OK_MESSAGES.get(ok, "")
        preview_ref = preview.strip()
        preview_url_override: str | None = None
        pdf_pages_override: int | None = None
        if preview_ref:
            allow_local = _allow_local_original(request, port)
            if is_local_cv(preview_ref):
                if allow_local and local_catalog is not None:
                    pdf_pages_override, vista = await _load_local_preview_pdf(
                        code=preview_ref,
                        puesto="",
                        empresa="",
                        allow_local=allow_local,
                    )
                    preview_url_override = (
                        f"/curriculums/{preview_ref}/pdf?" + urlencode({"vista": vista})
                        if vista else f"/curriculums/{preview_ref}/pdf"
                    )
            else:
                managed_id = _managed_cv_id(preview_ref)
                if managed_id is not None and cv_manager is not None and allow_local:
                    try:
                        render_data = await asyncio.to_thread(cv_manager.get_render_data, managed_id)
                    except (ManagerError, OSError):
                        render_data = None
                    if render_data is not None:
                        pdf_pages_override, vista = await _compile_preview_pdf(
                            code=preview_ref,
                            puesto="",
                            empresa="",
                            render_data=render_data,
                            store_version=render_data["store_version"],
                            filename=_safe_pdf_filename(preview_ref, render_data.get("name", "")),
                            private=True,
                        )
                        preview_url_override = (
                            f"/curriculums/{preview_ref}/pdf?" + urlencode({"vista": vista})
                            if vista else f"/curriculums/{preview_ref}/pdf"
                        )
                elif preview_ref in PROFILES and (allow_local or not perfil_configurado(preview_ref)):
                    pdf_pages_override, vista = await _compile_preview_pdf(
                        code=preview_ref,
                        puesto="",
                        empresa="",
                        perfil_cv=preview_ref,
                        store_version=None,
                        filename=f"{preview_ref}.pdf",
                        private=perfil_configurado(preview_ref),
                    )
                    preview_url_override = (
                        f"/curriculums/{preview_ref}/pdf?" + urlencode({"vista": vista})
                        if vista else f"/curriculums/{preview_ref}/pdf"
                    )
        return _render_curriculums(
            request,
            edit_id=editar.strip(),
            preview_ref=preview_ref,
            preview_url_override=preview_url_override,
            pdf_pages_override=pdf_pages_override,
            flash_ok=flash_ok,
            status_code=200,
        )

    @app.post("/curriculums/contacto")
    async def curriculums_save_contact(request: Request):
        fields = await parse_form_urlencoded(
            request, csrf, max_bytes=_MAX_FORM, max_fields=20, token_field="csrf"
        )
        if cv_manager is None:
            return _render_curriculums(
                request,
                flash_err="La gestión privada de CV no está habilitada en esta instancia.",
                status_code=503,
            )
        submitted = {field: fields.get(field, [""])[0].strip() for field in _CV_CONTACT_FIELDS}
        try:
            expected_version = _parse_expected_version(fields)
            await asyncio.to_thread(
                cv_manager.set_shared_contact, submitted, expected_version=expected_version,
            )
        except VersionConflict as exc:
            return _render_curriculums(
                request,
                contact_form=submitted,
                open_contact=True,
                conflict_err=str(exc),
                status_code=409,
            )
        except (ManagerError, OSError) as exc:
            return _render_curriculums(
                request,
                contact_form=submitted,
                open_contact=True,
                flash_err=str(exc) or "No se pudo guardar el contacto compartido.",
                status_code=422,
            )
        return RedirectResponse("/curriculums?ok=contacto", status_code=303)

    @app.post("/curriculums/crear")
    @app.post("/curriculums/editar")
    async def curriculums_save_profile(request: Request):
        is_edit = request.url.path.endswith("/editar")
        fields = await parse_form_urlencoded(
            request, csrf, max_bytes=_MAX_FORM, max_fields=48, token_field="csrf"
        )
        if cv_manager is None:
            return _render_curriculums(
                request,
                flash_err="La gestión privada de CV no está habilitada en esta instancia.",
                status_code=503,
            )
        form_state = _cv_form_from_fields(fields)
        draft_photo_token = str(form_state.get("draft_photo_token") or "")
        draft_photo_removed = bool(form_state.get("draft_photo_removed"))
        draft_photo_entry = None
        if draft_photo_token:
            if not _allow_local_original(request, port):
                return _render_curriculums(
                    request,
                    cv_form=form_state,
                    open_editor=True,
                    flash_err="Abrí T.E.R.O en 127.0.0.1 para guardar un CV con foto privada.",
                    status_code=403,
                )
            draft_photo_entry = _get_draft_photo(draft_photo_token)
            if draft_photo_entry is None:
                form_state["draft_photo_token"] = ""
                return _render_curriculums(
                    request,
                    cv_form=form_state,
                    open_editor=True,
                    flash_err="La foto del borrador venció. Volvé a subirla o continuá sin foto.",
                    status_code=422,
                )
        from_import = not is_edit and fields.get("from_import", [""])[0] == "1"
        confirm_import = fields.get("confirm_import", [""])[0] == "1"
        if not is_edit:
            form_state["profile_id"] = ""
        if from_import:
            if not form_state["independent_contact"]:
                return _render_curriculums(
                    request,
                    cv_form=form_state,
                    open_editor=True,
                    from_import=True,
                    flash_err="Los CV importados se guardan con contacto independiente para no modificar el contacto compartido.",
                    status_code=422,
                )
            if not confirm_import:
                return _render_curriculums(
                    request,
                    cv_form=form_state,
                    open_editor=True,
                    from_import=True,
                    flash_err="Confirmá explícitamente que revisaste los datos extraídos antes de guardar.",
                    status_code=422,
                )
        try:
            expected_version = _parse_expected_version(fields)
            previous_sections = None
            if is_edit:
                existing_rec = await asyncio.to_thread(cv_manager.get_profile, form_state["profile_id"])
                previous_sections = list((existing_rec.get("profile") or {}).get("sections") or [])
            payload = _cv_payload_from_form(form_state, previous_sections=previous_sections)
            if is_edit:
                saved = await asyncio.to_thread(
                    cv_manager.edit_profile,
                    form_state["profile_id"],
                    payload,
                    expected_version=expected_version,
                    name=form_state["name"],
                    independent_contact=form_state["contact"] if form_state["independent_contact"] else None,
                    use_shared_contact=not form_state["independent_contact"],
                )
                if draft_photo_entry is not None:
                    await asyncio.to_thread(
                        cv_manager.set_profile_photo,
                        saved["id"],
                        draft_photo_entry["data"],
                        expected_version=saved["store_version"],
                    )
                    _drop_draft_photo(draft_photo_token)
                elif draft_photo_removed:
                    await asyncio.to_thread(
                        cv_manager.remove_profile_photo,
                        saved["id"],
                        expected_version=saved["store_version"],
                    )
                return RedirectResponse("/curriculums?ok=editado", status_code=303)
            saved = await asyncio.to_thread(
                cv_manager.create_profile,
                form_state["name"],
                payload,
                expected_version=expected_version,
                independent_contact=form_state["contact"] if form_state["independent_contact"] else None,
            )
            if draft_photo_entry is not None:
                await asyncio.to_thread(
                    cv_manager.set_profile_photo,
                    saved["id"],
                    draft_photo_entry["data"],
                    expected_version=saved["store_version"],
                )
                _drop_draft_photo(draft_photo_token)
            return RedirectResponse("/curriculums?ok=creado", status_code=303)
        except VersionConflict as exc:
            return _render_curriculums(
                request,
                cv_form=form_state,
                open_editor=True,
                from_import=from_import,
                conflict_err=str(exc),
                status_code=409,
            )
        except (ManagerError, OSError) as exc:
            return _render_curriculums(
                request,
                cv_form=form_state,
                open_editor=True,
                from_import=from_import,
                flash_err=str(exc) or "No se pudo guardar el CV.",
                status_code=422,
            )

    @app.post("/curriculums/importar")
    async def curriculums_import_cv(request: Request):
        if cv_manager is None:
            return _render_curriculums(
                request,
                flash_err="La gestión privada de CV no está habilitada en esta instancia.",
                open_import=True,
                status_code=503,
            )
        try:
            file_bytes, kind = await _parse_cv_import_multipart(request, csrf)
        except _ImportRequestError as exc:
            if exc.status_code == 403:
                return Response(exc.message, status_code=403, media_type="text/plain")
            return _render_curriculums(
                request,
                flash_err=exc.message,
                open_import=True,
                status_code=exc.status_code,
            )
        try:
            draft = await asyncio.to_thread(import_cv, file_bytes, kind=kind)
        except CVImportError as exc:
            return _render_curriculums(
                request,
                flash_err=str(exc),
                open_import=True,
                status_code=422,
            )
        return _render_curriculums(
            request,
            cv_form=_cv_form_from_import(draft),
            open_editor=True,
            import_draft={
                "kind": kind.upper(),
                "warnings": list(draft.warnings),
                "text": draft.text,
            },
            from_import=True,
            status_code=200,
        )

    @app.post("/curriculums/foto")
    async def curriculums_save_photo(request: Request):
        if not _allow_local_original(request, port):
            return Response("Abrí T.E.R.O en 127.0.0.1 para gestionar la foto privada.", status_code=403, media_type="text/plain")
        if cv_manager is None:
            return _render_curriculums(
                request,
                flash_err="La gestión privada de CV no está habilitada en esta instancia.",
                status_code=503,
            )
        try:
            payload = await _parse_cv_photo_multipart(request, csrf)
        except _ImportRequestError as exc:
            if exc.status_code == 403:
                return Response(exc.message, status_code=403, media_type="text/plain")
            return _render_curriculums(
                request,
                open_editor=True,
                flash_err=exc.message,
                status_code=exc.status_code,
            )
        profile_id = payload["profile_id"]
        if not profile_id:
            return _render_curriculums(
                request,
                open_editor=True,
                flash_err="Guardá primero el CV antes de agregar o quitar una foto.",
                status_code=422,
            )
        raw_ver = payload["expected_version"]
        if not raw_ver.isdigit():
            return _render_curriculums(
                request,
                edit_id=profile_id,
                open_editor=True,
                flash_err="La versión del editor es inválida. Recargá Mis CV.",
                status_code=422,
            )
        expected_version = int(raw_ver)
        try:
            if payload["accion"] == "quitar":
                await asyncio.to_thread(
                    cv_manager.remove_profile_photo, profile_id, expected_version=expected_version,
                )
                return RedirectResponse(f"/curriculums?editar={profile_id}&ok=foto-quitada#editor-cv", status_code=303)
            await asyncio.to_thread(
                cv_manager.set_profile_photo,
                profile_id,
                payload["photo_bytes"],
                expected_version=expected_version,
            )
            return RedirectResponse(f"/curriculums?editar={profile_id}&ok=foto#editor-cv", status_code=303)
        except VersionConflict as exc:
            return _render_curriculums(
                request,
                edit_id=profile_id,
                open_editor=True,
                conflict_err=str(exc),
                status_code=409,
            )
        except (ManagerError, OSError) as exc:
            return _render_curriculums(
                request,
                edit_id=profile_id,
                open_editor=True,
                flash_err=str(exc) or "No se pudo actualizar la foto del CV.",
                status_code=422,
            )

    @app.post("/curriculums/borrador-foto")
    async def curriculums_draft_photo(request: Request):
        if not _allow_local_original(request, port):
            return JSONResponse(
                {"ok": False, "error": "Abrí T.E.R.O en 127.0.0.1 para subir la foto del borrador."},
                status_code=403,
            )
        if cv_manager is None:
            return JSONResponse(
                {"ok": False, "error": "La gestión privada de CV no está habilitada."},
                status_code=503,
            )
        try:
            payload = await _parse_cv_photo_multipart(request, csrf)
        except _ImportRequestError as exc:
            return JSONResponse({"ok": False, "error": exc.message}, status_code=exc.status_code)
        old_token = payload.get("draft_photo_token", "")
        if payload["accion"] == "quitar":
            _drop_draft_photo(old_token)
            return JSONResponse({"ok": True, "token": "", "removed": True})
        try:
            raw_bytes = payload["photo_bytes"]
            ext = await asyncio.to_thread(validate_photo_bytes, raw_bytes)
            framed_bytes, framed_ext = await asyncio.to_thread(
                _apply_photo_framing, raw_bytes, ext, payload.get("encuadre", "original"),
            )
        except _ImportRequestError as exc:
            return JSONResponse({"ok": False, "error": exc.message}, status_code=exc.status_code)
        except (ManagerError, OSError) as exc:
            msg = str(exc) if isinstance(exc, ManagerError) else "No se pudo procesar la foto del borrador."
            return JSONResponse({"ok": False, "error": msg}, status_code=422)
        stored = _store_draft_photo(framed_bytes, framed_ext, replace_token=old_token)
        return JSONResponse({
            "ok": True,
            "token": stored["token"],
            "ext": stored["ext"],
            "size": stored["size"],
            "sha12": stored["sha256"][:12],
            "thumb_url": f"/curriculums/borrador-foto/{stored['token']}",
        })

    @app.get("/curriculums/borrador-foto/{token}")
    async def curriculums_draft_photo_get(request: Request, token: str):
        if not _allow_local_original(request, port):
            raise HTTPException(403, "Abrí T.E.R.O en 127.0.0.1 para ver la foto del borrador.")
        entry = _get_draft_photo(token)
        if entry is None:
            raise HTTPException(404, "La foto del borrador no está disponible o venció.")
        return Response(
            entry["data"],
            media_type=_PHOTO_MIME_BY_EXT.get(entry["ext"], "application/octet-stream"),
            headers={"Cache-Control": "no-store"},
        )

    @app.post("/curriculums/preview")
    async def curriculums_live_preview(request: Request):
        if not _allow_local_original(request, port):
            return JSONResponse({"ok": False, "error": "Abrí T.E.R.O en 127.0.0.1 para previsualizar el borrador."}, status_code=403)
        if cv_manager is None:
            return JSONResponse({"ok": False, "error": "La gestión privada de CV no está habilitada."}, status_code=503)
        fields = await parse_form_urlencoded(
            request, csrf, max_bytes=_MAX_FORM, max_fields=48, token_field="csrf"
        )
        raw_seq = fields.get("preview_seq", [""])[0].strip()
        seq = int(raw_seq) if raw_seq.isdigit() else 0
        form_state = _cv_form_from_fields(fields)
        profile_id = form_state["profile_id"]
        try:
            snapshot = await asyncio.to_thread(cv_manager.snapshot)
            store_version = snapshot["version"]
            previous_sections = None
            profile_version = None
            existing_rec = None
            if profile_id:
                existing_rec = next((r for r in (snapshot.get("profiles") or []) if r["id"] == profile_id), None)
                if existing_rec is not None:
                    previous_sections = list((existing_rec.get("profile") or {}).get("sections") or [])
                    profile_version = existing_rec.get("version")
            draft_payload = _cv_payload_from_form(form_state, previous_sections=previous_sections)
            if not draft_payload.get("title"):
                return JSONResponse(
                    {"ok": False, "error": "Completá el título profesional para actualizar la vista previa.", "seq": seq},
                    status_code=422,
                )
            contact_source = form_state["contact"] if form_state["independent_contact"] else snapshot.get("contact")
            if not isinstance(contact_source, dict):
                return JSONResponse(
                    {"ok": False, "error": "Configurá el contacto compartido o usá un contacto propio para previsualizar.", "seq": seq},
                    status_code=422,
                )
            prepared_contact = {field: str(contact_source.get(field) or "") for field in _CV_CONTACT_FIELDS}
            normalized_contact, catalog, _, _ = validate_candidate_payload({
                "version": 1,
                "contacto": prepared_contact,
                "perfiles": [draft_payload],
            })
            validated_profile = catalog[draft_payload["code"]]
            render_data: dict = {
                "id": profile_id or "draft",
                "name": form_state["name"] or validated_profile.title,
                "version": profile_version,
                "store_version": store_version,
                "contact": normalized_contact,
                "profile": validated_profile,
            }
            draft_photo_token = str(form_state.get("draft_photo_token") or "")
            draft_photo_removed = bool(form_state.get("draft_photo_removed"))
            if validated_profile.show_photo:
                draft_photo = _get_draft_photo(draft_photo_token)
                if draft_photo is not None:
                    render_data["photo"] = (draft_photo["data"], draft_photo["ext"])
                elif existing_rec is not None and not draft_photo_removed:
                    loaded_photo = await asyncio.to_thread(cv_manager.get_profile_photo, existing_rec["id"])
                    if loaded_photo is not None:
                        render_data["photo"] = loaded_photo
            pdf_bytes = await compilar_cv_dinamico(
                "Vista previa",
                [],
                priorizar_requisitos=True,
                render_data=render_data,
            )
        except (ManagerError, ValueError, CVCompilationError, OSError) as exc:
            message = str(exc) if isinstance(exc, (ManagerError, ValueError)) else "No se pudo compilar la vista previa con Typst."
            if isinstance(exc, OSError):
                message = "No se pudo leer los datos locales para la vista previa."
            return JSONResponse({"ok": False, "error": message, "seq": seq}, status_code=422)

        pages = await asyncio.to_thread(pdf_page_count, pdf_bytes)
        token = _store_pdf_preview(
            code="live-draft",
            puesto="",
            empresa="",
            pdf=pdf_bytes,
            filename="vista-previa.pdf",
            store_version=None,
            private=True,
            pages=pages,
        )
        if not token:
            return JSONResponse(
                {"ok": False, "error": "La vista previa supera el límite de memoria permitido.", "seq": seq},
                status_code=422,
            )
        return JSONResponse({
            "ok": True,
            "url": f"/curriculums/preview-pdf/{token}",
            "pages": pages,
            "seq": seq,
            "store_version": store_version,
            "profile_version": profile_version,
        })

    def _live_draft_entry(request: Request, preview_token: str) -> dict:
        if not _allow_local_original(request, port):
            raise HTTPException(403, "Abrí T.E.R.O en 127.0.0.1 para ver esta vista previa privada.")
        entry = _take_pdf_preview(
            preview_token,
            code="live-draft",
            puesto="",
            empresa="",
            current_store_version=None,
            is_loopback=True,
        )
        if entry is None or entry.get("pdf") is None:
            raise HTTPException(409, _STALE_PREVIEW_MSG)
        return entry

    @app.get("/curriculums/preview-pdf/{preview_token}")
    async def curriculums_live_preview_pdf(request: Request, preview_token: str):
        entry = _live_draft_entry(request, preview_token)
        return Response(
            entry["pdf"],
            media_type="application/pdf",
            headers={"Content-Disposition": 'inline; filename="vista-previa.pdf"'},
        )

    @app.get("/curriculums/preview-pdf/{preview_token}/pagina/{page}")
    async def curriculums_live_preview_page(request: Request, preview_token: str, page: int):
        async with _preview_page_slots:
            entry = _live_draft_entry(request, preview_token)
            if not 1 <= page <= (entry["pages"] or 1):
                raise HTTPException(404, "La página no existe.")
            try:
                image = await asyncio.to_thread(pdf_preview_page, entry["pdf"], page)
            except CVImportError:
                raise HTTPException(422, "No se pudo mostrar la página. Podés abrir el PDF.") from None
        return Response(image, media_type="image/png")

    @app.post("/curriculums/duplicar")
    @app.post("/curriculums/archivar")
    @app.post("/curriculums/restaurar")
    @app.post("/curriculums/predeterminado")
    async def curriculums_profile_action(request: Request):
        fields = await parse_form_urlencoded(
            request, csrf, max_bytes=_MAX_FORM, max_fields=12, token_field="csrf"
        )
        if cv_manager is None:
            return _render_curriculums(
                request,
                flash_err="La gestión privada de CV no está habilitada en esta instancia.",
                status_code=503,
            )
        profile_id = fields.get("profile_id", [""])[0].strip()
        action = request.url.path.rsplit("/", 1)[-1]
        actions = {
            "duplicar": (cv_manager.duplicate_profile, "duplicado"),
            "archivar": (cv_manager.archive_profile, "archivado"),
            "restaurar": (cv_manager.restore_profile, "restaurado"),
            "predeterminado": (cv_manager.set_default, "predeterminado"),
        }
        fn, ok_key = actions[action]
        try:
            expected_version = _parse_expected_version(fields)
            await asyncio.to_thread(fn, profile_id, expected_version=expected_version)
        except VersionConflict as exc:
            return _render_curriculums(request, conflict_err=str(exc), status_code=409)
        except (ManagerError, OSError) as exc:
            return _render_curriculums(
                request,
                flash_err=str(exc) or "No se pudo actualizar el CV.",
                status_code=422,
            )
        return RedirectResponse(f"/curriculums?ok={ok_key}", status_code=303)

    @app.post("/curriculums/actualizar-catalogo")
    async def curriculums_refresh_local(request: Request):
        await parse_form_urlencoded(request, csrf, max_bytes=4096, max_fields=2, token_field="csrf")
        if local_catalog is None:
            raise HTTPException(404, "Catálogo local no disponible.")
        try:
            await asyncio.to_thread(local_catalog.refresh)
        except (CatalogError, OSError):
            return _render_curriculums(
                request, flash_err="No se pudo actualizar el inventario privado de CV.", status_code=503,
            )
        return RedirectResponse("/curriculums?ok=catalogo-actualizado#catalogo-local", status_code=303)

    @app.post("/curriculums/vincular")
    async def curriculums_link_local(request: Request):
        fields = await parse_form_urlencoded(
            request, csrf, max_bytes=_MAX_FORM, max_fields=6, token_field="csrf"
        )
        if local_catalog is None:
            raise HTTPException(404, "Catálogo local no disponible.")
        try:
            ref = await asyncio.to_thread(
                local_catalog.link, fields.get("typ", [""])[0], fields.get("pdf", [""])[0],
            )
        except (CatalogError, OSError):
            return _render_curriculums(
                request, flash_err="No se pudo vincular el par. Revisá que ambos archivos estén disponibles dentro del proyecto.",
                status_code=422,
            )
        return RedirectResponse(f"/curriculums?ok=vinculado&preview={ref}", status_code=303)

    @app.post("/curriculums/local-predeterminado")
    async def curriculums_default_local(request: Request):
        fields = await parse_form_urlencoded(
            request, csrf, max_bytes=_MAX_FORM, max_fields=6, token_field="csrf"
        )
        if cv_manager is None or local_catalog is None:
            raise HTTPException(404, "Catálogo local no disponible.")
        ref = fields.get("profile_id", [""])[0]
        items, _ = _read_local_catalog(local_catalog)
        if not items.get(ref, {}).get("available"):
            return _render_curriculums(request, flash_err="El PDF vinculado no está disponible.", status_code=409)
        try:
            version = _parse_expected_version(fields)
            await asyncio.to_thread(cv_manager.set_local_default, ref, expected_version=version)
        except VersionConflict as exc:
            return _render_curriculums(request, conflict_err=str(exc), status_code=409)
        except (ManagerError, OSError):
            return _render_curriculums(request, flash_err="No se pudo guardar la selección.", status_code=422)
        return RedirectResponse("/curriculums?ok=predeterminado", status_code=303)

    @app.post("/curriculums/local-renombrar")
    async def curriculums_rename_local(request: Request):
        fields = await parse_form_urlencoded(
            request, csrf, max_bytes=_MAX_FORM, max_fields=6, token_field="csrf"
        )
        if local_catalog is None:
            raise HTTPException(404, "Catálogo local no disponible.")
        ref = fields.get("profile_id", [""])[0].strip()
        alias = fields.get("alias", [""])[0]
        try:
            await asyncio.to_thread(local_catalog.rename, ref, alias)
        except (CatalogError, OSError) as exc:
            return _render_curriculums(
                request,
                flash_err=str(exc) if isinstance(exc, CatalogError) else "No se pudo renombrar el CV local.",
                status_code=422,
            )
        return RedirectResponse("/curriculums?ok=local-renombrado#catalogo-local", status_code=303)

    @app.post("/curriculums/local-asociar")
    async def curriculums_associate_local(request: Request):
        fields = await parse_form_urlencoded(
            request, csrf, max_bytes=_MAX_FORM, max_fields=6, token_field="csrf"
        )
        if local_catalog is None:
            raise HTTPException(404, "Catálogo local no disponible.")
        ref = fields.get("profile_id", [""])[0].strip()
        linked_ref = fields.get("linked_profile_ref", [""])[0].strip()
        if linked_ref:
            managed_id = _managed_cv_id(linked_ref)
            if managed_id is not None:
                if cv_manager is None:
                    return _render_curriculums(
                        request,
                        flash_err="La gestión privada de CV no está habilitada para asociar ese perfil.",
                        status_code=422,
                    )
                try:
                    target_rec = await asyncio.to_thread(cv_manager.get_profile, managed_id)
                except (ManagerError, OSError):
                    return _render_curriculums(
                        request,
                        flash_err="El perfil seleccionado no existe.",
                        status_code=422,
                    )
                if target_rec.get("archived"):
                    return _render_curriculums(
                        request,
                        flash_err="No se puede asociar a un CV archivado.",
                        status_code=422,
                    )
            elif linked_ref not in PROFILES:
                return _render_curriculums(
                    request,
                    flash_err="El perfil base seleccionado no existe.",
                    status_code=422,
                )
        try:
            await asyncio.to_thread(local_catalog.associate_profile, ref, linked_ref)
        except (CatalogError, OSError) as exc:
            return _render_curriculums(
                request,
                flash_err=str(exc) if isinstance(exc, CatalogError) else "No se pudo actualizar la asociación.",
                status_code=422,
            )
        return RedirectResponse("/curriculums?ok=local-asociado#catalogo-local", status_code=303)

    @app.post("/curriculums/local-copiar-editable")
    async def curriculums_copy_local_editable(request: Request):
        fields = await parse_form_urlencoded(
            request, csrf, max_bytes=_MAX_FORM, max_fields=4, token_field="csrf"
        )
        if not _allow_local_original(request, port):
            return Response(
                "Abrí T.E.R.O en 127.0.0.1 para crear una copia editable desde el original.",
                status_code=403,
                media_type="text/plain",
            )
        if cv_manager is None or local_catalog is None:
            return _render_curriculums(
                request,
                flash_err="Se necesita gestión privada de CV y catálogo local para crear una copia editable.",
                status_code=503,
            )
        ref = fields.get("profile_id", [""])[0].strip()
        assets, _ = _read_local_catalog(local_catalog)
        item = assets.get(ref)
        if not item or not item.get("available"):
            return _render_curriculums(
                request,
                flash_err="El PDF vinculado no está disponible para crear una copia editable.",
                status_code=409,
            )
        try:
            pdf_bytes = await asyncio.to_thread(local_catalog.pdf, ref, allow_original=True)
            draft = await asyncio.to_thread(import_cv, pdf_bytes, kind="pdf")
        except (CatalogError, FileNotFoundError, OSError):
            return _render_curriculums(
                request,
                flash_err="No se pudo leer el PDF original para crear una copia editable.",
                status_code=422,
            )
        except CVImportError as exc:
            return _render_curriculums(
                request,
                flash_err=f"No se pudo extraer texto del PDF original: {exc}",
                status_code=422,
            )
        form_state = _cv_form_from_import(draft)
        if item.get("alias"):
            form_state["name"] = f"{item['alias']} (copia)"[:120]
        linked_ref = item.get("linked_profile_ref", "")
        if linked_ref in PROFILES:
            form_state["code"] = linked_ref
        return _render_curriculums(
            request,
            cv_form=form_state,
            open_editor=True,
            import_draft={
                "kind": "PDF ORIGINAL",
                "warnings": [
                    "Copia borrador en memoria: el archivo original permanece intacto.",
                    *draft.warnings,
                ],
                "text": draft.text,
            },
            from_import=True,
            status_code=200,
        )

    @app.get("/curriculums/{code}/pdf")
    async def curriculum_pdf(
        request: Request,
        code: str,
        puesto: str = "",
        empresa: str = "",
        descargar: bool = False,
        vista: str = "",
    ):
        private_pdf = is_local_cv(code) or _managed_cv_id(code) is not None or (
            code in PROFILES and perfil_configurado(code)
        )
        allow_local = _allow_local_original(request, port)
        if private_pdf and not allow_local:
            raise HTTPException(403, "Abrí T.E.R.O en 127.0.0.1 para ver este PDF privado.")
        if is_local_cv(code):
            if local_catalog is None:
                raise HTTPException(404, "CV local inexistente.")
            allow_original = allow_local
            try:
                pdf = await asyncio.to_thread(local_catalog.pdf, code, allow_original=allow_original)
            except FileNotFoundError:
                raise HTTPException(404, "El PDF vinculado está ausente.") from None
            except (CatalogError, OSError):
                raise HTTPException(422, "El PDF vinculado es inaccesible.") from None
            if vista:
                cached = _take_pdf_preview(
                    vista, code=code, puesto=puesto[:120], empresa=empresa[:120],
                    current_store_version=None, is_loopback=allow_local,
                )
                expected_digest = cached["digest"] if cached is not None else ""
                actual_digest = hashlib.sha256(pdf).hexdigest()
                if not expected_digest or not hmac.compare_digest(expected_digest, actual_digest):
                    if cached is not None:
                        with _pdf_previews_lock:
                            _pdf_previews.pop(vista, None)
                    raise HTTPException(409, _STALE_PREVIEW_MSG)
            disposition = "attachment" if descargar else "inline"
            return Response(
                pdf, media_type="application/pdf",
                headers={"Content-Disposition": f'{disposition}; filename="cv-local.pdf"'},
            )
        managed_id = _managed_cv_id(code)
        if managed_id is not None:
            if cv_manager is None:
                raise HTTPException(404, "Perfil de CV inexistente.")
            try:
                render_data = await asyncio.to_thread(cv_manager.get_render_data, managed_id)
            except ManagerError as exc:
                msg = str(exc)
                status = 409 if "archivado" in msg.lower() else 404
                raise HTTPException(status, msg) from exc
            except OSError as exc:
                raise HTTPException(503, "No se pudo leer el almacenamiento privado de CV.") from exc
            if vista:
                cached = _take_pdf_preview(
                    vista, code=code, puesto=puesto[:120], empresa=empresa[:120],
                    current_store_version=render_data["store_version"], is_loopback=allow_local,
                )
                if cached is None:
                    raise HTTPException(409, _STALE_PREVIEW_MSG)
                pdf = cached["pdf"]
                filename = cached["filename"]
            else:
                try:
                    pdf = await compilar_cv_dinamico(
                        empresa[:120] or "Vista previa",
                        [],
                        puesto_objetivo=puesto[:120],
                        priorizar_requisitos=True,
                        render_data=render_data,
                    )
                except (CVCompilationError, OSError) as exc:
                    raise HTTPException(422, "No se pudo generar el PDF con Typst.") from exc
                filename = _safe_pdf_filename(code, render_data.get("name", ""))
            disposition = "attachment" if descargar else "inline"
            return Response(
                pdf,
                media_type="application/pdf",
                headers={"Content-Disposition": f'{disposition}; filename="{filename}"'},
            )
        if code not in PROFILES:
            raise HTTPException(404, "Perfil de CV inexistente.")
        if vista:
            cached = _take_pdf_preview(
                vista, code=code, puesto=puesto[:120], empresa=empresa[:120],
                current_store_version=None, is_loopback=allow_local,
            )
            if cached is None:
                raise HTTPException(409, _STALE_PREVIEW_MSG)
            pdf = cached["pdf"]
            filename = cached["filename"]
        else:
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
            filename = f"{code}.pdf"
        disposition = "attachment" if descargar else "inline"
        return Response(
            pdf,
            media_type="application/pdf",
            headers={"Content-Disposition": f'{disposition}; filename="{filename}"'},
        )

    @app.get("/fuentes", response_class=HTMLResponse)
    def fuentes(request: Request):
        snapshot = _safe_search_snapshot(section="jobs", sort="date")
        verification, verification_error = verification_status(paths()[2])
        return view(
            request,
            "fuentes.html",
            active_nav="fuentes",
            all_sources=SOURCES,
            public_origins={source: configured_origins(source) for source in ("Web", "ATICMA")},
            periodic_public=os.getenv("JOBBOT_PUBLIC_ORIGINS_PERIODIC") == "1",
            verification=verification,
            verification_error=verification_error,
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
    def detail(request: Request, notice_id: int, perfil: str | None = None, sugerencia: bool = False, return_to: str = ""):
        return render_notice(request, get_notice(notice_id), requested=perfil, regenerate=sugerencia, return_to=return_to)

    @app.post("/avisos/{notice_id}/mover")
    async def move(request: Request, notice_id: int):
        fields = await form(request)
        destination = fields.get("section")
        clean_return = safe_internal_return(fields.get("return_to", ""), "")
        if destination not in (*MOVE_SECTIONS, "automatica"):
            raise HTTPException(400, "Sección de avisos inválida.")
        await asyncio.to_thread(get_notice, notice_id)
        try:
            await asyncio.to_thread(store.move_notice, notice_id, None if destination == "automatica" else destination)
        except Conflict as exc:
            raise HTTPException(409, str(exc)) from exc
        updated = await asyncio.to_thread(get_notice, notice_id)
        if clean_return and urlsplit(clean_return).path in ("/inicio", "/buscar", "/guardadas"):
            return RedirectResponse(clean_return, status_code=303)
        return RedirectResponse(_SECTIONS[updated["section"]][0], status_code=303)

    @app.post("/avisos/{notice_id}/descartar")
    @app.post("/avisos/{notice_id}/restaurar")
    async def change_discarded(request: Request, notice_id: int):
        fields = await form(request)
        notice = await asyncio.to_thread(get_notice, notice_id)
        if notice["section"] == "historial":
            raise HTTPException(409, "La postulación ya figura en el historial.")
        discarded = request.url.path.endswith("/descartar")

        def synchronize():
            committed_decision = None

            def plan_decision():
                nonlocal committed_decision
                records, error = read_discards_safe(db_path=tracking_db)
                if records is None:
                    raise OSError(error)
                decision = _cit_explore_discard(
                    notice, records, cit_path=store.path, tracking_db=tracking_db,
                ) if records else None
                if "retry_version" in fields or "retry_target" in fields:
                    if (
                        decision is None or decision["target_id"] != fields.get("retry_target")
                        or str(decision["version"]) != fields.get("retry_version")
                        or decision["discarded"] != discarded
                    ):
                        raise RuntimeError("La decisión de Explorar cambió.")
                    committed_decision = decision
                elif decision and decision["discarded"] != discarded:
                    operation_id = new_operation_id()

                    def write_decision():
                        nonlocal committed_decision
                        committed_decision = tracking_module().set_discarded(
                            decision["target_id"], discarded, operation_id=operation_id,
                            version=decision["version"], db_path=tracking_db,
                        )

                    return DiscardDecision(
                        tracking_db or paths()[1], decision["target_id"], operation_id, decision["version"],
                        write_decision,
                    )
                return None

            back = f"/avisos/{notice_id}"
            try:
                store.set_discarded(
                    notice_id, discarded, expected_fingerprint=notice["fingerprint"],
                    expected_discarded=bool(notice["discarded"]), synchronize=plan_decision,
                )
            except Conflict as exc:
                return discard_problem(str(exc), 409, back=back)
            except RuntimeError:
                return discard_problem("Explorar cambió mientras tanto. El aviso CIT sigue igual.", 409, back=back)
            except (sqlite3.Error, OSError, ValueError):
                retry_fields = {"csrf": csrf}
                if committed_decision:
                    retry_fields.update(
                        retry_target=committed_decision["target_id"],
                        retry_version=str(committed_decision["version"]),
                    )
                elif "retry_version" in fields:
                    retry_fields.update(retry_target=fields.get("retry_target", ""), retry_version=fields["retry_version"])
                message = (
                    "El cambio se guardó en Explorar. No se pudo confirmar en CIT."
                    if committed_decision else "No se pudo guardar el cambio. El aviso CIT sigue igual."
                )
                return discard_problem(
                    message, 503, action=request.url.path, fields=retry_fields, back=back,
                )
            return None

        error = await asyncio.to_thread(synchronize)
        if error is not None:
            return error
        clean_return = safe_internal_return(fields.get("return_to", ""), "")
        if clean_return and urlsplit(clean_return).path in ("/inicio", "/buscar", "/guardadas"):
            return RedirectResponse(strip_fragment(clean_return) if discarded else clean_return, status_code=303)
        if not discarded:
            return RedirectResponse("/descartados", status_code=303)
        return RedirectResponse(_SECTIONS[notice["section"]][0], status_code=303)

    @app.get("/avisos/{notice_id}/cv")
    async def offline_cv(request: Request, notice_id: int, perfil: str | None = None, descargar: bool = False):
        notice = await asyncio.to_thread(get_notice, notice_id)
        direct = notice["section"] in MOVE_SECTIONS or (notice["section"] == "avisos" and notice["whatsapp"])
        if not notice["source_url"] or not direct:
            raise HTTPException(404, "Este aviso no tiene un CV para entrega directa")
        profile = select_profile(notice, perfil)
        if perfil_configurado(profile) and not _allow_local_original(request, port):
            raise HTTPException(403, "Abrí T.E.R.O en 127.0.0.1 para ver este PDF privado.")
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
        target_id = values.get("target_id", "")
        if target_id and not await asyncio.to_thread(
            _verify_preparar_notice, target_id, notice_id, cit_path=store.path, tracking_db=tracking_db,
        ):
            raise HTTPException(409, "El aviso CIT seleccionado ya no pertenece a esta oportunidad.")
        if not _allow_local_original(request, port):
            raise HTTPException(403, "Abrí T.E.R.O en 127.0.0.1 para preparar un PDF privado.")
        profile = select_profile(notice, values.get("profile"))
        requested_cv_ref = values.get("cv_ref", "").strip()
        allow_original = _allow_local_original(request, port)
        try:
            pdf_bytes, resolved_cv_ref, cv_revision = await _resolve_cv_attachment(
                requested_cv_ref, profile=profile, notice=notice, allow_original=allow_original,
            )
            sender = sender_address(os.getenv("SMTP_USER"))
            draft = await prepare_draft(
                notice, name=os.getenv("SENDER_NAME") or CONTACT["nombre"], sender=sender,
                recipient=values.get("recipient", ""), profile=profile,
                subject=values.get("subject", ""), body=values.get("body", ""), filename=values.get("filename", ""),
                pdf_bytes=pdf_bytes, cv_ref=resolved_cv_ref,
            )
            token = await asyncio.to_thread(
                store.save_draft, notice_id, draft, cv_revision=cv_revision, target_id=target_id,
            )
        except (Conflict, CVCompilationError, ManagerError, CatalogError, OSError, ValueError) as exc:
            if isinstance(exc, (CVCompilationError, OSError)):
                message = (
                    "No se pudo leer el PDF seleccionado."
                    if is_local_cv(requested_cv_ref)
                    else "No se pudo generar el PDF con Typst."
                )
            else:
                message = str(exc)
            return render_notice(
                request, notice, requested=profile, values=values, error=message, status_code=422,
                return_to=safe_internal_return(values.get("return_to", ""), ""),
            )
        destination = f"/avisos/{notice_id}/previa/{token}"
        if clean_return := safe_internal_return(values.get("return_to", ""), ""):
            destination += "?" + urlencode({"return_to": clean_return})
        return RedirectResponse(destination, status_code=303)

    def _validated_draft(request: Request, notice_id: int, token: str):
        if not _allow_local_original(request, port):
            raise HTTPException(403, "Abrí T.E.R.O en 127.0.0.1 para revisar el correo y su PDF privado.")
        draft = store.preview(notice_id, token)
        if draft is None:
            raise HTTPException(409, "La vista previa cambió, venció o ya fue confirmada.")
        notice = get_notice(notice_id)
        if not can_prepare_email(notice):
            raise HTTPException(409, "El aviso ya no admite un borrador por correo.")
        if notice["profile"] and draft["profile"] != notice["profile"]:
            raise HTTPException(409, "Volvé a generar el correo con el perfil detectado para este aviso.")
        ref = draft["cv_ref"]
        profile_version: int | None = None
        try:
            managed_id = _managed_cv_id(ref)
            if managed_id is not None:
                if cv_manager is None:
                    raise ValueError
                render_data = cv_manager.get_render_data(managed_id)
                if render_data["store_version"] != draft["cv_revision"]:
                    raise ValueError
                profile_version = render_data["version"]
            elif is_local_cv(ref):
                if local_catalog is None:
                    raise ValueError
                if local_catalog.pdf(ref, allow_original=_allow_local_original(request, port)) != draft["pdf"]:
                    raise ValueError
        except (ManagerError, CatalogError, OSError, ValueError):
            raise HTTPException(409, "El PDF cambió o dejó de estar disponible. Volvé a preparar el correo.") from None
        if not _verify_preparar_notice(draft["target_id"], notice_id, cit_path=store.path, tracking_db=tracking_db):
            raise HTTPException(409, "El aviso CIT seleccionado ya no pertenece a esta oportunidad.")
        return draft, profile_version

    def get_draft(request: Request, notice_id: int, token: str):
        return _validated_draft(request, notice_id, token)[0]

    @app.get("/avisos/{notice_id}/previa/{token}", response_class=HTMLResponse)
    def preview(request: Request, notice_id: int, token: str, return_to: str = ""):
        notice = get_notice(notice_id)
        clean_return = safe_internal_return(return_to, "")
        notice_url = f"/avisos/{notice_id}"
        if clean_return:
            notice_url += "?" + urlencode({"return_to": clean_return})
        try:
            draft, pdf_version = _validated_draft(request, notice_id, token)
        except HTTPException as exc:
            if exc.status_code != 409:
                raise
            return view(
                request, "preview.html", status_code=409, notice=notice,
                preview_error=exc.detail, notice_url=notice_url, section=notice["section"],
            )
        draft_cv_ref = (draft["cv_ref"] if "cv_ref" in draft.keys() else "") or ""
        return view(
            request, "preview.html", notice=notice, draft=draft,
            draft_cv_ref=draft_cv_ref,
            draft_cv_label=_safe_cv_label(draft_cv_ref) if draft_cv_ref else "",
            pdf_url=f"/avisos/{notice_id}/previa/{token}/cv",
            pdf_kind="Original" if is_local_cv(draft_cv_ref) else "Versión editada",
            pdf_version=pdf_version,
            pdf_pages=pdf_page_count(draft["pdf"]),
            edit_url="/preparar?" + urlencode({
                "target_id": draft["target_id"], "notice_id": notice_id, "channel": "Correo",
                "profile": draft_cv_ref or draft["profile"],
                **({"return_to": clean_return} if clean_return else {}),
            }),
            smtp_unavailable_reason=smtp_issue(),
            section=notice["section"],
        )

    @app.get("/avisos/{notice_id}/previa/{token}/cv")
    def pdf(request: Request, notice_id: int, token: str, descargar: bool = False):
        draft = get_draft(request, notice_id, token)
        disposition = "attachment" if descargar else "inline"
        raw_name = draft["filename"] or ""
        stem = raw_name[:-4] if raw_name.lower().endswith(".pdf") else raw_name
        filename = _safe_pdf_filename(draft["cv_ref"] or draft["profile"], stem)
        return Response(
            draft["pdf"],
            media_type="application/pdf",
            headers={"Content-Disposition": f'{disposition}; filename="{filename}"'},
        )

    @app.post("/avisos/{notice_id}/confirmar")
    async def confirm(request: Request, notice_id: int):
        values = await form(request)
        token = values.get("token", "")
        draft = await asyncio.to_thread(get_draft, request, notice_id, token)
        if issue := smtp_issue():
            raise HTTPException(409, issue)
        if parseaddr(draft["sender"])[1] != sender_address(os.getenv("SMTP_USER")):
            raise HTTPException(409, "Cambió el remitente SMTP. Volvé a preparar el correo.")
        if not perfil_configurado(draft["profile"]) or await asyncio.to_thread(esta_excluido, draft["recipient"]):
            raise HTTPException(409, "Verificá los datos privados del perfil y la lista de destinatarios excluidos.")
        def confirm_reviewed():
            if _managed_cv_id(draft["cv_ref"]) is not None and cv_manager is not None:
                with cv_manager.hold_revision(draft["cv_revision"]):
                    store.confirm(notice_id, token)
            else:
                store.confirm(notice_id, token)

        try:
            await asyncio.to_thread(confirm_reviewed)
        except (Conflict, ManagerError) as exc:
            raise HTTPException(409, str(exc)) from exc
        return RedirectResponse(f"/avisos/{notice_id}", status_code=303)

    return app
