"""Composición de postulaciones y transmisión SMTP con resultado explícito."""

from __future__ import annotations

import re
import smtplib
import sqlite3
import ssl
from collections.abc import Mapping
from contextlib import suppress
from email.headerregistry import Address
from email.policy import SMTP
from email.utils import make_msgid, parseaddr
from urllib.parse import quote, urlencode

from jobbot.cit.extract import delivery_address, detect_role, email_suggestion, normalize, normalize_email, read_channels
from jobbot.cit.ocr import Line
from jobbot.cit.store import Draft
from jobbot.cv.builder import compilar_cv_dinamico
from jobbot.cv.profiles import CONTACT, PROFILES
from jobbot.cv.routing import palabras_en
from jobbot.outreach.mailer import ConfigSMTP, construir_mime
from jobbot.outreach.templates import FIRMA_TEMPLATE, variables_email_para_perfil

MANUAL_PROFILE = "CV_Atencion_Cliente"

_KEYWORD_ALIASES = {
    "servicio de mesa": ("atención de mesas", "atención en salón", "servicio de salón"),
    "toma de comandas": ("comandas", "toma de pedidos"),
    "máquina espresso": ("máquina de café", "cafetera espresso", "cafetera express"),
    "texturización de leche": ("latte art", "espumado de leche"),
    "línea de cajas": ("manejo de caja", "caja registradora"),
    "control de stock": ("control de inventario", "manejo de stock"),
    "reposición": ("repositor", "repositora", "reposición de góndolas"),
    "atención al cliente": ("atención al público",),
    "terminales POS": ("posnet", "terminal POS"),
}
_LOCAL_TERMS = {
    "CV_Barista": ("preparación de espresso", "control de insumos", "despacho de café"),
    "CV_Camarera": ("cobro en mesa", "barra", "mostrador"),
    "CV_Caja_Reposicion": ("reposición", "góndolas", "control de pedidos"),
    "CV_Atencion_Cliente": ("mostrador", "cobro", "control de insumos"),
}


def review_notice(row: sqlite3.Row) -> dict:
    """Actualiza la sugerencia de perfil a partir del texto guardado para revisión."""
    notice = dict(row)
    lines = tuple(Line(line) for line in row["text"].splitlines() if line.strip())
    role = detect_role(lines, row["employer"])
    notice.update(role=role.title, profile=role.profile)
    if role.profile and notice["reason"] == "El puesto o perfil requiere revisión":
        notice["reason"] = "Perfil sugerido a partir del texto guardado"
    channels = read_channels(row["text"])
    if row["physical_only"]:
        notice["whatsapp"] = False
        if notice["reason"] == "El destino para enviar el CV no está claro":
            notice["reason"] = "Entrega presencial"
    elif channels.whatsapp:
        notice.update(phone=channels.phone, whatsapp=True)
        if notice["reason"] == "El destino para enviar el CV no está claro":
            notice["reason"] = "Contacto por WhatsApp"
    elif channels.phone:
        notice.update(phone=channels.phone, whatsapp=False)
    if not row["physical_only"] and channels.remote and notice["reason"] == "Entrega presencial":
        notice["reason"] = "Entrega presencial con alternativa remota"
    if not notice["email"] and not notice["email_hint"] and notice["reason"] != "El OCR produjo correos distintos":
        hint, evidence = email_suggestion(lines)
        if hint:
            notice.update(email_hint=hint, evidence=notice["evidence"] or evidence)
    address = channels.address
    if not address and row["address"]:
        address = delivery_address(f"Dirección: {row['address']}")
    notice["delivery_address"] = address
    notice["maps_url"] = google_maps_url(address, row["text"])
    return notice


def notice_keywords(notice: Mapping | sqlite3.Row, profile: str) -> tuple[str, ...]:
    cv = PROFILES[profile]
    confirmed = "\n".join((cv.idiomas, *cv.skills, *(item for entry in cv.experience for item in entry.points)))
    known = palabras_en(confirmed, (*cv.emphasis, *_LOCAL_TERMS.get(profile, ())))
    return tuple(
        phrase for phrase in known
        if palabras_en(notice["text"], (phrase, *_KEYWORD_ALIASES.get(phrase, ())))
    )[:6]


async def compile_application_cv(notice: Mapping | sqlite3.Row, profile: str) -> bytes:
    target = notice["role"] if notice["profile"] == profile else ""
    return await compilar_cv_dinamico(
        notice["employer"], list(notice_keywords(notice, profile)), perfil_cv=profile,
        puesto_objetivo=target, priorizar_requisitos=True,
    )


def suggested_message(notice: Mapping | sqlite3.Row, profile: str, name: str, sender: str) -> tuple[str, str]:
    experience = variables_email_para_perfil(profile, None)["fortaleza_perfil"]
    keywords = notice_keywords(notice, profile)[:2]
    if keywords:
        experience = f"Puedo aportar en {' y '.join(keywords)}."
    role = notice["role"] if notice["profile"] == profile else ""
    subject = notice["subject"] or (f"Postulación - {role}" if role else "Postulación - Bolsa de Trabajo CIT")
    greeting = f"Hola, equipo de {notice['employer']}:" if notice["employer"] else "Hola:"
    opening = (
        f"Me postulo para el puesto de {role}, publicado en la Bolsa de Trabajo CIT."
        if role else "Me interesa la vacante publicada en la Bolsa de Trabajo CIT."
    )
    signature = FIRMA_TEMPLATE.format(nombre_remitente=name, email_remitente=sender)
    body = (
        f"{greeting}\n\n{opening} Vivo en Mar del Plata. {experience}\n\n"
        f"Adjunto mi CV y quedo a disposición para conversar sobre la búsqueda.\n\n{signature}"
    )
    return subject, body


def suggested_whatsapp(notice: Mapping, profile: str, name: str) -> str:
    role = notice["role"] if notice["profile"] == profile else ""
    opening = f"Vi el aviso del CIT para el puesto de {role} y me interesa." if role else "Vi el aviso de trabajo en el CIT y me interesa."
    keywords = notice_keywords(notice, profile)[:2]
    experience = f" Tengo experiencia en {' y '.join(keywords)}." if keywords else ""
    return f"¡Hola! ¿Cómo va? Soy {name}. {opening}{experience}\n\nTe dejo mi CV. ¡Gracias!"


def whatsapp_url(phone: str, body: str) -> str:
    if not re.fullmatch(r"\+[1-9]\d{6,14}", phone):
        return ""
    return f"https://wa.me/{phone[1:]}?{urlencode({'text': body}, quote_via=quote)}"


def google_maps_url(address: str, text: str) -> str:
    if not address:
        return ""
    locality = re.search(r"^\s*(?:localidad|ciudad)\s*:\s*([^\r\n|;]{2,65})$", text, re.IGNORECASE | re.MULTILINE)
    city = locality[1].strip() if locality else "Mar del Plata"
    query = address if normalize(city) in normalize(address) else f"{address}, {city}"
    if "argentina" not in normalize(query):
        query += ", Argentina"
    return f"https://www.google.com/maps/search/?{urlencode({'api': '1', 'query': query})}"


def suggested_filename(name: str) -> str:
    clean = re.sub(r"[^\w -]", "", name).strip().replace(" ", "_")
    return f"CV_{clean}.pdf" if clean else "CV.pdf"


def sender_address(value: str | None) -> str:
    return normalize_email(value or CONTACT["email"])


def _single_line(value: str, label: str, limit: int) -> str:
    if not value.strip() or len(value) > limit or any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ValueError(f"{label} debe tener entre 1 y {limit} caracteres en una sola línea.")
    return value.strip()


async def prepare_draft(
    notice: Mapping | sqlite3.Row, *, name: str, sender: str, recipient: str,
    profile: str, subject: str, body: str, filename: str,
) -> Draft:
    if profile not in PROFILES:
        raise ValueError("Elegí un perfil de CV del catálogo.")
    address = normalize_email(recipient.strip())
    sender = normalize_email(sender)
    header = str(Address(display_name=_single_line(name, "Remitente", 120), addr_spec=sender))
    subject = _single_line(subject, "Asunto", 160)
    filename = _single_line(filename, "Nombre del PDF", 128)
    if not re.fullmatch(r"[\w .()\-]+\.pdf", filename, re.IGNORECASE) or filename.startswith("."):
        raise ValueError("Ingresá un nombre de archivo PDF válido.")
    if not body.strip() or len(body) > 10000 or "\x00" in body:
        raise ValueError("El mensaje debe tener entre 1 y 10.000 caracteres.")
    body = body.replace("\r\n", "\n").replace("\r", "\n")
    target = notice["role"]
    pdf = await compile_application_cv(notice, profile)
    if not pdf.startswith(b"%PDF-") or len(pdf) > 5 * 1024 * 1024:
        raise ValueError("El CV generado debe ser un PDF de hasta 5 MB.")

    # El puesto y el correo son compartibles por empresas. La referencia
    # publicada ayuda a distinguir búsquedas y una ventana limita el bloqueo.
    key = "\x1f".join((normalize(target), address.casefold(), normalize(notice["subject"]))) if target else ""
    return Draft(address, header, profile, subject, body, filename, pdf, make_msgid(domain=sender.split("@")[-1]), key)


def _smtp_result(code: int, stage: str) -> tuple[str, str]:
    outcome = "temporal" if 400 <= code < 500 else "rechazado"
    return outcome, f"SMTP {code} en {stage}"


def send(config: ConfigSMTP, row: sqlite3.Row) -> tuple[str, str]:
    if parseaddr(row["sender"])[1] != normalize_email(config.user):
        return "rechazado", "El remitente del borrador no coincide con SMTP_USER"
    message = construir_mime(
        row["sender"], row["recipient"], row["subject"], row["body"],
        row["pdf"], row["filename"], row["message_id"],
    )
    # Serializar antes de abrir SMTP para limitar las causas de resultado incierto.
    payload = message.as_bytes(policy=SMTP.clone(cte_type="7bit"))
    context = ssl.create_default_context()
    smtp = None
    stage = "conexión"
    try:
        if config.port == 465:
            smtp = smtplib.SMTP_SSL(config.host, config.port, timeout=20, context=context)
        else:
            smtp = smtplib.SMTP(config.host, config.port, timeout=20)
            stage = "TLS"
            smtp.starttls(context=context)
        stage = "autenticación"
        smtp.login(config.user, config.password)
        stage = "remitente"
        code, _ = smtp.mail(config.user)
        if code != 250:
            return _smtp_result(code, stage)
        stage = "destinatario"
        code, _ = smtp.rcpt(row["recipient"])
        if code not in (250, 251):
            return _smtp_result(code, stage)
        stage = "DATA"
        code, _ = smtp.data(payload)
        if code == 250:
            return "aceptado", "El servidor SMTP aceptó el mensaje"
        return _smtp_result(code, stage)
    except smtplib.SMTPResponseException as exc:
        return _smtp_result(exc.smtp_code, stage)
    except (ssl.SSLError, smtplib.SMTPNotSupportedError):
        if stage == "DATA":
            return "incierto", "La conexión TLS falló durante DATA"
        return "rechazado", f"El servidor requiere revisar la configuración de {stage}"
    except (OSError, smtplib.SMTPException):
        if stage == "DATA":
            return "incierto", "La conexión se interrumpió durante DATA"
        return "temporal", f"La conexión se interrumpió durante {stage}"
    finally:
        if smtp is not None:
            # Una desconexión posterior a una respuesta DATA no cambia su resultado.
            with suppress(OSError):
                smtp.close()
