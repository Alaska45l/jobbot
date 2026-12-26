"""Revisión individual de postulaciones y envío del mensaje aprobado."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import sqlite3
from dataclasses import dataclass, field
from email.headerregistry import Address
from email.message import EmailMessage
from email.policy import SMTP
from email.utils import formatdate, make_msgid
from hashlib import sha256
from pathlib import Path
from stat import S_ISREG
from tempfile import NamedTemporaryFile
from typing import TypedDict

from jobbot.cv import profiles as cv_profiles
from jobbot.cv.builder import CVCompilationError, compilar_cv_dinamico
from jobbot.db.applications import (
    RevisionInvalida, bloqueo_postulacion, exclusion, finalizar_revision,
    guardar_revision, reclamar_revision,
)
from jobbot.db.manager import get_asuntos_usados_by_empresa, get_connection
from jobbot.outreach.addresses import validar_destinatario
from jobbot.outreach.templates import asuntos_para_perfil, detalle_para_correo
from jobbot.outreach.transport import enviar_smtp
from jobbot.utils.domain import extract_domain

logger = logging.getLogger("jobbot.mailer")


@dataclass(frozen=True, slots=True)
class ConfigSMTP:
    host: str
    port: int
    user: str
    password: str = field(repr=False)
    sender_name: str
    github_user: str

    @classmethod
    def from_env(cls) -> ConfigSMTP:
        required = ("SMTP_HOST", "SMTP_USER", "SMTP_PASS")
        missing = [name for name in required if not os.getenv(name)]
        if missing:
            raise ValueError(f"Configurá las variables SMTP faltantes ({', '.join(missing)}).")
        try:
            port = int(os.getenv("SMTP_PORT", "587"))
        except ValueError as exc:
            raise ValueError("SMTP_PORT debe ser un puerto numérico.") from exc
        if not 1 <= port <= 65_535:
            raise ValueError("SMTP_PORT debe estar entre 1 y 65535.")
        return cls(
            os.environ["SMTP_HOST"], port, validar_destinatario(os.environ["SMTP_USER"]),
            os.environ["SMTP_PASS"], _nombre_remitente(), os.getenv("GITHUB_USER", ""),
        )


def _nombre_remitente() -> str:
    return os.getenv("SENDER_NAME") or cv_profiles.CONTACT["nombre"]


def _configuracion_revision(*, dry_run: bool) -> ConfigSMTP:
    sender = "preview@jobbot.invalid" if dry_run else os.getenv("SMTP_USER") or cv_profiles.CONTACT["email"]
    return ConfigSMTP("", 0, validar_destinatario(sender), "", _nombre_remitente(), os.getenv("GITHUB_USER", ""))


def excluir_destinatario(email: str) -> None:
    exclusion(validar_destinatario(email), True)


def reincorporar_destinatario(email: str) -> None:
    exclusion(validar_destinatario(email), False)


def construir_mime(
    remitente: str, destinatario: str, asunto: str, cuerpo: str,
    pdf: bytes, filename: str, message_id: str, *, created: int | None = None,
) -> EmailMessage:
    msg = EmailMessage()
    msg["From"] = remitente
    msg["To"] = destinatario
    msg["Subject"] = asunto
    msg["Date"] = formatdate(timeval=created, usegmt=True)
    msg["Message-ID"] = message_id
    msg.set_content(cuerpo, charset="utf-8")
    msg.add_attachment(pdf, maintype="application", subtype="pdf", filename=filename)
    msg.set_boundary("jobbot_" + sha256(message_id.encode()).hexdigest()[:48])
    return msg


async def _construir_email(
    config: ConfigSMTP, destinatario: str, nombre_empresa: str, perfil_cv: str,
    rubro: str | None, asuntos_usados: set[str],
) -> tuple[EmailMessage, str]:
    """Compone la candidatura con los datos del perfil seleccionado."""
    empresa = " ".join(nombre_empresa.split())[:120]
    perfil = cv_profiles.get_profile(perfil_cv)
    opciones = [template.format(nombre_empresa=empresa) for template in asuntos_para_perfil(perfil_cv)]
    asunto = next((value for value in opciones if value not in asuntos_usados), opciones[0])
    cuerpo = "\n\n".join(filter(None, (
        f"Hola, equipo de {empresa},",
        f"Soy {config.sender_name} y quisiera presentarles mi CV para oportunidades de {perfil.title.lower()}.",
        detalle_para_correo(perfil.summary) if cv_profiles.perfil_configurado(perfil.code) else "",
        "Les adjunto mi CV. Quedo a disposición para conversar. Gracias por su tiempo.",
        f"{config.sender_name}\n{config.user}",
    )))
    if perfil.show_portfolio and cv_profiles.CONTACT.get("portfolio"):
        cuerpo += f"\nWeb: https://{cv_profiles.CONTACT['portfolio']}"
    keywords = [rubro] if rubro else []
    pdf = await compilar_cv_dinamico(empresa, keywords, perfil_cv=perfil_cv)
    if not pdf.startswith(b"%PDF-") or len(pdf) > 5 * 1024 * 1024:
        raise ValueError("El CV debe ser un PDF de hasta 5 MB.")
    nombre_limpio = re.sub(r"[^\w -]", "", empresa).strip().replace(" ", "_")
    remitente_limpio = re.sub(r"[^\w -]", "", config.sender_name).strip().replace(" ", "_")
    filename = f"CV_{remitente_limpio}_{nombre_limpio}.pdf"
    sender = Address(display_name=config.sender_name, addr_spec=config.user)
    message_id = make_msgid(domain=sender.domain)
    return construir_mime(str(sender), destinatario, asunto, cuerpo, pdf, filename, message_id), asunto


class Candidata(TypedDict):
    empresa_id: int
    nombre: str
    dominio: str
    perfil: str
    tipo: str
    fuente_url: str
    score: int


class Revision(TypedDict):
    empresa_id: int
    ruta: str
    token: str


class Metricas(TypedDict):
    procesadas: int
    preparadas: int
    aceptadas: int
    omitidas: int
    errores: int
    inciertas: int
    candidatas: list[Candidata]
    revision: Revision | None
    evidencia: dict
    detalle: str


def _candidatas(min_score: int, limite: int, fuente: str | None, empresa_id: int | None) -> list[tuple[Candidata, sqlite3.Row]]:
    candidatas: list[tuple[Candidata, sqlite3.Row]] = []
    if limite <= 0:
        return candidatas
    with get_connection() as conn:
        rows = conn.execute("""
            SELECT e.*, c.id AS contacto_id, c.email_o_link FROM empresas e
            JOIN contactos c ON c.empresa_id = e.id AND c.tipo = 'RRHH'
            WHERE e.score >= ? AND e.estado_scraping = 'ok' AND e.evidencia_scraping != ''
              AND (? IS NULL OR e.fuente = ?)
              AND (? IS NULL OR e.id = ?)
            ORDER BY e.score DESC, e.id, c.prioridad, c.email_o_link, c.id
        """, (min_score, fuente, fuente, empresa_id, empresa_id))
        vistos: set[int] = set()
        for row in rows:
            if row["id"] in vistos or row["perfil_cv"] not in (cv_profiles.PROFILES.keys() | cv_profiles.PROFILE_ALIASES.keys()):
                continue
            if not _perfil_coherente(_evidencia(row), row["perfil_cv"]):
                continue
            try:
                destinatario = validar_destinatario(row["email_o_link"])
                contacto_url = _verificar_contacto(row, destinatario)
            except (ValueError, TypeError):
                continue
            if not contacto_url or bloqueo_postulacion(row["id"], destinatario, conn=conn):
                continue
            candidatas.append(({
                "empresa_id": row["id"], "nombre": row["nombre"], "dominio": row["dominio"],
                "perfil": row["perfil_cv"], "tipo": "RRHH", "fuente_url": contacto_url, "score": row["score"],
            }, row))
            vistos.add(row["id"])
            if len(candidatas) == limite:
                break
    return candidatas


def _evidencia(row: sqlite3.Row) -> dict:
    try:
        data = json.loads(row["evidencia_scraping"])
    except (ValueError, TypeError):
        return {}
    return data if isinstance(data, dict) else {}


def _perfil_coherente(data: dict, perfil: str) -> bool:
    rules = data.get("evidencia", data)
    if not isinstance(rules, dict):
        return False
    if rules.get("vacantes"):
        return rules.get("perfil_vacante") == cv_profiles.PROFILE_ALIASES.get(perfil, perfil)
    return rules.get("confianza_perfil") != "sin_confirmar"


def _detalle_empresa(empresa_id: int, min_score: int, fuente: str | None) -> tuple[dict, str]:
    with get_connection() as conn:
        row = conn.execute("""
            SELECT * FROM empresas WHERE id = ? AND (? IS NULL OR fuente = ?)
        """, (empresa_id, fuente, fuente)).fetchone()
        if row is None:
            return {}, "La empresa no figura en esta fuente."
        data = _evidencia(row)
        if row["estado_scraping"] != "ok":
            return data, "La empresa necesita un análisis web actualizado."
        if row["perfil_cv"] not in (cv_profiles.PROFILES.keys() | cv_profiles.PROFILE_ALIASES.keys()):
            return data, "La evidencia aún no permite elegir un perfil."
        if not _perfil_coherente(data, row["perfil_cv"]):
            return data, "Las vacantes o el rubro observados no permiten confirmar el perfil sugerido."
        if row["score"] < min_score:
            return data, f"El puntaje {row['score']} queda por debajo del mínimo {min_score}."
        for contact in conn.execute("""
            SELECT email_o_link FROM contactos WHERE empresa_id = ? AND tipo = 'RRHH'
            ORDER BY prioridad, email_o_link
        """, (empresa_id,)):
            try:
                address = validar_destinatario(contact[0])
            except ValueError:
                continue
            if _verificar_contacto(row, address):
                return data, bloqueo_postulacion(empresa_id, address, conn=conn)
    return data, "La evidencia actual carece de un correo de RRHH verificado del dominio."


def _verificar_contacto(row: sqlite3.Row, destinatario: str) -> str:
    contacts = _evidencia(row).get("contactos")
    if not isinstance(contacts, list):
        return ""
    dominio = row["dominio"]
    email_host = destinatario.rsplit("@", 1)[1].removeprefix("www.")
    if email_host != dominio and not email_host.endswith("." + dominio):
        return ""
    for contacto in contacts:
        if not isinstance(contacto, dict):
            continue
        url = contacto.get("fuente_url")
        host = extract_domain(url) if isinstance(url, str) else ""
        if (
            str(contacto.get("valor", "")).casefold() == destinatario.casefold()
            and contacto.get("tipo") == "RRHH" and contacto.get("confianza") == "verificada"
            and isinstance(url, str) and (host == dominio or host.endswith("." + dominio))
        ):
            return url
    return ""


def _guardar_revision_local(config: ConfigSMTP, row: sqlite3.Row, msg: EmailMessage, asunto: str) -> Revision:
    payload = msg.as_bytes(policy=SMTP.clone(cte_type="7bit"))
    path = None
    try:
        with NamedTemporaryFile(prefix=f"jobbot-empresa-{row['id']}-", suffix=".eml", delete=False) as out:
            path = Path(out.name)
            out.write(payload)
        token = guardar_revision(
            empresa_id=row["id"], contacto_id=row["contacto_id"], perfil=row["perfil_cv"],
            fecha_scraping=row["fecha_scraping"], destinatario=validar_destinatario(row["email_o_link"]),
            remitente=config.user, asunto=asunto, message_id=str(msg["Message-ID"]), ruta_eml=str(path), eml=payload,
        )
    except BaseException:
        if path is not None:
            path.unlink(missing_ok=True)
        raise
    return {"empresa_id": row["id"], "ruta": str(path), "token": token}


def _despachar_revision(config: ConfigSMTP, empresa_id: int, token: str, fuente: str | None) -> str:
    row = reclamar_revision(empresa_id, token, config.user, fuente)
    if not cv_profiles.perfil_configurado(row["perfil"]) or not _perfil_coherente(_evidencia(row), row["perfil"]):
        detail = "La revisión requiere un perfil privado configurado y compatible con la evidencia actual."
        finalizar_revision(row["id"], "rechazado", detail)
        raise RevisionInvalida(detail)
    path = Path(row["ruta_eml"])
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(descriptor, "rb") as preview:
            info = os.fstat(preview.fileno())
            intact = S_ISREG(info.st_mode) and info.st_size == len(row["eml"]) and preview.read(len(row["eml"]) + 1) == row["eml"]
    except OSError:
        intact = False
    if not intact:
        detail = "El archivo de revisión cambió o ya no está disponible. Prepará una revisión nueva."
        finalizar_revision(row["id"], "rechazado", detail)
        raise RevisionInvalida(detail)
    try:
        outcome, detail = enviar_smtp(config, row["destinatario"], row["eml"])
    except Exception as exc:
        logger.warning("Transporte SMTP interrumpido para empresa %d (%s).", empresa_id, type(exc).__name__)
        outcome, detail = "incierto", "El transporte se interrumpió antes de confirmar el resultado."
    finalizar_revision(row["id"], outcome, detail)
    try:
        # El archivo pertenece a la revisión y la cola conserva sólo sus metadatos.
        path.unlink(missing_ok=True)
    except OSError:
        logger.warning("No se pudo retirar el archivo temporal de la postulación %d.", row["id"])
    logger.info("Postulación %d, resultado %s. %s", row["id"], outcome, detail)
    return outcome


async def procesar_envios_pendientes(
    min_score: int = 55, limite_empresas: int = 50, dry_run: bool = False, *,
    fuente: str | None = None, empresa_id: int | None = None, enviar: bool = False,
    confirmacion: str | None = None,
) -> Metricas:
    """Lista elegibles, prepara una revisión o transmite una confirmación individual."""
    metrics: Metricas = {
        "procesadas": 0, "preparadas": 0, "aceptadas": 0, "omitidas": 0, "errores": 0,
        "inciertas": 0, "candidatas": [], "revision": None, "evidencia": {}, "detalle": "",
    }
    if enviar:
        if dry_run or empresa_id is None or not confirmacion:
            raise RevisionInvalida("El envío requiere una empresa y el código de su revisión previa.")
        if not cv_profiles.CANDIDATE_CONFIGURED:
            raise RevisionInvalida("Configurá un perfil privado para enviar postulaciones.")
        config = ConfigSMTP.from_env()
        # Reclamo, transporte y confirmación quedan en la misma unidad de trabajo.
        # Si termina el proceso, la reserva en SQLite impide un segundo intento.
        outcome = await asyncio.to_thread(_despachar_revision, config, empresa_id, confirmacion, fuente)
        metrics["procesadas"] = 1
        if outcome == "aceptado":
            metrics["aceptadas"] = 1
        elif outcome == "incierto":
            metrics["inciertas"] = 1
        else:
            metrics["errores"] = 1
        return metrics

    try:
        candidates = await asyncio.to_thread(_candidatas, min_score, limite_empresas, fuente, empresa_id)
    except sqlite3.Error:
        logger.error("No se pudo consultar la base de postulaciones.")
        raise
    metrics["candidatas"] = [candidate for candidate, _ in candidates]
    metrics["procesadas"] = len(candidates)
    if empresa_id is not None:
        if candidates:
            metrics["evidencia"] = _evidencia(candidates[0][1])
        else:
            metrics["evidencia"], metrics["detalle"] = await asyncio.to_thread(
                _detalle_empresa, empresa_id, min_score, fuente,
            )
    if empresa_id is None and not dry_run:
        return metrics
    if empresa_id is not None and not candidates:
        metrics["omitidas"] = 1
        logger.info("Empresa %d sin postulación elegible para revisión.", empresa_id)
    if not candidates:
        return metrics

    config = _configuracion_revision(dry_run=dry_run)
    for _, row in candidates:
        try:
            used = await asyncio.to_thread(get_asuntos_usados_by_empresa, row["id"])
            msg, subject = await _construir_email(
                config, validar_destinatario(row["email_o_link"]), row["nombre"], row["perfil_cv"],
                row["rubro"], used,
            )
            if not dry_run and cv_profiles.perfil_configurado(row["perfil_cv"]):
                metrics["revision"] = await asyncio.to_thread(_guardar_revision_local, config, row, msg, subject)
            elif not dry_run:
                metrics["detalle"] = "Configurá los datos privados de ese perfil para generar una revisión autorizable."
                metrics["omitidas"] += 1
                continue
        except (CVCompilationError, ValueError, OSError) as exc:
            logger.warning("No se pudo preparar la empresa %d (%s).", row["id"], type(exc).__name__)
            metrics["errores"] += 1
        else:
            metrics["preparadas"] += 1
    return metrics
