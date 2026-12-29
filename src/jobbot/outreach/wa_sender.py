"""Preparación local de consultas de postulación por WhatsApp."""

from __future__ import annotations

import asyncio
import json
import re
from urllib.parse import quote, urlencode

from jobbot.db.applications import bloqueo_postulacion
from jobbot.db.manager import get_connection
from jobbot.utils.domain import extract_domain

_AR_MOBILE = re.compile(r"\+549[1-9][0-9]{9}\Z")
_INTERNATIONAL_PHONE = re.compile(r"\+[1-9][0-9]{6,14}")


def whatsapp_url(phone: str, body: str) -> str:
    """Construye un enlace a un chat sin abrirlo ni enviar el mensaje."""
    if not _INTERNATIONAL_PHONE.fullmatch(phone):
        return ""
    return f"https://wa.me/{phone[1:]}?{urlencode({'text': body}, quote_via=quote)}"


def _revisiones(limite: int, empresa_id: int | None) -> list[dict]:
    if limite <= 0:
        return []
    revisiones = []
    empresas: set[int] = set()
    with get_connection() as conn:
        rows = conn.execute("""
            SELECT e.id, e.nombre, e.dominio, e.evidencia_scraping, c.email_o_link
            FROM contactos c JOIN empresas e ON e.id = c.empresa_id
            WHERE c.tipo = 'WhatsApp' AND e.estado_scraping = 'ok'
              AND e.evidencia_scraping != '' AND (? IS NULL OR e.id = ?)
            ORDER BY e.score DESC, e.id, c.prioridad, c.email_o_link
        """, (empresa_id, empresa_id))
        for row in rows:
            number = row["email_o_link"]
            if row["id"] in empresas or not _AR_MOBILE.fullmatch(number):
                continue
            try:
                evidence = json.loads(row["evidencia_scraping"])
            except (ValueError, TypeError):
                continue
            contacts = evidence.get("contactos") if isinstance(evidence, dict) else None
            if not isinstance(contacts, list):
                continue
            source = next((
                contact["fuente_url"] for contact in contacts
                if isinstance(contact, dict) and contact.get("tipo") == "WhatsApp"
                and contact.get("valor") == number and isinstance(contact.get("fuente_url"), str)
                and extract_domain(contact["fuente_url"]) == row["dominio"]
            ), "")
            if not source or bloqueo_postulacion(row["id"], number, conn=conn):
                continue
            company = " ".join(row["nombre"].split())[:120]
            message = f"Hola, equipo de {company}. ¿Por qué canal reciben postulaciones laborales? Muchas gracias."
            url = whatsapp_url(number, message)
            revisiones.append({"empresa_id": row["id"], "nombre": company, "url": url, "fuente_url": source})
            empresas.add(row["id"])
            if len(revisiones) == limite:
                break
    return revisiones


async def procesar_envios_wa(
    limite: int = 20, dry_run: bool = False, *, empresa_id: int | None = None,
) -> dict:
    """Devuelve enlaces para revisión humana. El usuario decide si abre el chat."""
    revisiones = await asyncio.to_thread(_revisiones, limite, empresa_id)
    return {"procesados": len(revisiones), "preparados": len(revisiones), "errores": 0, "revisiones": revisiones}
