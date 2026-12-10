"""Adaptador de archivos de socios ATICMA al catálogo local."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import unicodedata
from collections.abc import Iterable
from pathlib import Path

from jobbot.aticma.router import route_company_to_cv
from jobbot.db.manager import upsert_empresa_aticma
from jobbot.outreach.addresses import validar_destinatario
from jobbot.utils.domain import extract_domain as website_domain, url_publicada

logger = logging.getLogger("jobbot.aticma")

_MAX_FILE_BYTES = 8 * 1024 * 1024
_JSON_FENCE = re.compile(
    r"^[ \t]*```json[ \t]*\r?\n(.*?)^[ \t]*```[ \t]*\r?$",
    re.MULTILINE | re.DOTALL | re.IGNORECASE,
)
_SHARED_SITES = (
    "facebook.com", "instagram.com", "linkedin.com", "linktr.ee",
    "tiktok.com", "wa.me", "whatsapp.com", "x.com", "youtube.com",
)


def parse_aticma_json(file_path: str | Path | None = None) -> list[object]:
    """Lee JSON directo o el bloque JSON de un directorio Markdown."""
    location = file_path or os.getenv("ATICMA_FILE")
    if not location:
        raise ValueError("Indicá --aticma-file o configurá ATICMA_FILE.")
    path = Path(location).expanduser()
    with path.open("rb") as source:
        data = source.read(_MAX_FILE_BYTES + 1)
    if len(data) > _MAX_FILE_BYTES:
        raise ValueError(f"El archivo ATICMA supera {_MAX_FILE_BYTES // (1024 * 1024)} MiB.")
    try:
        content = data.decode("utf-8-sig")
    except UnicodeError as exc:
        raise ValueError("El archivo ATICMA debe estar codificado en UTF-8.") from exc
    if path.suffix.casefold() in {".md", ".markdown"} or not content.lstrip().startswith(("[", "{")):
        blocks = _JSON_FENCE.findall(content)
        if len(blocks) != 1:
            raise ValueError("El archivo Markdown de ATICMA debe contener un único bloque JSON.")
        content = blocks[0]
    try:
        records = json.loads(content)
    except (json.JSONDecodeError, RecursionError) as exc:
        raise ValueError(f"JSON de ATICMA inválido en {path.name}.") from exc
    if not isinstance(records, list):
        raise ValueError("El directorio ATICMA debe contener un array de empresas.")
    return records


def extract_domain(sitio_web: str | None) -> str | None:
    """Devuelve un dominio propio que pueda identificar a la empresa."""
    domain = website_domain(sitio_web) if sitio_web else ""
    if not domain or any(domain == site or domain.endswith(f".{site}") for site in _SHARED_SITES):
        return None
    return domain


def _synthetic_domains(nombre: str) -> tuple[str, str]:
    folded = unicodedata.normalize("NFKD", nombre).casefold()
    normalized = "".join(char for char in folded if not unicodedata.combining(char))
    tokens = re.findall(r"[^\W_]+", normalized)
    digest = hashlib.sha256(" ".join(tokens).encode("utf-8")).hexdigest()[:32]
    old_slug = unicodedata.normalize("NFKD", nombre).encode("ascii", "ignore").decode("ascii").lower()
    legacy = re.sub(r"[^a-z0-9]", "", old_slug) or "empresa"
    return f"aticma-{digest}.local", f"{legacy}.local"


def _field(record: dict, name: str, limit: int, malformed: list[str]) -> str:
    value = record.get(name)
    if value is None:
        return ""
    if (
        not isinstance(value, str) or len(value) > limit
        or any(not (char.isprintable() or char.isspace()) for char in value)
    ):
        malformed.append(name)
        return ""
    return " ".join(value.split())


def import_aticma_to_db(
    file_path: str | Path | None = None,
    *,
    records: Iterable[object] | None = None,
) -> dict[str, int]:
    """Importa filas válidas sin perder las anteriores ante una fila incompleta."""
    if records is None:
        records = parse_aticma_json(file_path)
    stats = {"imported": 0, "contacts": 0, "skipped": 0, "invalid_fields": 0}
    for position, emp in enumerate(records, start=1):
        malformed: list[str] = []
        record = emp if isinstance(emp, dict) else {}
        nombre = _field(record, "empresa", 250, malformed)
        if not nombre or not any(char.isalnum() for char in nombre):
            logger.warning("ATICMA: fila %d omitida, falta un nombre válido.", position)
            stats["skipped"] += 1
            continue

        descripcion = _field(record, "descripcion", 8000, malformed)
        direccion = _field(record, "direccion", 400, malformed)
        ubicacion = _field(record, "ubicacion", 400, malformed)
        telefono = _field(record, "telefono", 100, malformed)
        raw_email = _field(record, "email", 254, malformed)
        sitio_web = _field(record, "sitio_web", 2048, malformed)
        domain = extract_domain(sitio_web)
        if sitio_web and not domain:
            malformed.append("sitio_web")

        email = None
        if raw_email:
            try:
                email = validar_destinatario(raw_email)
            except ValueError:
                malformed.append("email")
        if malformed:
            logger.warning("ATICMA: fila %d, campos ignorados: %s.", position, ", ".join(malformed))
            stats["invalid_fields"] += len(malformed)

        synthetic, legacy_domain = _synthetic_domains(nombre)
        upsert_empresa_aticma(
            nombre=nombre,
            dominio=domain or synthetic,
            synthetic_domain=synthetic,
            legacy_domain=legacy_domain,
            origen_url=url_publicada(sitio_web) if domain else None,
            descripcion=descripcion,
            direccion=direccion,
            ubicacion=ubicacion,
            telefono=telefono,
            perfil_cv=route_company_to_cv(descripcion, nombre, perfil_por_defecto=None),
            score=0,
            email=email,
        )
        stats["imported"] += 1
        stats["contacts"] += email is not None
    logger.info("Importación ATICMA: %s", stats)
    return stats
