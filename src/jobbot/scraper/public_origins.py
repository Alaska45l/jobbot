"""Lista persistente de URLs públicas verificadas para el catálogo personal."""

import json
import os
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from urllib.parse import unquote, urlsplit

from jobbot.utils.domain import extract_domain, normalize_http_url

from .navigation import AccesoDenegado, Navegacion

DIRECTORY_URL = "https://www.aticma.org.ar/socios/"
ENV = "JOBBOT_PUBLIC_ORIGINS_FILE"
MAX_WEB_HOSTS = 12
MAX_BYTES = 32 * 1024


@dataclass(frozen=True)
class Origin:
    source: str
    url: str
    evidence: str
    employer: str
    block: str = ""
    empty_text: str = ""
    verify: bool = False

    @property
    def host(self):
        return extract_domain(self.url)


def _public_url(value):
    url = normalize_http_url(value)
    parts = urlsplit(url)
    if (
        not url.startswith("https://") or not value.startswith("https://")
        or "?" in value or "#" in value
        or any(segment in {".", ".."} for segment in unquote(parts.path).split("/"))
    ):
        raise ValueError("Usá una URL pública HTTPS sin parámetros ni fragmentos.")
    return url


def load_origins():
    filename = os.getenv(ENV)
    if not filename:
        return [], ""
    try:
        with Path(filename).expanduser().open("rb") as handle:
            raw = handle.read(MAX_BYTES + 1)
        if len(raw) > MAX_BYTES:
            raise ValueError
        rows = json.loads(raw)
        if not isinstance(rows, list) or len(rows) > MAX_WEB_HOSTS + 1:
            raise ValueError
        origins = {}
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError
            source = row["source"]
            url = _public_url(row["url"])
            evidence = _public_url(row["evidence"])
            employer = row.get("employer", extract_domain(url))
            block = row.get("blocked", "")
            empty_text = row.get("empty_text", "")
            verify = row.get("verify", False)
            if (
                source not in {"Web", "ATICMA"}
                or (url == DIRECTORY_URL) != (source == "ATICMA")
                or not isinstance(employer, str) or not employer.strip() or len(employer) > 250
                or not isinstance(block, str) or len(block) > 250
                or not isinstance(empty_text, str) or len(empty_text) > 250
                or type(verify) is not bool
                or (not block.strip() and row.get("approved") is not True)
                or (verify and (not block.strip() or row.get("approved") is True))
            ):
                raise ValueError
            host = extract_domain(url)
            origin = Origin(
                source, url, evidence, employer.strip(), block.strip(),
                " ".join(empty_text.split()), verify=verify,
            )
            if host in origins and origins[host] != origin:
                raise ValueError
            origins[host] = origin
        if sum(origin.source == "Web" for origin in origins.values()) > MAX_WEB_HOSTS:
            raise ValueError
        return list(origins.values()), ""
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        return [], "No se pudo leer la lista de orígenes. Revisá el archivo de configuración."


def read_page(origin, stop: Event):
    navigation = Navegacion(extract_domain(origin.url), stop, exact=True)
    try:
        if origin.verify and origin.source == "Web":
            navigation.verify_link(origin.url)
            return "", "", None
        _, html = navigation.page(origin.url)
    except AccesoDenegado as exc:
        # Mensajes de Navegacion son constantes o códigos HTTP.
        return "", str(exc), navigation.retry_until
    except OSError as exc:
        message = str(exc)
        reason = message if message in {"HTTP 429", "HTTP 503"} else "No se pudo conectar al origen."
        return "", reason, navigation.retry_until
    return html, "" if html else "El origen no devolvió una página HTML válida.", None
