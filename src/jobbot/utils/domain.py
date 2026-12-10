"""Normalización común de URLs web y de la identidad de empresa."""

from __future__ import annotations

import ipaddress
import re
from urllib.parse import quote, urlsplit, urlunsplit

_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_MAX_URL_LENGTH = 2048


def normalize_http_url(value: str) -> str:
    """Devuelve una URL HTTP(S) apta para validar y consultar, o cadena vacía."""
    if not isinstance(value, str):
        return ""
    value = value.strip()
    if not value or len(value) > _MAX_URL_LENGTH:
        return ""
    if "\\" in value or any(char.isspace() or ord(char) < 32 for char in value):
        return ""
    if value.startswith("//"):
        value = f"https:{value}"
    elif "://" not in value:
        value = f"https://{value}"
    try:
        parts = urlsplit(value)
        scheme = parts.scheme
        host = (parts.hostname or "").rstrip(".").encode("idna").decode("ascii").lower()
        port = parts.port
    except (UnicodeError, ValueError):
        return ""
    if scheme not in {"http", "https"} or parts.username is not None:
        return ""
    if port not in (None, 443 if scheme == "https" else 80):
        return ""
    if len(host) > 253 or "." not in host or host.endswith((".local", ".localhost", ".internal")):
        return ""
    if not all(_LABEL.fullmatch(label) for label in host.split(".")):
        return ""
    try:
        ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        return ""
    path = quote(parts.path or "/", safe="/%:@!$&'()*+,;=-._~")
    query = quote(parts.query, safe="/%?:@!$&'()*+,;=-._~")
    url = urlunsplit((scheme, host, path, query, ""))
    return url if len(url) <= _MAX_URL_LENGTH else ""


def extract_domain(url: str) -> str:
    """Normaliza el host y colapsa el alias convencional www."""
    host = urlsplit(normalize_http_url(url)).netloc
    return host.removeprefix("www.")


def url_publicada(url: str) -> str:
    """Elimina parámetros y fragmentos de una URL para conservar su procedencia."""
    normalizada = normalize_http_url(url)
    parts = urlsplit(normalizada)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
