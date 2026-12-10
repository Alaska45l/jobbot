"""Validación de un único destinatario SMTP convencional."""

import re
from email.headerregistry import Address


_DOMAIN_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")
_LOCAL_PART = re.compile(r"[a-zA-Z0-9!#$%&'*+/=?^_`{|}~.-]{1,64}\Z")


def validar_destinatario(value: str) -> str:
    """Rechaza listas, nombres visibles e inyección de cabeceras."""
    if not isinstance(value, str) or any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ValueError("Dirección de correo inválida")
    local, sep, domain = value.strip().rpartition("@")
    if not sep or not _LOCAL_PART.fullmatch(local):
        raise ValueError("Dirección de correo inválida")
    try:
        domain = domain.encode("idna").decode("ascii").lower()
        labels = domain.split(".")
        if len(labels) < 2 or len(domain) > 253 or not all(map(_DOMAIN_LABEL.fullmatch, labels)):
            raise ValueError
        address = Address(addr_spec=f"{local}@{domain}")
    except (UnicodeError, ValueError) as exc:
        raise ValueError("Dirección de correo inválida") from exc
    if len(address.addr_spec) > 254:
        raise ValueError("Dirección de correo inválida")
    return address.addr_spec
