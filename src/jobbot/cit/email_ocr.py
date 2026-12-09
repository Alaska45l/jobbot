"""Patrones para distinguir un correo literal de una posible lectura de la arroba."""

from __future__ import annotations

import re

EMAIL = re.compile(
    r"(?<![\w.@+%-])[\w.!#$%&'*+/=?^{}|~-]+@[\w.-]+\.[a-z]{2,}(?![\w@/-]|\.[\w-])",
    re.IGNORECASE,
)
_LOCAL = r"(?P<local>[a-z0-9][a-z0-9._%+-]{0,63})"
_BOUNDARY = r"(?<![\w@.+%-])"
_DOMAIN = r"(?P<domain>[a-z0-9-]+(?:\s*\.\s*[a-z0-9-]+)*\s*\.\s*[a-z]{2,})"
_PROVIDER = (
    r"(?P<domain>(?:gmail|hotmail|outlook|yahoo|live|icloud|protonmail)\s*[.,]\s*"
    r"(?:com|es|net)(?:\s*\.\s*ar)?)"
)
_END = r"(?![\w@/-]|\.[\w-])"
_FORMATTED = re.compile(
    _BOUNDARY + _LOCAL + r"\s*(?:@|＠|\(\s*arroba\s*\)|\[\s*arroba\s*\])\s*" + _DOMAIN + _END,
    re.IGNORECASE,
)
_DAMAGED = re.compile(
    _BOUNDARY + _LOCAL + r"\s*[gqo0e©®§]\s*" + _PROVIDER + _END, re.IGNORECASE,
)


def damaged_candidates(text: str) -> tuple[str, ...]:
    """Repara separadores frecuentes solo para sugerir una revisión humana."""
    candidates = {}
    for pattern in (_FORMATTED, _DAMAGED):
        for match in pattern.finditer(text):
            domain = re.sub(r"\s+", "", match["domain"]).replace(",", ".")
            email = f"{match['local']}@{domain}"
            candidates[email] = None
    return tuple(candidates)
