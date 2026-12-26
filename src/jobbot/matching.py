"""Claves de avisos. Ningún dato de contacto sirve de identidad."""

import re
import unicodedata


def fold(value: str) -> str:
    decomposed = unicodedata.normalize("NFD", value.casefold())
    return " ".join(
        "".join(c for c in decomposed if not unicodedata.combining(c)).split()
    )


def role_key(value: str) -> str:
    value = fold(value)
    return re.sub(r"\b(cajer[oa]s?|cajas?)\b", "caja", value)


def reference_key(value: str) -> str:
    # Keep punctuation and leading zeroes significant. Only ignore spacing
    # around internal hyphens, without rewriting the source evidence.
    value = re.sub(r"(?<=\w)\s*-\s*(?=\w)", "-", value)
    return (
        "" if value in ("s/n", "n/a", "sin referencia", "sin informar", "-") else value
    )


def employer_key(value: str) -> str:
    return (
        ""
        if value in ("empresa", "confidencial", "sin informar", "n/a", "-")
        else value
    )


def identity(item: dict) -> tuple[str, str, str]:
    return (
        employer_key(fold(item["employer"])),
        role_key(item["role"]),
        reference_key(fold(item["reference"])),
    )


def matches(left: dict, right: dict) -> bool:
    key = identity(left)
    if not all(key) or key != identity(right):
        return False
    return all(
        not left[field] or not right[field] or fold(left[field]) == fold(right[field])
        for field in ("location", "shift")
    )
