"""Claves de avisos. Ningún dato de contacto sirve de identidad."""

from hashlib import sha256
import json
import re
import unicodedata
from urllib.parse import urlsplit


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
        not left.get(field) or not right.get(field) or fold(left[field]) == fold(right[field])
        for field in ("location", "shift", "modality")
    )


def target_key(item: dict) -> str:
    """Stable, namespaced ID based on observable origin identity."""
    url = item["url"]
    source = item["source"]
    employer, role, reference = identity(item)
    host = (urlsplit(url).hostname or "") if url else ""
    if not role:
        if not employer:
            return ""
        key = ("empresa", employer, item.get("catalog_key") or host or fold(item["location"]))
        prefix = "emp-"
    else:
        prefix = "vac-"
        if source == "CIT" and item.get("fingerprint"):
            key = ("cit", item["fingerprint"], role)
        else:
            dimensions = tuple(fold(item.get(field, "")) for field in ("location", "shift", "modality"))
            if source == "CIT" and item.get("notice_id"):
                # A numeric ID is local to a CIT store and can be reused.
                key = ("cit-legacy", url, item["notice_id"], employer, role, reference, dimensions, item["evidence"])
            elif source != "CIT" and reference and employer and host:
                key = ("referencia", host, employer, role, reference, dimensions)
            elif url:
                key = (source, url, employer, role, reference, dimensions, item["evidence"], item["published"])
            else:
                return ""
    payload = json.dumps(key, ensure_ascii=False, separators=(",", ":")).encode()
    return prefix + sha256(payload).hexdigest()[:32]
