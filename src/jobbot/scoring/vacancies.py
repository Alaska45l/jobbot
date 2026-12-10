"""Detect explicit job notices independently of employer and contact signals."""

from dataclasses import dataclass
from datetime import date
import json
import re

from jobbot.cv.routing import coincidencias_puesto, normalizar_senal
from jobbot.utils.html import PageText


_HIRING = re.compile(
    r"\b(?:buscamos|se busca|incorporamos|estamos buscando|vacantes? (?:de|para)|"
    r"we are hiring)\b\s*|\bpuesto\s*:\s*"
)
_TARGET = re.compile(r"^(?:(?:a|un[ao]s?|personal|puesto de)\s+)*(.{2,160})")
_COMMERCIAL = re.compile(
    r"^(?:mejorar|ofrecer|ofertas?|brindar|crear|garantizar|desarrollar|"
    r"soluciones|clientes|proveedores|socios|nuevo hogar|tu opinion)\b"
)
_NEGATED = re.compile(r"(?:\bno|\bnunca)(?:\s+\w+){0,2}\s*$")
_EXPIRED = re.compile(r"\b(?:postulaciones cerradas|vacante cubierta|busqueda cerrada|puesto cubierto)\b")
_SPLIT = re.compile(r"[.!?;\n]+")
_CAREERS = re.compile(
    r"\b(?:trabaja con nosotros|sumate a (?:nuestro|el) equipo|envia(?:nos)? tu cv|"
    r"bolsa de (?:empleo|trabajo)|join our team|careers)\b"
)


@dataclass(frozen=True, slots=True)
class Vacancy:
    title: str
    profiles: tuple[str, ...]
    source_url: str
    evidence: str


def careers_signal(text: str) -> bool:
    return bool(_CAREERS.search(normalizar_senal(text)))


def _postings(raw: str):
    try:
        root = json.loads(raw)
    except (ValueError, RecursionError):
        return
    pending = [root]
    while pending:
        value = pending.pop()
        if isinstance(value, list):
            pending.extend(reversed(value))
        elif isinstance(value, dict):
            types = value.get("@type")
            if types == "JobPosting" or isinstance(types, list) and "JobPosting" in types:
                yield value
            if "@graph" in value:
                pending.append(value["@graph"])


def _current(posting: dict, today: date) -> bool:
    try:
        start = posting.get("datePosted")
        end = posting.get("validThrough")
        return (
            (start is None or date.fromisoformat(start[:10]) <= today)
            and (end is None or date.fromisoformat(end[:10]) >= today)
        )
    except (ValueError, TypeError):
        return False


def detect_vacancies(page: PageText, source_url: str = "", *, today: date) -> list[Vacancy]:
    context = page.text
    results: dict[str, Vacancy] = {}
    expired_titles: set[str] = set()
    normalized_context = normalizar_senal(context)
    for raw in page.json_ld:
        for posting in _postings(raw):
            title = posting.get("title")
            if not isinstance(title, str) or not title.strip():
                continue
            title = " ".join(title.split())[:160]
            normalized = normalizar_senal(title)
            if _current(posting, today) and normalized in normalized_context:
                profiles = tuple(sorted(coincidencias_puesto(title, context)))
                results[normalized] = Vacancy(title, profiles, source_url, "JobPosting")
            elif not _current(posting, today):
                expired_titles.add(normalized)

    for block in page.blocks:
        for sentence in _SPLIT.split(block):
            normalized = normalizar_senal(sentence)
            if _EXPIRED.search(normalized):
                continue
            for match in _HIRING.finditer(normalized):
                if _NEGATED.search(normalized[:match.start()]):
                    continue
                target = _TARGET.match(normalized[match.end():].lstrip(" :,–-"))
                if not target or _COMMERCIAL.match(target[1]):
                    continue
                title = target[1].strip(" ,:–-")
                if not title or any(title == expired or title.startswith(expired + " ") for expired in expired_titles):
                    continue
                profiles = tuple(sorted(coincidencias_puesto(title, context)))
                results.setdefault(title, Vacancy(title, profiles, source_url, "aviso textual"))
    return list(results.values())


def route_vacancies(vacancies: list[Vacancy]) -> str | None:
    profiles = {profile for vacancy in vacancies for profile in vacancy.profiles}
    return next(iter(profiles)) if len(profiles) == 1 and all(v.profiles for v in vacancies) else None
