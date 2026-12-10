"""Puntuación local y explicable para ordenar oportunidades de revisión."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import date
import re
from urllib.parse import unquote, urlsplit

from jobbot.cv.routing import normalizar_senal
from jobbot.scoring.vacancies import careers_signal, detect_vacancies, route_vacancies
from jobbot.utils.html import PageText, parse_page
from jobbot.utils.phone import extraer_numeros_whatsapp


CONTACT_WEIGHTS = {"rrhh_verificado": 35, "rrhh_sin_verificar": 12, "corporativo": 8, "otro": 0}
RUBRO_WEIGHTS = {
    "tech": (
        "desarrollo de software", "ciberseguridad", "programacion", "desarrollo web",
        "saas", "devops", "software", "sistemas", "testing", "qa", "redes",
    ),
    "admin_it": (
        "inmobiliaria", "estudio contable", "estudio juridico", "clinica", "consultorio",
        "sanatorio", "administracion", "gestion documental", "comercio", "hotel", "marketing",
    ),
    "hybrid": (
        "logistica", "distribuidora", "manufactura", "automatizacion", "laboratorio",
        "control de calidad", "biotecnologia", "transporte", "inventario", "industria",
        "departamento de sistemas", "agro", "alimentos", "procesos", "produccion",
    ),
}
_SECTOR_PROFILES = {"tech": "CV_IT_QA", "admin_it": "CV_BackOffice", "hybrid": "CV_Ciencia"}
_SECTOR_RULES = {
    sector: re.compile(r"\b(?:" + "|".join(map(re.escape, terms)) + r")\b")
    for sector, terms in RUBRO_WEIGHTS.items()
}
NEGATIVE_SIGNALS = {"curriculum vitae personal": -20, "este es mi portfolio personal": -20}
_LOCAL = re.compile(r"\b(?:mar del plata|general pueyrredon|b7600[a-z]{0,3})\b")
_ACTIVITY = re.compile(r"\b(?:empresa|servicios|productos|sucursal(?:es)?|fabrica|contacto)\b")
_RRHH = re.compile(
    r"(?:rr[._-]?hh|recursos[._-]?humanos|cv|talento|empleos?|trabajo|recruiting|"
    r"recruitment|hr|seleccion|postulaciones)(?:[._-][\w-]+)?"
)
_EMAIL = re.compile(
    r"(?<![\w.@%+\-])[a-z0-9](?:[a-z0-9._%+\-]{0,62}[a-z0-9%+\-])?"
    r"@(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}(?![\w@%+\-])",
    re.IGNORECASE,
)
_ASSET_SUFFIXES = frozenset({"png", "jpg", "jpeg", "gif", "webp", "svg", "pdf", "woff", "js", "css"})


@dataclass(frozen=True, slots=True)
class ContactoDetectado:
    valor: str
    tipo: str
    prioridad: int
    puntos: int
    fuente_url: str = ""
    confianza: str = "sin_verificar"


@dataclass(slots=True)
class ResultadoScoring:
    perfil_cv: str | None
    score_total: int
    contactos: list[ContactoDetectado] = field(default_factory=list)
    rubro_detectado: str = "desconocido"
    keyword_matches: dict[str, int] = field(default_factory=dict)
    penalty_matches: dict[str, int] = field(default_factory=dict)
    tiene_form_solo: bool = False
    umbral_auto: int = 55
    evidencia: dict = field(default_factory=dict)

    @property
    def apto_envio_auto(self) -> bool:
        """Nombre histórico para el filtro de prioridad; nunca autoriza un envío."""
        return self.score_total >= self.umbral_auto

    @property
    def score_display(self) -> int:
        return self.score_total


def _observed_host(url: str) -> str:
    try:
        parts = urlsplit(url)
        return (parts.hostname or "").removeprefix("www.") if parts.scheme in {"https", "http"} else ""
    except ValueError:
        return ""


def _contacts(page: PageText, url: str, domain: str) -> list[ContactoDetectado]:
    host = _observed_host(url)
    values = [match[0] for block in page.blocks for match in _EMAIL.finditer(block)]
    values.extend(
        unquote(href[7:].split("?", 1)[0]).strip() for href in page.hrefs
        if href.casefold().startswith("mailto:")
    )
    contacts = []
    for candidate in dict.fromkeys(value.strip().lower() for value in values):
        if not _EMAIL.fullmatch(candidate) or ".." in candidate:
            continue
        prefix, email_host = candidate.split("@")
        if email_host.rsplit(".", 1)[-1] in _ASSET_SUFFIXES:
            continue
        employer_page = bool(domain and (host == domain or host.endswith("." + domain)))
        corporate = employer_page and (email_host == domain or email_host.endswith("." + domain))
        hr = bool(_RRHH.fullmatch(prefix))
        if hr:
            kind = "rrhh_verificado" if corporate else "rrhh_sin_verificar"
        else:
            kind = "corporativo" if corporate else "otro"
        contacts.append(ContactoDetectado(
            candidate, "RRHH" if hr else "General", 1 if hr else 2,
            CONTACT_WEIGHTS[kind], url, "verificada" if corporate else "sin_verificar",
        ))
    links = " ".join(href for href in page.hrefs if "whatsapp" in href.casefold() or "wa.me" in href.casefold())
    for number in extraer_numeros_whatsapp(links)[:3]:
        contacts.append(ContactoDetectado(number, "WhatsApp", 3, 0, url))
    return contacts


def analizar_empresa(
    html: str,
    dominio: str = "",
    tiene_ssl: bool = True,
    umbral_auto: int = 55,
    *,
    paginas: Sequence[tuple[str, str]] = (),
    hoy: date | None = None,
    documentos: Sequence[tuple[str, PageText]] = (),
) -> ResultadoScoring:
    domain = dominio.strip().lower().rstrip(".").removeprefix("www.")
    documents = documentos or [(url, parse_page(content)) for url, content in paginas or [("", html)]]
    contacts_by_value: dict[str, ContactoDetectado] = {}
    for url, page in documents:
        for contact in _contacts(page, url, domain):
            previous = contacts_by_value.get(contact.valor)
            if previous is None or previous.puntos < contact.puntos:
                contacts_by_value[contact.valor] = contact
    contacts = sorted(contacts_by_value.values(), key=lambda contact: (-contact.puntos, contact.prioridad, contact.valor))

    local = [url for url, page in documents if _LOCAL.search(normalizar_senal(page.text))]
    today = hoy or date.today()
    vacancies = list(dict.fromkeys(
        vacancy for url, page in documents for vacancy in detect_vacancies(page, url, today=today)
    ))
    careers = [url for url, page in documents if careers_signal(page.text)]
    job_profile = route_vacancies(vacancies)
    text = normalizar_senal(" ".join(f"{page.description} {page.text}" for _, page in documents))
    matches = {sector: len(set(rule.findall(text))) for sector, rule in _SECTOR_RULES.items()}
    best = max(matches.values())
    leaders = [sector for sector, count in matches.items() if count == best and count]
    sector = leaders[0] if len(leaders) == 1 else "desconocido"
    fallback = _SECTOR_PROFILES.get(sector) if best >= 2 and not vacancies else None
    penalties = {term: points for term, points in NEGATIVE_SIGNALS.items() if term in text}
    if not tiene_ssl:
        penalties["http sin tls"] = -5
    dimensions = {
        "calidad_contacto": max((contact.puntos for contact in contacts), default=0),
        "localidad": 15 if local else 0,
        "actividad": 10 if best or (_ACTIVITY.search(text) and len(text) >= 80) else 0,
        "oportunidad": 25 if vacancies else (8 if careers else 0),
        "compatibilidad": 15 if job_profile else (5 if best >= 2 and len(leaders) == 1 and not vacancies else 0),
    }
    evidence = {
        "version": 2,
        "dimensiones": dimensions,
        "fuentes": [url for url, _ in documents if url],
        "localidad_observada": "Mar del Plata / General Pueyrredon" if local else None,
        "fuentes_localidad": [url for url in local if url],
        "fuentes_carreras": [url for url in careers if url],
        "vacantes": [asdict(vacancy) for vacancy in vacancies],
        "perfil_vacante": job_profile,
        "confianza_perfil": "alta" if job_profile else ("sectorial" if fallback else "sin_confirmar"),
    }
    return ResultadoScoring(
        perfil_cv=job_profile or fallback, score_total=sum(dimensions.values()) + sum(penalties.values()),
        contactos=contacts, rubro_detectado=sector, keyword_matches=matches, penalty_matches=penalties,
        tiene_form_solo=any(page.has_form for _, page in documents) and not contacts,
        umbral_auto=umbral_auto, evidencia=evidence,
    )


def scoring_to_dict(resultado: ResultadoScoring) -> dict:
    return {**asdict(resultado), "score_display": resultado.score_display, "apto_envio_auto": resultado.apto_envio_auto}
