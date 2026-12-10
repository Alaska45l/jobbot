"""
scraper/extractor.py — JobBot Company Profile Extractor
Extrae información estructurada del HTML scrapeado de empresas ATICMA:
tecnologías, servicios, vacantes, descripción.

Python: 3.11+
Dependencias: stdlib únicamente (re, logging)
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from collections.abc import Sequence
from typing import Final

from jobbot.cv.routing import normalizar_senal
from jobbot.scoring.vacancies import Vacancy, detect_vacancies, route_vacancies
from jobbot.utils.html import PageText, parse_page

# ---------------------------------------------------------------------------
# Keywords de tecnologías conocidas
# ---------------------------------------------------------------------------

TECH_KEYWORDS: Final[tuple[str, ...]] = (
    # Lenguajes
    "python", "javascript", "typescript", "java", "c#", "c++", "php",
    "ruby", "golang", "rust", "swift", "kotlin", "scala",
    "dart", "elixir", "lua",
    # Frameworks frontend
    "react", "angular", "vue", "svelte", "next.js", "nuxt", "gatsby",
    # Frameworks backend
    "django", "flask", "fastapi", "express", "spring", "laravel",
    "rails", "asp.net", ".net", "node.js", "fiber",
    # Bases de datos
    "postgresql", "mysql", "mongodb", "redis", "sqlite", "oracle",
    "sql server", "elasticsearch", "dynamodb", "firebase",
    # Cloud / DevOps
    "aws", "azure", "gcp", "google cloud", "docker", "kubernetes",
    "terraform", "ansible", "jenkins", "github actions", "ci/cd",
    "cloudflare", "heroku", "digitalocean", "vercel",
    # Mobile
    "android", "ios", "react native", "flutter", "xamarin",
    # Data / IA
    "machine learning", "deep learning", "tensorflow", "pytorch",
    "pandas", "numpy", "scikit-learn", "inteligencia artificial",
    "big data", "data science", "power bi", "tableau",
    # IoT / Hardware
    "iot", "arduino", "raspberry pi", "embedded", "scada", "plc",
    "industria 4.0", "automatización industrial",
    # QA / Testing
    "selenium", "cypress", "jest", "junit", "testing", "qa",
    "quality assurance", "test automation",
    # ERP / Gestión
    "sap", "odoo", "salesforce", "hubspot", "crm", "erp",
    "tango gestión", "tiendanube", "woocommerce", "shopify",
    "mercado libre", "magento", "prestashop",
    # Seguridad
    "ciberseguridad", "pentesting", "owasp", "siem", "firewall",
    "vpn", "ssl", "nist",
    # Diseño / UX
    "ux", "ui", "figma", "adobe", "diseño web",
    # Otros
    "agile", "scrum", "kanban", "devops", "microservicios",
    "api rest", "graphql", "websocket", "git", "linux",
)

# Servicios comunes en empresas tech de MdP
SERVICE_PATTERNS: Final[tuple[str, ...]] = (
    "desarrollo de software", "desarrollo web", "desarrollo mobile",
    "aplicaciones móviles", "aplicaciones web", "consultoría",
    "soporte técnico", "infraestructura", "cloud computing",
    "transformación digital", "analítica de datos", "business intelligence",
    "e-commerce", "comercio electrónico", "tienda online",
    "marketing digital", "seo", "sem", "redes sociales",
    "diseño gráfico", "diseño web", "diseño ux/ui",
    "integraciones", "automatización", "robótica",
    "videojuegos", "realidad virtual", "realidad aumentada",
    "ciberseguridad", "seguridad informática",
    "outsourcing", "staff augmentation", "nearshoring",
    "capacitación", "formación", "educación",
    "biotecnología", "agro tech", "green tech",
    "sistemas de gestión", "erp", "crm",
    "producción audiovisual", "comunicación digital",
    "monitoreo", "alarmas", "seguimiento vehicular",
    "internet de las cosas", "domótica", "smart home",
    "calidad de software", "testing", "qa",
    "impresión 3d", "fabricación digital", "prototipado",
    "laboratorio", "control de calidad", "trazabilidad",
)


def _rules(catalog: tuple[str, ...]):
    alternatives = "|".join(
        re.escape(normalizar_senal(term)) for term in sorted(catalog, key=len, reverse=True)
    )
    return re.compile(rf"(?<![\w+#])(?:{alternatives})(?![\w+#])")


_TECH_RULES = _rules(TECH_KEYWORDS)
_SERVICE_RULES = _rules(SERVICE_PATTERNS)


@dataclass(slots=True)
class CompanyProfile:
    """Evidencia recogida en las páginas de una empresa."""

    technologies: list[str] = field(default_factory=list)
    services: list[str] = field(default_factory=list)
    description: str = ""
    has_openings: bool = False
    job_keywords: list[str] = field(default_factory=list)
    raw_about: str = ""
    job_profile: str | None = None
    job_profiles: tuple[str, ...] = ()
    vacancies: list[Vacancy] = field(default_factory=list)


def _matches(rules: re.Pattern[str], text: str) -> list[str]:
    return list(dict.fromkeys(match[0] for match in rules.finditer(text)))


def extract_tech_keywords(html: str) -> list[str]:
    return _matches(_TECH_RULES, normalizar_senal(parse_page(html).text))


def extract_services(html: str) -> list[str]:
    return _matches(_SERVICE_RULES, normalizar_senal(parse_page(html).text))


def extract_job_openings(html: str) -> tuple[bool, list[str]]:
    vacancies = detect_vacancies(parse_page(html), today=date.today())
    return bool(vacancies), [vacancy.title for vacancy in vacancies]


def extract_company_description(html: str) -> str:
    return parse_page(html).description


def analyze_company_html(
    html: str,
    nombre_empresa: str = "",
    *,
    paginas: Sequence[tuple[str, str]] = (),
    hoy: date | None = None,
    documentos: Sequence[tuple[str, PageText]] = (),
) -> CompanyProfile:
    documents = documentos or [(url, parse_page(content)) for url, content in paginas or [("", html)]]
    today = hoy or date.today()
    vacancies = list(dict.fromkeys(
        vacancy for url, page in documents for vacancy in detect_vacancies(page, url, today=today)
    ))
    description = next((page.description for _, page in documents if page.description), "")
    text = normalizar_senal(" ".join(page.text for _, page in documents))
    return CompanyProfile(
        technologies=_matches(_TECH_RULES, text),
        services=_matches(_SERVICE_RULES, text),
        description=description,
        raw_about=description,
        has_openings=bool(vacancies),
        job_keywords=[vacancy.title for vacancy in vacancies],
        job_profile=route_vacancies(vacancies),
        job_profiles=tuple(sorted({profile for vacancy in vacancies for profile in vacancy.profiles})),
        vacancies=vacancies,
    )
