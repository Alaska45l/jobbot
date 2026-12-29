"""Catálogo de roles y carga de datos del candidato desde un archivo local."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import json
import os
from pathlib import Path
import re
from urllib.parse import urlsplit


@dataclass(frozen=True, slots=True)
class Entry:
    name: str
    period: str = ""
    detail: str = ""
    points: tuple[str, ...] = ()
    url: str = ""


DEFAULT_SECTIONS = ("experience", "education", "projects", "skills", "idiomas")
DEFAULT_PROFILE = "CV_IT_QA"
CARNET_MANIPULACION = "Carnet de Manipulación de Alimentos (PBA)"
REPORTE_RESPONSABLE = "Reporte responsable de un problema de control de accesos."


@dataclass(frozen=True, slots=True)
class CVProfile:
    code: str
    title: str
    summary: str
    accent: str
    experience: tuple[Entry, ...]
    education: tuple[Entry, ...]
    skills: tuple[str, ...] = ()
    idiomas: str = ""
    projects: tuple[Entry, ...] = ()
    sections: tuple[str, ...] = DEFAULT_SECTIONS
    show_portfolio: bool = False
    show_github: bool = False
    show_photo: bool = False
    food_handling: bool = False
    emphasis: tuple[str, ...] = ()


_TITLES = {
    "CV_Camarera": "Camarera de salón",
    "CV_Barista": "Barista",
    "CV_Caja_Reposicion": "Cajera y repositora",
    "CV_Atencion_Cliente": "Atención al cliente y caja",
    "CV_FrontOffice": "Recepción y asistencia administrativa",
    "CV_Recepcion_Sanitaria": "Recepción sanitaria y secretariado médico",
    "CV_Recepcion_Hotelera": "Recepción hotelera",
    "CV_BackOffice": "Back Office y operaciones digitales",
    "CV_Ciencia": "Control de calidad industrial junior",
    "CV_IT_QA": "QA Tester Junior",
    "CV_Soporte_IT": "Soporte IT / Help Desk",
    "CV_FullStack": "Desarrolladora Full Stack Junior",
}

PROFILE_ALIASES = {
    "CV_Tech": "CV_IT_QA",
    "CV_Admin_IT": "CV_BackOffice",
    "CV_Hybrid": "CV_Ciencia",
    "CV_Front_Office": "CV_FrontOffice",
    "CV_Secretariado": "CV_FrontOffice",
    "CV_Recepcion": "CV_FrontOffice",
    "CV_Caja": "CV_Caja_Reposicion",
    "CV_CajaReposicion": "CV_Caja_Reposicion",
    "CV_Reposicion": "CV_Caja_Reposicion",
    "CV_Supermercado": "CV_Caja_Reposicion",
    "CV_Administracion": "CV_Atencion_Cliente",
    "CV_Manga_Anime": "CV_Atencion_Cliente",
    "CV_Comiqueria": "CV_Atencion_Cliente",
    "CV_Manga": "CV_Atencion_Cliente",
    "CV_Anime": "CV_Atencion_Cliente",
    "CV_Cafeteria": "CV_Barista",
    "CV_Mesera": "CV_Camarera",
    "CV_Moza": "CV_Camarera",
    "CV_Salon": "CV_Camarera",
}

_DEMO_CONTACT = {
    "nombre": "Candidato de demostración",
    "ubicacion": "Mar del Plata, Argentina",
    "email": "candidato@example.test",
    "telefono": "",
    "portfolio": "",
    "github": "",
}
_MAX_FILE_BYTES = 1_000_000


class _CandidateDataError(ValueError):
    pass


def _text(
    value: object, *, required: bool = False, limit: int = 2000, multiline: bool = False,
) -> str:
    if multiline and isinstance(value, str):
        value = value.replace("\r\n", "\n").replace("\r", "\n")
    if not isinstance(value, str) or len(value) > limit or any(
        (ord(char) < 32 or ord(char) == 127) and not (multiline and char == "\n")
        for char in value
    ) or (required and not value.strip()):
        raise _CandidateDataError("Texto del perfil vacío, demasiado largo o con caracteres de control")
    return value


def _sequence(value: object) -> list:
    if not isinstance(value, list) or len(value) > 100:
        raise _CandidateDataError("Se esperaba una lista de hasta 100 elementos")
    return value


def _link(value: str, *, bare: bool = False) -> str:
    if not value:
        return ""
    parts = urlsplit(f"https://{value}" if bare else value)
    if parts.scheme not in {"http", "https"} or not parts.hostname or parts.username is not None:
        raise _CandidateDataError("Los enlaces del CV deben ser URLs web")
    return value


def _entry(value: dict) -> Entry:
    return Entry(
        _text(value["name"], required=True),
        _text(value.get("period", "")),
        _text(value.get("detail", "")),
        tuple(_text(point, required=True) for point in _sequence(value.get("points", []))),
        _link(_text(value.get("url", ""))),
    )


def _profile(value: dict, contact: dict[str, str]) -> CVProfile:
    code = value["code"]
    if code not in _TITLES:
        raise _CandidateDataError("Código de perfil desconocido")
    accent = _text(value.get("accent", "#234B72"))
    if re.fullmatch(r"#[0-9a-fA-F]{6}", accent) is None:
        raise _CandidateDataError("El acento debe ser un color hexadecimal #RRGGBB")
    sections = tuple(_sequence(value.get("sections", list(DEFAULT_SECTIONS))))
    if len(set(sections)) != len(sections) or set(sections) - set(DEFAULT_SECTIONS):
        raise _CandidateDataError("Secciones del perfil no válidas")
    options = {key: value.get(key, False) for key in ("show_portfolio", "show_github", "show_photo", "food_handling")}
    if any(type(option) is not bool for option in options.values()):
        raise _CandidateDataError("Las opciones de presentación deben ser booleanas")
    for key in ("portfolio", "github"):
        options[f"show_{key}"] = options[f"show_{key}"] and bool(contact[key])

    return CVProfile(
        code=code, title=_text(value["title"], required=True, limit=120),
        summary=_text(value.get("summary", ""), multiline=True), accent=accent,
        experience=tuple(_entry(item) for item in _sequence(value.get("experience", []))),
        education=tuple(_entry(item) for item in _sequence(value.get("education", []))),
        skills=tuple(_text(item, required=True) for item in _sequence(value.get("skills", []))),
        idiomas=_text(value.get("idiomas", "")),
        projects=tuple(_entry(item) for item in _sequence(value.get("projects", []))),
        sections=sections,
        emphasis=tuple(_text(item, required=True) for item in _sequence(value.get("emphasis", []))),
        **options,
    )


def validate_candidate_payload(payload: object) -> tuple[dict[str, str], dict[str, CVProfile], date | None, str | None]:
    """Validate an already-decoded candidate payload without touching the filesystem."""
    try:
        if not isinstance(payload, dict) or payload["version"] != 1:
            raise _CandidateDataError("Versión de configuración no compatible")
        values = payload["contacto"]
        if not isinstance(values, dict):
            raise _CandidateDataError("El contacto del candidato debe ser un objeto")
        contact = {
            key: _text(values.get(key, ""), required=key in {"nombre", "email"}, limit=254)
            for key in _DEMO_CONTACT
        }
        if not re.fullmatch(r"[^@\s<>]+@[^@\s<>]+\.[^@\s<>]+", contact["email"]):
            raise _CandidateDataError("Email del candidato inválido")
        for key in ("portfolio", "github"):
            _link(contact[key], bare=True)
        catalog: dict[str, CVProfile] = {}
        for value in _sequence(payload["perfiles"]):
            profile = _profile(value, contact)
            if profile.code in catalog:
                raise _CandidateDataError("Perfil repetido")
            catalog[profile.code] = profile
        if not catalog:
            raise _CandidateDataError("Configurá al menos un perfil")
        expiry = payload.get("carnet_vence")
        reference = payload.get("reporte_referencia")
        return contact, catalog, date.fromisoformat(expiry) if expiry else None, _text(reference) if reference else None
    except _CandidateDataError as exc:
        raise ValueError(f"Configuración del candidato inválida. {exc}") from None
    except (KeyError, AttributeError, TypeError, ValueError, RecursionError):
        raise ValueError(
            "Configuración del candidato inválida. Verificá ruta, permisos y estructura JSON."
        ) from None


def load_candidate(path: Path) -> tuple[dict[str, str], dict[str, CVProfile], date | None, str | None]:
    """Load valid data or reject the entire configuration before using it."""
    try:
        if not path.is_file():
            raise _CandidateDataError("Se esperaba un archivo regular")
        if os.name == "posix" and path.stat().st_mode & 0o077:
            raise _CandidateDataError("El archivo debe tener permisos privados (chmod 600)")
        with path.open("rb") as handle:
            raw = handle.read(_MAX_FILE_BYTES + 1)
        if len(raw) > _MAX_FILE_BYTES:
            raise _CandidateDataError("La configuración supera 1 MB")
        payload = json.loads(raw)
        return validate_candidate_payload(payload)
    except _CandidateDataError as exc:
        raise ValueError(f"Configuración del candidato inválida. {exc}") from None
    except (OSError, KeyError, AttributeError, TypeError, ValueError, RecursionError):
        raise ValueError(
            "Configuración del candidato inválida. Verificá ruta, permisos y estructura JSON."
        ) from None


def _configuration():
    configured_path = os.environ.get("JOBBOT_CANDIDATE_FILE")
    default_path = Path(".jobbot/candidato.json")
    if configured_path:
        return load_candidate(Path(configured_path).expanduser())
    if configured_path is None and default_path.is_file():
        return load_candidate(default_path)
    return _DEMO_CONTACT.copy(), {}, None, None


CONTACT, _CONFIGURED, CARNET_MANIPULACION_VENCE, REPORTE_RESPONSABLE_REFERENCIA = _configuration()
CANDIDATE_CONFIGURED = bool(_CONFIGURED)
PROFILES = {
    code: CVProfile(
        code, title, "Vista de demostración. Configurá los datos reales antes de postularte.",
        "#234B72", (), (), food_handling=code in {"CV_Camarera", "CV_Barista"},
    )
    for code, title in _TITLES.items()
}
PROFILES.update(_CONFIGURED)


def perfil_configurado(code: str) -> bool:
    return PROFILE_ALIASES.get(code, code) in _CONFIGURED


def get_profile(perfil_cv: str | None) -> CVProfile:
    """Resuelve perfiles actuales y alias históricos para lectura."""
    code = perfil_cv or DEFAULT_PROFILE
    return PROFILES.get(PROFILE_ALIASES.get(code, code), PROFILES[DEFAULT_PROFILE])
