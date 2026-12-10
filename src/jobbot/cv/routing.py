"""Señales compartidas para distinguir puestos de los rubros de empresa."""

from __future__ import annotations

import re
import unicodedata
from html import unescape

from jobbot.cv.profiles import DEFAULT_PROFILE

# Se evalúan primero los puestos específicos y después las señales genéricas.
_ROLE_PATTERNS = {
    "CV_Recepcion_Sanitaria": (
        r"secretari[oa]do medico|secretari[oa] medic[oa]|recepcion sanitaria|"
        r"recepcion (?:medica|de pacientes|de consultorio)|admision de pacientes|"
        r"recepcionistas? (?:de |para )?(?:consultorio|clinica|sanatorio|centro medico)"
    ),
    "CV_Recepcion_Hotelera": (
        r"recepcion hotelera|recepcionistas? (?:de |para )?(?:hotel|hostel|alojamiento)|"
        r"conserje (?:de )?hotel|recepcion de hoteles|hotel front desk"
    ),
    DEFAULT_PROFILE: r"qa|quality assurance|tester(?: de software)?|testing manual|pruebas de software",
    "CV_Soporte_IT": (
        r"help[ -]?desk|service desk|soporte (?:it|informatico|tecnico informatico)|"
        r"mesa de ayuda|tecnic[oa] de soporte"
    ),
    "CV_FullStack": (
        r"full[ -]?stack|desarrollador(?:a|es)? (?:web|backend|frontend)|"
        r"desarrollo (?:web|backend|frontend)"
    ),
    "CV_Ciencia": (
        r"control de calidad(?! (?:de software|de codigo))|"
        r"(?:auxiliar|analista|tecnic[oa]) de (?:control de )?calidad|auxiliar de laboratorio"
    ),
    "CV_BackOffice": r"back[ -]?office|operaciones (?:digitales|de comercio electronico)",
    "CV_Barista": r"baristas?",
    "CV_Camarera": r"camarer[oa]s?|moz[oa]s?|meser[oa]s?|servicio de (?:mesa|salon)",
    "CV_Caja_Reposicion": r"cajer[oa]s?(?! automatic[oa]s?)|repositor(?:a|es|as)?|linea de cajas|caja y reposicion",
    "CV_FrontOffice": r"recepcionistas?|recepcion (?:general|administrativa)|asistencia administrativa|front[ -]?office|front desk",
    "CV_Atencion_Cliente": (
        r"atencion (?:al (?:cliente|publico)|en mostrador)|"
        r"ventas (?:en mostrador|al publico)|vendedor(?:a|es|as)? (?:de |en )"
        r"(?:salon|mostrador|indumentaria|local comercial)"
    ),
}
_ROLE_RULES = tuple(
    (code, re.compile(rf"\b(?:{pattern})\b")) for code, pattern in _ROLE_PATTERNS.items()
)
_HEALTH = re.compile(r"\b(?:clinicas?|consultorios?|sanatorios?|hospital(?:es)?|centro medico|odontologia)\b")
_HOTEL = re.compile(r"\b(?:hotel(?:es)?|hostel(?:es)?|hoteleria|alojamiento turistico)\b")
_CONSERJE = re.compile(r"\bconserjes?(?: (?:nocturn[oa]|de noche))?\b")
_SHOP = re.compile(r"\b(?:indumentaria|lenceria|mostrador|comercio|local(?:es)?)\b")
_SELLER = re.compile(r"vendedor(?:a|es|as)?(?: para (?:un )?local)?")


_VACANCY = re.compile(
    r"\b(?:buscamos|se busca|incorporamos|vacantes? (?:de|para)|"
    r"busqueda de|puesto:|we are hiring)\s+"
)


def normalizar_senal(text: str) -> str:
    normalized = unicodedata.normalize("NFD", unescape(text).casefold())
    return " ".join("".join(c for c in normalized if not unicodedata.combining(c)).split())


def palabras_en(text: str, frases: tuple[str, ...]) -> tuple[str, ...]:
    """Conserva las frases del catálogo que aparecen como palabras completas."""
    tokens = " " + " ".join(re.findall(r"\w+", normalizar_senal(text))) + " "
    return tuple(
        phrase for phrase in frases
        if " " + " ".join(re.findall(r"\w+", normalizar_senal(phrase))) + " " in tokens
    )


def coincidencias_puesto(texto: str, contexto: str = "", *, titulo_completo: bool = False) -> set[str]:
    """Devuelve todos los perfiles de un título, con su especialidad de recepción."""
    titulo = normalizar_senal(texto)
    sector = normalizar_senal(f"{texto} {contexto}")
    perfiles = {
        code for code, rule in _ROLE_RULES if (rule.fullmatch(titulo) if titulo_completo else rule.search(titulo))
    }
    if _HOTEL.search(sector) and (_CONSERJE.fullmatch(titulo) if titulo_completo else _CONSERJE.search(titulo)):
        perfiles.add("CV_Recepcion_Hotelera")
    if _SHOP.search(sector) and _SELLER.fullmatch(titulo):
        perfiles.add("CV_Atencion_Cliente")
    specific_reception = perfiles & {"CV_Recepcion_Sanitaria", "CV_Recepcion_Hotelera"}
    if specific_reception:
        perfiles.discard("CV_FrontOffice")
    if "CV_FrontOffice" in perfiles:
        perfiles.remove("CV_FrontOffice")
        especialidades = set()
        if _HEALTH.search(sector):
            especialidades.add("CV_Recepcion_Sanitaria")
        if _HOTEL.search(sector):
            especialidades.add("CV_Recepcion_Hotelera")
        perfiles.update(especialidades or {"CV_FrontOffice"})
    return perfiles


def clasificar_puesto(text: str, contexto: str = "", *, solo_vacantes: bool = False) -> str | None:
    """Reconoce puestos explícitos; usa el rubro para distinguir recepciones."""
    notice = normalizar_senal(text)
    sector = normalizar_senal(f"{contexto} {text}")
    scopes = [notice[match.end():match.end() + 100] for match in _VACANCY.finditer(notice)]
    if not solo_vacantes:
        scopes.append(notice)
    for scope in scopes:
        matches = (
            (match.start(), code)
            for code, rule in _ROLE_RULES
            if (match := rule.search(scope))
        )
        first = min(matches, key=lambda hit: hit[0], default=None)
        if first is None:
            continue
        code = first[1]
        if code == "CV_FrontOffice":
            if _HEALTH.search(sector):
                return "CV_Recepcion_Sanitaria"
            if _HOTEL.search(sector):
                return "CV_Recepcion_Hotelera"
        return code
    return None
