"""Reglas conservadoras para asociar puesto e instrucciones dentro de un aviso."""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass, replace

import phonenumbers
from email_validator import EmailNotValidError, validate_email

from jobbot.cit.email_ocr import EMAIL as _EMAIL, damaged_candidates
from jobbot.cit.ocr import Line
from jobbot.cv.routing import coincidencias_puesto

_AD = re.compile(r"\bespacio\s+publicitario\b")
_ROLE = re.compile(
    r"(?:\b(?:estamos\s+buscando|se\s+(?:busca|necesita|solicita|incorpora)|busca(?:mos|n)?|"
    r"incorporamos|incorporar|necesitamos|requerimos|seleccionamos|solicitamos|contratamos|"
    r"b[uú]squeda\s+de|vacantes?\s+(?:de|para))\b|^\s*puestos?\b(?=\s*[:\-]|\s*$))"
    r"\s*[:\-]?\s*(?:(?:incorporar|contratar)\s+)?(?:(?:un/a|un|una)\s+)?(.*?)\s*!?$",
    re.IGNORECASE,
)
_TITLE_END = re.compile(
    r"\s+(?:con\s+(?:o\s+sin\s+)?experiencia|sin experiencia|para\s+(?:venta\s+ambulante\b|incorporarse|trabajar|turno|jornada)|"
    r"turno (?:ma[nñ]ana|tarde|noche)|jornada\s+|disponibilidad\s+)", re.IGNORECASE,
)
_TITLE_CONTINUES = re.compile(r"\b(?:de|en|para)$", re.IGNORECASE)
_GENERIC_TITLE = re.compile(r"(?:personal|gente|perfil|talento)(?:$|\s+(?:para|con|tecnico|proactivo|femenino|masculino)\b)")
_PERSON_FOR_ROLE = re.compile(r"^personas?\s+para\s+(?:(?:puesto|tareas|funciones)\s+de\s+)?", re.I)
_CONTEXT_LINE = re.compile(
    r"\b(?:requisitos|requerimientos|experiencia|asunto|referencia|referencias|enviar|ofrecemos|condiciones|beneficios|licencia|horario)\b"
)
_MULTIPLE = re.compile(r"\b(?:y|o|tambien|ademas)\b|[,;/&+]")
_TITLE_TRIM = " \t.!¡¿?:-•·▪▸►✓+~=|,;»«‘’“”\"_%@£€$*#^°¬§¤©®™–—[](){}<>"
_STANDALONE_TITLE_FRAGMENTS = frozenset({"contar con", "a domicilio"})
_RECRUITMENT_FRAGMENT = re.compile(r"^para\s+incorporarse\b")
_VACANCY_HEADING = re.compile(r"(?:puestos?|vacantes?)\s+disponibles?")
_SCAN_NOISE = re.compile(r"[dilsty|@£€$*#•·✓~=_:\-,;.\s]+")
# Require multiple runs and a lowercase stroke to preserve isolated acronyms.
_OCR_STROKE_RUNS = re.compile(r"(?=.*[il])[ILil]{3,}(?:[\s|]+[ILil]{3,})+")
_NOISE_EDGE_TOKEN = re.compile(r"^(?:[^\w]+|[tilsd|@£])$", re.IGNORECASE)
_SHIFT_TITLE = re.compile(
    r"^(?:full[\s-]?time|part[\s-]?time|media\s+jornada|"
    r"jornada(?:\s+(?:completa|parcial|rotativa|reducida|extendida|diurna|nocturna|laboral|mixta|fija))?|"
    r"turno(?:\s+(?:manana|tarde|noche|rotativo|fijo|partido|corrido|fines?\s+de\s+semana))?|"
    r"horarios?(?:\s+(?:rotativos?|fijos?|corridos?|cortados?|flexibles?|a\s+convenir))?|"
    r"disponibilidad(?:\s+(?:horaria|inmediata|full[\s-]?time|part[\s-]?time|rotativa|para\s+viajar))?|"
    r"lunes\s+a\s+(?:viernes|sabado|domingo)|fines?\s+de\s+semana|"
    r"francos?(?:\s+(?:semanal|rotativo))?|presencial|hibrid[oa]|remoto|home\s+office|a\s+convenir)$"
)
_TRAIT_TITLE = re.compile(
    r"^(?:(?:muy\s+)?(?:buena|excelente)\s+presencia|proactiv[oa]s?|responsables?|responsabilidad|"
    r"compromiso|comprometid[oa]s?|dinamic[oa]s?|puntual(?:idad)?|predisposicion|"
    r"trabajo\s+en\s+equipo|ganas\s+de\s+trabajar|(?:buen|excelente)\s+trato|"
    r"actitud\s+positiva|iniciativa|empatia|honest[oa]s?|cordial(?:idad)?|amable|"
    r"organizad[oa]s?|detallista|flexible|flexibilidad|adaptabilidad|liderazgo|comunicacion|"
    r"edad.*|mayor\s+de\s+\d+.*|menor\s+de\s+\d+.*|hasta\s+\d+\s+anos|de\s+\d+\s+a\s+\d+\s+anos|"
    r"sexo\s+(?:femenino|masculino|indistinto)|(?:con|sin)\s+experiencia(?:\s+previa|\s+comprobable)?|"
    r"experiencia(?:\s+(?:previa|comprobable|minima|excluyente))?|"
    r"secundario(?:\s+completo)?|referencias(?:\s+comprobables)?|movilidad\s+propia|"
    r"libreta\s+sanitaria|carnet(?:\s+de\s+\w+)?|licencia(?:\s+de\s+\w+)?|"
    r"zona\s+\w+|mar\s+del\s+plata|urgente|incorporacion\s+inmediata|inmediata|"
    r"sueldo.*|remuneracion.*|(?:muy\s+buen|excelente)\s+(?:ambiente|clima).*|"
    r"capacitacion.*|beneficios|requisitos|requerimientos|ofrecemos|condiciones|"
    r"interesad[oa]s|enviar\s+cv.*|contactar|mas\s+info|informes|consultas|"
    r"incorporar|contratar|buscar|buscamos|necesitamos|requerimos|seleccionamos|"
    r"puestos?|vacantes?|para\s+venta\s+ambulante.*)$"
)
_KNOWN_SHORT_ROLES = frozenset({"qa", "it", "ux", "ui"})
_OTHER_TITLE = re.compile(
    r"(?:ayudantes?(?: de (?:cocina|pasteleria|panaderia))?|cociner[oa]s?|"
    r"(?:bachero|bacher[oa]|limpiador[oa]|cadete|chofer|repartidor|delivery|mensajer[oa])[aeo]?s?|"
    r"(?:fiambrer|pizzer|pasteler|panader)[oa]s?|personal (?:de cocina|de limpieza|de mantenimiento)|"
    r"enfermer[oa]s?(?: (?:profesional(?:es)?|universitari[oa]s?|auxiliar(?:es)?))?|"
    r"vendedor(?:a|as|es)?(?:/(?:a|as|o|os))?(?: ambulantes?)?|"
    r"auxiliar(?:es)?(?: de (?:enfermeria|farmacia)| contable| administrativ[oa])?|"
    r"operari[oa]s?|vigilador(?:es|a|as)?|seren[oa]s?|guardia(?: de seguridad)?|"
    r"tecnic[oa]s?(?: (?:de mantenimiento|electromecanic[oa]|electronic[oa]|en refrigeracion))?|"
    r"electricista|plomer[oa]|mecanic[oa]|costurer[oa]|modista|peluquer[oa]|"
    r"promotor(?:es|a|as)?|encargad[oa]s?(?: de (?:local|turno|sucursal))?|"
    r"cuidador(?:es|a|as)?|niner[oa]s?|albanil(?:es)?|pintor(?:es|a|as)?|"
    r"carpinter[oa]s?|herrer[oa]s?|soldador(?:es|a|as)?|jardiner[oa]s?|"
    r"farmaceutic[oa]s?|kinesiolog[oa]s?|odontolog[oa]s?|psicolog[oa]s?|masajista|manicur[ae]s?)"
)
_VENDEDOR_BASE = re.compile(r"^vendedor(?:a|as|es)?(?:/(?:a|as|o|os))?$", re.IGNORECASE)
_VENTA_AMBULANTE = re.compile(r"\bventa\s+ambulante\b")
_REQ_HEADING = re.compile(
    r"^\s*(?:requisitos|requerimientos|perfil\s+buscado|se\s+requiere|se\s+valora|valoramos|"
    r"excluyente(?:s)?|deseable(?:s)?|necesitamos\s+que\s+tengas)\s*[:\-]?\s*(.*)$",
    re.IGNORECASE,
)
_COND_HEADING = re.compile(
    r"^\s*(?:condiciones|ofrecemos|beneficios|se\s+ofrece|horario(?:s)?|jornada|modalidad|"
    r"turno|zona|lugar(?:\s+de\s+trabajo)?|sueldo|remuneraci[oó]n|disponibilidad)\s*[:\-]?\s*(.*)$",
    re.IGNORECASE,
)
_BULLET_PREFIX = re.compile(r"^\s*(?:[-•·▪▸►✓*+]|\d+[.)])\s+")
_REQ_CUE = re.compile(
    r"\b(?:con\s+experiencia|sin\s+experiencia|experiencia\s+(?:previa|comprobable|minima|excluyente|en\b)|"
    r"secundario\s+completo|terciario|universitario|estudios|licencia\s+de\s+conducir|"
    r"carnet\s+(?:de\s+conducir|sanitario|de\s+manipulacion)|libreta\s+sanitaria|"
    r"movilidad\s+propia|residir\s+en|vivir\s+en|mayor\s+de\s+\d+|manejo\s+de|"
    r"conocimiento(?:s)?\s+(?:en|de)|excluyente|referencias\s+comprobables|buena\s+presencia|"
    r"disponibilidad\s+para\s+viajar)\b"
)
_COND_CUE = re.compile(
    r"\b(?:jornada\s+(?:completa|parcial|rotativa|reducida|extendida|diurna|nocturna|fija)|"
    r"full[\s-]?time|part[\s-]?time|media\s+jornada|"
    r"turno\s+(?:manana|tarde|noche|rotativo|fijo|partido|corrido)|"
    r"horario(?:s)?\s*(?:rotativos?|fijos?|corridos?|cortados?|de\s+\d|a\s+convenir)|"
    r"lunes\s+a\s+(?:viernes|sabado|domingo)|fines?\s+de\s+semana|franco(?:s)?|"
    r"presencial|hibrid[oa]|remoto|home\s+office|"
    r"disponibilidad\s+(?:horaria|inmediata|full[\s-]?time|part[\s-]?time)|"
    r"relacion\s+de\s+dependencia|en\s+blanco|sueldo|remuneracion|comisiones|viaticos|"
    r"incorporacion\s+inmediata)\b"
)
_FULL_TIME = re.compile(r"\b(?:full[\s-]?time|jornada\s+completa)\b")
_PART_TIME = re.compile(r"\b(?:part[\s-]?time|media\s+jornada|jornada\s+parcial)\b")
_NON_DETAIL_LINE = re.compile(
    r"\b(?:envi\w*|mand\w*|remit\w*|adjunt\w*|acerc\w*|present\w*|postul\w*|consultas|informes)\b.{0,25}\b(?:cv|curriculum|mail|correo|whatsapp|tel|link|formulario)\b"
)
_SEND_CV = re.compile(
    r"\b(?:envi\w*|mand\w*|remit\w*|adjunt\w*|recib\w*)\s+(?:tu |su |el )?"
    r"(?:cv|c\.v\.?|curriculum(?: vitae)?)\b|\b(?:cv|curriculum(?: vitae)?)\s+(?:a|al|por)\b"
    r"|\b(?:postulaciones?|postulate)\s+(?:a|al|por|en)\b"
    r"|\benvia(?:r|me|nos)?\s*(?:tu\s*)?cv\s*(?:al|a|por)\b"
)
_CONTACT_NEGATIVE = re.compile(r"\b(?:no\s+(?:se\s+)?(?:envi\w*|mand\w*|recib\w*|acept\w*)|solo\s+(?:para\s+)?consultas|(?:para\s+)?consultas|informes|publicidad)\b")
_NEGATED_APPLICATION = re.compile(r"\bno\s+(?:se\s+)?(?:envi\w*|recib\w*|acept\w*)\b.{0,35}\b(?:cv|curriculum|postulaciones)\b")
_HAND_IN = r"(?:acerc[aá](?:r|te)?|tra[eé]r?|present[aá](?:r(?:se)?|te)?|dej[aá]r?|entreg[aá]r?|llev[aá]r?)"
_HAND_IN_ACTION = re.compile(rf"\b{_HAND_IN}\b", re.IGNORECASE)
_PHYSICAL = re.compile(
    rf"\b{_HAND_IN}\b.{{0,85}}\b(?:cv|curriculum|personalmente|en persona|impreso)\b|"
    r"\b(?:entrega|postulacion)\s+presencial\b"
)
_ONLY_PHYSICAL = re.compile(r"\b(?:solo|unicamente|exclusivamente)\b.{0,45}\b(?:presencial|personalmente|en persona)\b")
_ADDRESS_LABEL = re.compile(r"\b(?:direcci[oó]n|domicilio)\s*[:\-]?\s*", re.IGNORECASE)
_ADDRESS_AFTER_HAND_IN = re.compile(r"\b(?:en|a)\s*[:\-]?\s+", re.IGNORECASE)
_STREET_HINT = re.compile(r"(?<!\w)(?:av(?:enida)?\.?|calle|diagonal|boulevard|ruta)\s+", re.IGNORECASE)
_STREET_NUMBER = re.compile(r"[^\W\d_][\w.'’°\- ]{1,75},?\s+\d{1,5}(?:\s*[a-z])?\b", re.IGNORECASE)
_INTERSECTION = re.compile(r"[^\W\d_][\w.\- ]{1,60}\s+(?:esq\.?|esquina|y)\s+[^\W\d_][\w.\- ]{1,60}$", re.IGNORECASE)
_NON_ADDRESS = re.compile(r"\b(?:cv|curriculum|horario|horas?|hs|turno|edad|anos?|experiencia|whatsapp|correo|telefono|"
                          r"lunes|martes|miercoles|jueves|viernes|sabado|domingo|presencial|personalmente|"
                          r"responsabilidad|compromiso|equipo|predisposicion|puntualidad|sucursal)\b")
_ADDRESS_END = re.compile(r"\s+(?:o\s+por|con\s+(?:tu\s+)?(?:cv|curr[ií]culum)|de\s+\d{1,2}(?::\d{2})?\s+a\s+\d{1,2}(?::\d{2})?|"
                          r"[aá]\s+partir\s+de|desde\s+las|entre\s+las)\b", re.IGNORECASE)
_ADDRESS_TRIM = " \t:.,;!?¿¡-•✓+~=|»«‘’“”\"_()"
_ADDRESS_NOISE = re.compile(r"^[otyijl]{1,2}\s+(?=[A-ZÁÉÍÓÚÜÑ])")
_IMPRINT_LEAD = re.compile(r"^impres[oa]\s+en\s*:?\s*", re.IGNORECASE)
_PHONE_LABEL = re.compile(r"\b(?:whats\s*app|wsp|wa\.me|cel(?:ular)?|tel(?:efono)?|contacto)\b")
_CHAT_LABEL = re.compile(r"\b(?:whats\s*app|wsp|wa\.me)\b")
_CALL_ONLY = re.compile(r"\b(?:solo (?:por )?llamadas|sin whatsapp|no (?:enviar|usar|se responde) whatsapp)\b")
_CALLING = re.compile(r"\bllama(?:r|nos|me)?\b")
_REMOTE_METHOD = re.compile(r"\b(?:whats\s*app|wsp|wa\.me|e-?mail|correo(?: electronico)?|formulario|instagram|https?://)\b")
_NON_PHONE_METHOD = re.compile(
    r"\b(?:e-?mail|correo(?: electronico)?|formulario|instagram)\b|"
    r"\bhttps?://(?!(?:wa\.me|(?:api|www)\.whatsapp\.com)/)"
)
_SUBMIT_LINK = re.compile(r"\b(?:postul(?:ate|arse|acion(?:es)?)|completa(?:r)?|inscrib(?:ite|irse))\b.{0,60}\b(?:link|enlace|formulario|qr|https?)\b")
_SUBJECT_HINT = re.compile(r"\b(?:asunto|referencia|ref\.)\b")
_DEADLINE = re.compile(
    r"\b(?:postulaciones cerradas|aviso vencido|busqueda cerrada|"
    r"(?:fecha limite|fecha de cierre|hasta el|plazo de postulacion))\b|\bhasta\s+\d{1,2}/\d{1,2}\b"
)
_OTHER_CHANNEL = re.compile(r"\b(?:solo|unicamente|exclusivamente)\b.{0,40}\b(?:whatsapp|formulario|instagram)\b")
_AMBIGUOUS_REQUIREMENT = re.compile(
    r"\b(?:excluyentes?|obligatori[oa]s?|exclusivamente|indispensable|pretension salarial|"
    r"(?:nombre|renombrar) (?:del |el )?(?:archivo|pdf)|(?:con|sin) foto|adjuntar referencias)\b"
)
_MIN_CONFIDENCE = 85.0


def normalize(value: str) -> str:
    expanded = unicodedata.normalize("NFKD", value.casefold())
    return " ".join("".join(c for c in expanded if not unicodedata.combining(c)).split())


def is_advertisement(value: str) -> bool:
    return bool(_AD.search(normalize(value)))


def normalize_email(value: str) -> str:
    try:
        return validate_email(value, check_deliverability=False, allow_smtputf8=False).normalized
    except EmailNotValidError as exc:
        raise ValueError("Ingresá una sola dirección de correo válida.") from exc


@dataclass(frozen=True, slots=True)
class Notice:
    text: str
    role: str = ""
    employer: str = ""
    profile: str = ""
    email: str = ""
    phone: str = ""
    whatsapp: bool = False
    address: str = ""
    subject: str = ""
    evidence: str = ""
    reason: str = ""
    actionable: bool = False
    physical_only: bool = False
    email_hint: str = ""


def _contact_context(lines: tuple[Line, ...], index: int) -> str:
    previous = []
    for line in reversed(lines[max(0, index - 2):index]):
        text = normalize(line.text)
        if any(phonenumbers.PhoneNumberMatcher(line.text, "AR")) or _EMAIL.search(line.text):
            break
        if not (_SEND_CV.search(text) or _PHONE_LABEL.search(text) or _REMOTE_METHOD.search(text)
                or _CALL_ONLY.search(text) or _CALLING.search(text) or re.search(r"\bo\s+por\s*[:\-]?$", text)):
            break
        previous.insert(0, line.text)
    return normalize(" ".join([*previous, lines[index].text]))


def _phone(lines: tuple[Line, ...]) -> tuple[str, bool, bool, bool]:
    phones: dict[str, tuple[bool, bool, bool]] = {}
    for index, line in enumerate(lines):
        for hit in phonenumbers.PhoneNumberMatcher(line.text, "AR"):
            context = _contact_context(lines, index) if _PHONE_LABEL.search(normalize(line.text)) or (
                normalize(line.text).strip(_ADDRESS_TRIM) == normalize(hit.raw_string).strip(_ADDRESS_TRIM)
            ) else normalize(line.text)
            phone = phonenumbers.format_number(hit.number, phonenumbers.PhoneNumberFormat.E164)
            permitted = not _CONTACT_NEGATIVE.search(context) and not _CALL_ONLY.search(context)
            chat = permitted and bool(_CHAT_LABEL.search(context))
            mobile = permitted and not _CALLING.search(context) and phonenumbers.number_type(hit.number) == phonenumbers.PhoneNumberType.MOBILE
            application = permitted and (chat or bool(_SEND_CV.search(context)))
            old_chat, old_mobile, old_application = phones.get(phone, (False, False, False))
            phones[phone] = chat or old_chat, mobile or old_mobile, application or old_application
    preferred = [(phone, data) for phone, data in phones.items() if data[0] or data[2]]
    if len(preferred) == 1:
        phone, data = preferred[0]
        return phone, *data
    if len(phones) == 1:
        phone, data = next(iter(phones.items()))
        return phone, *data
    return "", False, False, bool(preferred)


def delivery_address(text: str) -> str:
    """Aísla la calle y la altura o esquina en las instrucciones de entrega."""
    lines = [line.strip(_ADDRESS_TRIM) for line in text.splitlines() if line.strip(_ADDRESS_TRIM)]
    for index, line in enumerate(lines):
        label = _ADDRESS_LABEL.search(line)
        instructions = _PHYSICAL.search(normalize(" ".join(lines[max(0, index - 1):index + 2])))
        action = _HAND_IN_ACTION.search(line) if instructions else None
        anchor = None
        if label:
            anchor = line[label.end():]
        elif action:
            after = _ADDRESS_AFTER_HAND_IN.search(line, action.end())
            anchor = line[after.end():] if after else ""
            if re.search(r"\bsucursal\b", normalize(anchor)) and not re.search(r"\d", anchor):
                anchor = ""
        else:
            street = _STREET_HINT.search(line)
            if street:
                anchor = line[street.start():]
        if anchor is None and instructions:
            anchor = line
        if anchor is None:
            continue
        following = lines[index + 1:index + 3]
        candidates = [anchor]
        if following:
            candidates.append(f"{anchor} {following[0]}")
            if len(following) > 1:
                candidates.append(f"{anchor} {following[0]} {following[1]}")
        for candidate in candidates:
            candidate = _ADDRESS_END.split(candidate, maxsplit=1)[0].strip(_ADDRESS_TRIM)
            candidate = _ADDRESS_NOISE.sub("", _IMPRINT_LEAD.sub("", candidate))
            street = _STREET_HINT.search(candidate)
            if street:
                candidate = candidate[street.start():]
            if not candidate or _NON_ADDRESS.search(normalize(candidate)) or "@" in candidate:
                continue
            if _INTERSECTION.fullmatch(candidate) and (action or label or street or re.search(r"\besq(?:uina)?\b", normalize(candidate))):
                return candidate
            match = _STREET_NUMBER.match(candidate)
            if match and not re.match(r"[/\d:]", candidate[match.end():]):
                return match[0].strip(_ADDRESS_TRIM)
    return ""


def _remote_instruction(lines: tuple[Line, ...], method: re.Pattern[str] = _REMOTE_METHOD) -> bool:
    for index, line in enumerate(lines):
        text = normalize(line.text)
        if not _CONTACT_NEGATIVE.search(text) and (_SUBMIT_LINK.search(text) or (
            _SEND_CV.search(text) and method.search(text)
        ) or (
            re.search(r"\bo\s+(?:por|escrib\w*|envi\w*)\b", text)
            and (method.search(text) or _EMAIL.search(line.text))
        )):
            return True
        if index + 1 < len(lines) and re.search(r"\bo\s+por\s*[:\-]?$", text):
            alternative = lines[index + 1].text
            if method.search(normalize(alternative)) or _EMAIL.search(alternative):
                return True
    return False


def _email_contacts(lines: tuple[Line, ...]) -> tuple[dict[str, tuple[str, float]], set[str]]:
    explicit = {}
    found = set()
    for index, line in enumerate(lines):
        for candidate in _EMAIL.findall(line.text):
            try:
                email = normalize_email(candidate)
            except ValueError:
                continue
            found.add(email)
            context, confidence = line.text, line.confidence
            contact_line = line.text.strip(" \t.,:;!¡»><|•+~=✓")
            if re.fullmatch(r"(?:(?:correo|(?:e-?)?mail)\s*:\s*)?" + re.escape(candidate), contact_line, re.IGNORECASE) and index:
                previous = lines[index - 1]
                context = f"{previous.text} {line.text}"
                confidence = min(confidence, previous.confidence)
            if _SEND_CV.search(normalize(context)) and not _CONTACT_NEGATIVE.search(normalize(context)):
                if confidence >= explicit.get(email, ("", -1))[1]:
                    explicit[email] = (context, confidence)
    return explicit, found


def email_suggestion(lines: tuple[Line, ...]) -> tuple[str, str]:
    """Devuelve un candidato único para comparar con el aviso original."""
    reread: dict[str, str] = {}
    recovered: dict[str, str] = {}
    for index, line in enumerate(lines):
        raw = line.text.strip(" \t,;:«»<>|•✓")
        suspect = damaged_candidates(raw)
        if not suspect or _EMAIL.search(raw):
            continue
        context = normalize(" ".join(item.text for item in lines[max(0, index - 2):index + 1]))
        standalone = not re.search(r"\s", raw) or bool(re.fullmatch(r"\S+\s+[\w.-]+\s*[.,]\s*\w+", raw))
        if _CONTACT_NEGATIVE.search(context) or not (standalone or _SEND_CV.search(context)):
            continue
        for candidates, result in ((_EMAIL.findall(line.email_ocr), reread), (suspect, recovered)):
            for candidate in candidates:
                try:
                    email = normalize_email(candidate)
                except ValueError:
                    continue
                result[email] = raw
    candidates = reread or recovered
    return next(iter(candidates.items())) if len(candidates) == 1 else ("", "")


@dataclass(frozen=True, slots=True)
class ContactChannels:
    phone: str
    whatsapp: bool
    address: str
    physical_only: bool
    remote: bool


def contact_channels(lines: tuple[Line, ...], explicit_emails: bool) -> ContactChannels:
    text = "\n".join(line.text for line in lines)
    normalized = normalize(text)
    phone, chat, mobile, phone_application = _phone(lines)
    remote = explicit_emails or phone_application or _remote_instruction(lines)
    physical = bool(_PHYSICAL.search(normalized) or _ONLY_PHYSICAL.search(normalized))
    physical_only = physical and not remote
    address = delivery_address(text) if physical else ""
    whatsapp = not _ONLY_PHYSICAL.search(normalized) and (chat or (mobile and not physical and not explicit_emails))
    return ContactChannels(phone, bool(whatsapp), address, physical_only, remote)


def read_channels(text: str) -> ContactChannels:
    """Recupera canales de postulaciones OCR guardadas sin volver a autorizar envíos."""
    lines = tuple(Line(line.strip()) for line in text.splitlines() if line.strip())
    email_contacts, _ = _email_contacts(lines)
    return contact_channels(lines, bool(email_contacts) or bool(email_suggestion(lines)[0]))


def has_phone_only(text: str, *, phone: str, email: str) -> bool:
    if email or _EMAIL.search(text):
        return False
    normalized = normalize(text)
    if _PHYSICAL.search(normalized) or _ONLY_PHYSICAL.search(normalized):
        return False
    lines = tuple(Line(line.strip()) for line in text.splitlines() if line.strip())
    if _remote_instruction(lines, _NON_PHONE_METHOD) or email_suggestion(lines)[0]:
        return False
    numbers = {
        phonenumbers.format_number(hit.number, phonenumbers.PhoneNumberFormat.E164)
        for line in lines for hit in phonenumbers.PhoneNumberMatcher(line.text, "AR")
    }
    if phone:
        numbers.add(phone)
    return len(numbers) == 1


def _literal_subject(lines: tuple[Line, ...]) -> tuple[str, bool]:
    hints = [line for line in lines if _SUBJECT_HINT.search(normalize(line.text))]
    subjects = set()
    for line in hints:
        if line.confidence < _MIN_CONFIDENCE:
            return "", True
        match = re.fullmatch(
            r'(?:poner|indicar|aclarar)?\s*(?:en el\s+)?(?:asunto|referencia|ref\.?)\s*[:\-]\s*(.+)',
            line.text.strip(), re.IGNORECASE,
        )
        if not match:
            return "", True
        subject = match[1].strip(' "\u201c\u201d')
        if not subject or len(subject) > 160 or re.search(r"[<>[\]{}]|\bnombre y apellido\b", normalize(subject)):
            return "", True
        subjects.add(subject)
    return (next(iter(subjects)), False) if len(subjects) == 1 else ("", bool(hints))


@dataclass(frozen=True, slots=True)
class RoleMatch:
    title: str = ""
    profile: str = ""
    confidence: float = 0.0


def _clean_role_candidate(raw: str) -> str:
    tokens = [tok.strip(_TITLE_TRIM) for tok in raw.strip(_TITLE_TRIM).split()]
    tokens = [tok for tok in tokens if tok]
    while tokens and _NOISE_EDGE_TOKEN.fullmatch(tokens[0]):
        tokens.pop(0)
    while tokens and _NOISE_EDGE_TOKEN.fullmatch(tokens[-1]):
        tokens.pop()
    return " ".join(tokens).strip(_TITLE_TRIM)


def _is_rejected_title(canonical: str, raw: str) -> bool:
    if not canonical or not re.search(r"[a-z]", canonical):
        return True
    if _EMAIL.search(raw) or "@" in canonical or "£" in canonical:
        return True
    label = canonical.strip(_TITLE_TRIM)
    if label in _STANDALONE_TITLE_FRAGMENTS or _VACANCY_HEADING.fullmatch(label):
        return True
    if _OCR_STROKE_RUNS.fullmatch(raw.strip(_TITLE_TRIM)):
        return True
    if _RECRUITMENT_FRAGMENT.match(label):
        return True
    alpha_len = sum(ch.isalpha() for ch in canonical)
    if alpha_len < 3 and canonical not in _KNOWN_SHORT_ROLES:
        return True
    if _GENERIC_TITLE.match(canonical) or _TITLE_CONTINUES.search(canonical):
        return True
    if re.match(r"^personas?\b", canonical):
        return True
    if re.match(r"^(?:jornada\b|persona\s+resolutiva\b|horarios?\s*:)", canonical):
        return True
    if _SHIFT_TITLE.fullmatch(canonical) or _TRAIT_TITLE.fullmatch(canonical):
        return True
    return False


def _has_venta_ambulante(lines: tuple[Line, ...], index: int, raw_line: str) -> tuple[bool, float]:
    if _VENTA_AMBULANTE.search(normalize(raw_line)):
        return True, lines[index].confidence
    for following in lines[index + 1:index + 3]:
        norm = normalize(following.text)
        if _CONTEXT_LINE.search(norm) or _SEND_CV.search(norm) or _EMAIL.search(following.text):
            break
        if _VENTA_AMBULANTE.search(norm):
            return True, following.confidence
    return False, 100.0


def detect_role(lines: tuple[Line, ...], employer: str = "") -> RoleMatch:
    candidates: dict[str, RoleMatch] = {}
    context = f"{employer} " + " ".join(line.text for line in lines)
    is_context_line = False
    for index, line in enumerate(lines):
        raw_line = line.text.strip()
        match = _ROLE.search(raw_line.strip(_TITLE_TRIM))
        if not match and _CONTEXT_LINE.search(normalize(raw_line)):
            is_context_line = True
            continue
        confidence = line.confidence
        candidate = match[1] if match else raw_line
        split_head = _TITLE_END.split(candidate, maxsplit=1)[0]
        fragment = _clean_role_candidate(split_head)
        empty_heading = not fragment or bool(match and _SCAN_NOISE.fullmatch(fragment.casefold()))
        if empty_heading or _TITLE_CONTINUES.search(fragment):
            for following in lines[index + 1:index + 3]:
                suffix = _clean_role_candidate(following.text)
                if not suffix or _SCAN_NOISE.fullmatch(suffix.casefold()):
                    continue
                norm_suffix = normalize(suffix)
                if _CONTEXT_LINE.search(norm_suffix) or _SHIFT_TITLE.fullmatch(norm_suffix) or _TRAIT_TITLE.fullmatch(norm_suffix):
                    break
                fragment = _clean_role_candidate(f"{'' if empty_heading else fragment} {suffix}")
                confidence = min(confidence, following.confidence)
                break
        if not fragment or len(fragment) > 90:
            continue
        fragment = _PERSON_FOR_ROLE.sub("", fragment).strip()
        canonical = re.sub(r"(?<=\w)/(?:a|o|as|os)\b", "", normalize(fragment))
        parts = canonical.rsplit(" ", 1)
        if len(parts) == 2 and _SCAN_NOISE.fullmatch(parts[-1]) and coincidencias_puesto(parts[0], context, titulo_completo=True):
            canonical = parts[0]
            fragment = fragment.rsplit(maxsplit=1)[0]
        if _VENDEDOR_BASE.fullmatch(normalize(fragment)):
            is_ambulante, amb_conf = _has_venta_ambulante(lines, index, candidate)
            if is_ambulante:
                canonical = "vendedor/a ambulante"
                fragment = "Vendedor/a ambulante"
                confidence = min(confidence, amb_conf)
        if _is_rejected_title(canonical, fragment):
            continue
        combined = canonical in {"caja y reposicion", "cajera y repositora", "cajero y repositor"}
        profiles = coincidencias_puesto(canonical, context, titulo_completo=not match and not combined)
        if not match and (is_context_line or not (profiles or _OTHER_TITLE.fullmatch(canonical))):
            # Después de un encabezado de requisitos, una habilidad suelta no es una vacante.
            # Una línea que enumera otro oficio sí vuelve ambigua una búsqueda anterior.
            if is_context_line or not (candidates and _MULTIPLE.search(canonical) and coincidencias_puesto(canonical, context)):
                continue
        if match and not (profiles or _OTHER_TITLE.fullmatch(canonical)):
            # Conservador: si el verbo precede sólo a una condición/ruido desconocido, descartar.
            if not re.fullmatch(r"[a-záéíóúüñ/ ]{3,60}", canonical):
                continue
        is_context_line = False
        profile = ""
        if len(profiles) == 1 and (combined or not _MULTIPLE.search(canonical)):
            profile = next(iter(profiles))
        current = candidates.get(canonical)
        if current is None or current.confidence < confidence:
            candidates[canonical] = RoleMatch(fragment, profile, confidence)
    return next(iter(candidates.values())) if len(candidates) == 1 else RoleMatch()


@dataclass(frozen=True, slots=True)
class NoticeDetails:
    requirements: tuple[str, ...] = ()
    conditions: tuple[str, ...] = ()
    uncertain: bool = False
    uncertainty_reasons: tuple[str, ...] = ()
    source_format: str = "structured"


def _split_items(raw: str) -> list[str]:
    cleaned = raw.strip(" \t.;:-•·▪▸►*")
    if not cleaned:
        return []
    parts = re.split(r"\s*;\s*|\s+[•·▪▸►]\s+", cleaned)
    return [part.strip(" \t.;:-•·▪▸►*") for part in parts if part.strip(" \t.;:-•·▪▸►*")]


def _as_lines(text_or_lines: str | tuple[Line, ...]) -> tuple[Line, ...]:
    if isinstance(text_or_lines, str):
        return tuple(Line(row.strip()) for row in text_or_lines.splitlines() if row.strip())
    return tuple(line for line in text_or_lines if line.text and line.text.strip())


def extract_details(text_or_lines: str | tuple[Line, ...]) -> NoticeDetails:
    """Extrae requisitos y condiciones desde líneas OCR o texto plano guardado."""
    if isinstance(text_or_lines, str):
        # Stored OCR often collapsed all headings and contact lines into one.
        text_or_lines = re.sub(
            r"(?i)[ \t]+(?=(?:requisitos|requerimientos|condiciones|ofrecemos|horario|jornada|modalidad)\s*:|enviar\s+cv\b)",
            "\n", text_or_lines,
        )
    lines = _as_lines(text_or_lines)
    if not lines:
        return NoticeDetails(
            uncertain=True,
            uncertainty_reasons=("Sin texto legible",),
            source_format="empty",
        )

    requirements: list[str] = []
    conditions: list[str] = []
    uncertainty: list[str] = []
    low_conf = False
    section: str | None = None
    saw_structure = False

    def add(bucket: list[str], value: str, confidence: float) -> None:
        nonlocal low_conf
        item = " ".join(value.split()).strip(" \t.;:-•·▪▸►*")
        norm = normalize(item)
        if not item or len(item) < 3 or _SCAN_NOISE.fullmatch(norm):
            return
        if _EMAIL.search(item) or _NON_DETAIL_LINE.search(norm) or is_advertisement(item):
            return
        if confidence < _MIN_CONFIDENCE:
            low_conf = True
        if not any(normalize(existing) == norm for existing in bucket):
            bucket.append(item[:240])

    for line in lines:
        raw = line.text.strip()
        norm = normalize(raw)
        if _EMAIL.search(raw) or _NON_DETAIL_LINE.search(norm) or _ADDRESS_LABEL.search(raw):
            section = None
            continue
        req_match = _REQ_HEADING.match(raw)
        cond_match = _COND_HEADING.match(raw) if not req_match else None
        is_bullet = bool(_BULLET_PREFIX.match(raw))
        if req_match:
            saw_structure = True
            section = "req"
            inline = req_match[1].strip()
            for part in _split_items(re.sub(r"\.\s+(?=[A-ZÁÉÍÓÚÑ])", "; ", inline)):
                add(requirements, part, line.confidence)
            continue
        if cond_match:
            saw_structure = True
            section = "cond"
            inline = cond_match[1].strip()
            # Keep the heading label when the line is e.g. "Horario: Lunes a viernes 8 a 16".
            label_part = raw.split(":", 1)[0].strip() if ":" in raw else ""
            for part in _split_items(inline):
                item = f"{label_part}: {part}" if label_part and normalize(label_part) in {"horario", "horarios", "jornada", "modalidad", "turno", "zona", "lugar", "sueldo", "remuneracion", "disponibilidad"} else part
                add(conditions, item, line.confidence)
            continue
        if is_bullet:
            saw_structure = True
            clean_bullet = _BULLET_PREFIX.sub("", raw)
            if section == "cond" or (section is None and _COND_CUE.search(normalize(clean_bullet)) and not _REQ_CUE.search(normalize(clean_bullet))):
                add(conditions, clean_bullet, line.confidence)
            else:
                add(requirements, clean_bullet, line.confidence)
            continue
        if section == "req":
            if _COND_CUE.search(norm) and not _REQ_CUE.search(norm):
                add(conditions, raw, line.confidence)
            else:
                add(requirements, raw, line.confidence)
            continue
        if section == "cond":
            if _REQ_CUE.search(norm) and not _COND_CUE.search(norm):
                add(requirements, raw, line.confidence)
            else:
                add(conditions, raw, line.confidence)
            continue

    source_format = "structured" if (saw_structure and (requirements or conditions)) else "plain"
    if source_format == "plain":
        full_text = "\n".join(line.text for line in lines)
        min_conf = min(line.confidence for line in lines)
        for clause in re.split(r"[.;\n]+", full_text):
            piece = clause.strip()
            norm_piece = normalize(piece)
            if not piece or _EMAIL.search(piece) or _NON_DETAIL_LINE.search(norm_piece):
                continue
            if _REQ_CUE.search(norm_piece):
                add(requirements, piece, min_conf)
            if _COND_CUE.search(norm_piece):
                add(conditions, piece, min_conf)

    all_norm = normalize(" ".join(line.text for line in lines))
    if low_conf:
        uncertainty.append("Baja confianza OCR en requisitos o condiciones")
    if _AMBIGUOUS_REQUIREMENT.search(all_norm):
        uncertainty.append("Hay requisitos excluyentes o ambiguos para revisar")
    if _FULL_TIME.search(all_norm) and _PART_TIME.search(all_norm):
        uncertainty.append("Condiciones de jornada contradictorias")
    if not requirements and not conditions:
        uncertainty.append("No se identificaron requisitos ni condiciones explícitos")
    elif source_format == "plain":
        uncertainty.append("Extraído desde texto plano sin estructura de secciones")

    return NoticeDetails(
        requirements=tuple(requirements),
        conditions=tuple(conditions),
        uncertain=bool(uncertainty),
        uncertainty_reasons=tuple(uncertainty),
        source_format=source_format,
    )


def _extract(lines: tuple[Line, ...]) -> Notice:
    text = "\n".join(line.text for line in lines)
    if not text.strip():
        return Notice(text, reason="Sin texto legible")
    if is_advertisement(text):
        return Notice(text, reason="Publicidad")

    employer = next(
        (match[1].strip() for line in lines
         if (match := re.fullmatch(r"(?:empresa|empleador)\s*:\s*(.{1,90})", line.text, re.IGNORECASE))),
        "",
    )
    role = detect_role(lines, employer)
    subject, unclear_subject = _literal_subject(lines)
    normalized = normalize(text)
    explicit_emails, all_emails = _email_contacts(lines)
    hint, hint_evidence = email_suggestion(lines)
    channels = contact_channels(lines, bool(explicit_emails) or bool(hint))
    address = next((line.text for line in lines if _ADDRESS_LABEL.search(line.text)), "") or channels.address

    email = next(iter(explicit_emails)) if len(explicit_emails) == 1 else ""
    inferred = next(iter(all_emails)) if len(all_emails) == 1 else ""
    evidence, email_confidence = explicit_emails.get(email, ("", 0))
    reason = ""
    if _DEADLINE.search(normalized):
        reason = "Vigencia o cierre indicado en el aviso"
    elif _ONLY_PHYSICAL.search(normalized) or channels.physical_only:
        reason = "Entrega presencial"
    elif _OTHER_CHANNEL.search(normalized):
        reason = "Canal de postulación exclusivo indicado en el aviso"
    elif _NEGATED_APPLICATION.search(normalized):
        reason = "El destino para enviar el CV no está claro"
    elif len(explicit_emails) > 1 or len(all_emails) > 1:
        reason = "Hay más de un correo en el aviso"
    elif hint and hint != (email or inferred):
        reason = "Hay un correo que requiere verificar la arroba"
    elif not email and channels.whatsapp:
        reason = "Postulación por WhatsApp"
    elif not email:
        reason = "El destino para enviar el CV no está claro"
    elif unclear_subject:
        reason = "El asunto o la referencia requieren revisión"
    elif not role.profile:
        reason = "El puesto o perfil requiere revisión"
    elif _AMBIGUOUS_REQUIREMENT.search(normalized):
        reason = "Hay requisitos que requieren revisión"
    elif min(role.confidence, email_confidence) < _MIN_CONFIDENCE:
        reason = "OCR con baja confianza en el puesto o el correo"

    return Notice(
        text[:24000], role.title, employer, role.profile, email or inferred, channels.phone, channels.whatsapp,
        address, subject, evidence or hint_evidence, reason, not reason, channels.physical_only,
        hint if not all_emails else "",
    )


def extract_notice(first: tuple[Line, ...], second: tuple[Line, ...] | None = None) -> Notice:
    notice = _extract(first)
    if second is None:
        return notice
    alternative = _extract(second)
    if notice.reason == "Publicidad" or alternative.reason == "Publicidad":
        return notice if notice.reason == "Publicidad" else alternative
    if not notice.text:
        return replace(alternative, actionable=False, reason=alternative.reason or "El OCR no coincidió en ambas pasadas")
    if notice.actionable and (
        not alternative.actionable
        or (notice.email, notice.profile, normalize(notice.role), notice.subject, normalize(notice.employer))
        != (alternative.email, alternative.profile, normalize(alternative.role), alternative.subject, normalize(alternative.employer))
    ):
        return replace(notice, actionable=False, reason="El OCR no coincidió en ambas pasadas")
    if alternative.actionable and not notice.actionable:
        return replace(alternative, actionable=False, reason="El OCR no coincidió en ambas pasadas")
    if not notice.actionable and not alternative.actionable and (
        (not notice.email and alternative.email)
        or (not notice.phone and alternative.phone)
        or (not notice.role and alternative.role)
    ):
        notice = replace(
            notice,
            role=notice.role or alternative.role,
            profile=notice.profile or (alternative.profile if not notice.role else ""),
            email=notice.email or alternative.email,
            phone=notice.phone or alternative.phone,
            whatsapp=notice.whatsapp if notice.phone else alternative.whatsapp,
            address=notice.address or alternative.address,
            evidence=notice.evidence or alternative.evidence,
        )
    if notice.physical_only and read_channels(alternative.text).remote:
        notice = replace(notice, physical_only=False, reason="Canales de postulación por confirmar")
    if notice.email:
        return replace(notice, email_hint="")
    if not notice.email_hint and alternative.email_hint:
        return replace(notice, email_hint=alternative.email_hint, evidence=alternative.evidence)
    if notice.email_hint and alternative.email_hint and notice.email_hint != alternative.email_hint:
        return replace(notice, email_hint="", reason="El OCR produjo correos distintos")
    return notice


def review_stored_title(title: str, evidence: str) -> tuple[str, bool]:
    """Keep original identifiers and contacts separate from display corrections."""
    if title != "Puesto por identificar" and not _is_rejected_title(normalize(title), title) and not re.match(
        r"(?i)^incorporar\s+", title
    ):
        return title, False
    candidate = detect_role(_as_lines(evidence or title))
    return candidate.title or "Puesto por identificar", True
