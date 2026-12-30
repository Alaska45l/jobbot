"""Explain compatibility using only observed vacancy data and local preferences."""

from __future__ import annotations

from hashlib import sha256
import json
import math
import re

from .matching import fold, role_key

DEFAULT_ROLES = ("caja", "reposición", "atención al cliente", "administración", "comercial")
WEIGHTS = {
    "puesto": 25, "experiencia": 10, "habilidades": 10, "localidad": 15,
    "jornada": 8, "modalidad": 5, "antiguedad": 4, "obligatorios": 10,
    "canal": 3, "vigencia": 7, "disponibilidad": 3,
}
_PREFERENCES = ("roles", "skills", "shifts", "modalities", "availability", "channels")
_FACTORS = {"cumplido": 1, "deseable": 0.5, "desconocido": 0, "incompatible": 0}
_ROLE_TERMS = {
    "caja": ("caja",),
    "reposicion": ("reposicion", "repositor", "repositores", "repositora", "repositoras"),
    "atencion al cliente": ("atencion al cliente", "atencion al publico", "servicio al cliente"),
    "administracion": (
        "administracion", "administrativo", "administrativos", "administrativa", "administrativas",
    ),
    "comercial": ("comercial", "venta", "ventas", "vendedor", "vendedores", "vendedora", "vendedoras"),
}


def _clean(value, limit=160):
    if not isinstance(value, str) or len(value) > limit or any(
        not (char.isprintable() or char.isspace()) for char in value
    ):
        raise ValueError("Texto de perfil inválido.")
    return " ".join(value.split())


def normalize_profile(data: dict, *, previous: dict | None = None) -> dict:
    if not isinstance(data, dict) or data.keys() - {
        *_PREFERENCES, "city", "experience_months", "weights", "max_age_days",
    }:
        raise ValueError("Campos de perfil inválidos.")
    profile = dict.fromkeys(_PREFERENCES, ())
    profile.update(
        city="Mar del Plata", roles=DEFAULT_ROLES, experience_months=None,
        weights=WEIGHTS, max_age_days=30,
    )
    for source in (previous or {}, data):
        profile.update({key: value for key, value in source.items() if key != "weights"})
        if "weights" in source:
            weights = source["weights"]
            if not isinstance(weights, dict) or weights.keys() - WEIGHTS.keys():
                raise ValueError("Criterios de peso inválidos.")
            profile["weights"] = {**profile["weights"], **weights}

    for key in _PREFERENCES:
        values = profile[key]
        if not isinstance(values, (list, tuple)) or len(values) > 100:
            raise ValueError("Preferencias de perfil inválidas.")
        profile[key] = list(dict.fromkeys(filter(None, map(_clean, values))))
    profile["city"] = _clean(profile["city"])
    for field, allow_unknown, limit in (("experience_months", True, 1200), ("max_age_days", False, 3650)):
        value = profile[field]
        if not (allow_unknown and value is None) and (type(value) is not int or not 0 <= value <= limit):
            raise ValueError("Edad del aviso o experiencia fuera de rango.")
    for value in profile["weights"].values():
        if type(value) not in (int, float) or not 0 <= value <= 100 or not math.isfinite(value):
            raise ValueError("Cada peso debe estar entre 0 y 100.")
    profile["weights"] = dict(profile["weights"])
    return profile


def profile_version(profile: dict) -> str:
    values = json.dumps(profile, sort_keys=True, ensure_ascii=False).encode()
    return sha256(values).hexdigest()[:16]


def _contains(value: str, term: str) -> bool:
    return bool(term and re.search(r"(?<!\w)" + re.escape(term) + r"(?!\w)", value))


def rank(item: dict, profile: dict) -> dict:
    reasons = []
    points = 0
    used_weight = 0
    covered_weight = 0

    def record(criterion, status, detail, *, active=True):
        nonlocal points, used_weight, covered_weight
        reasons.append({"criterion": criterion, "status": status, "detail": detail})
        if active:
            weight = profile["weights"][criterion]
            used_weight += weight
            points += weight * _FACTORS[status]
            if status != "desconocido":
                covered_weight += weight

    def compare(criterion, observed, preferred, match):
        if not observed:
            record(criterion, "desconocido", "El aviso no informa este dato.", active=bool(preferred))
        elif not preferred:
            record(criterion, "deseable", "Dato informado sin preferencia configurada.", active=False)
        else:
            record(criterion, "cumplido" if match else "incompatible", ", ".join(observed))

    origins = item.get("origins", [])
    title = role_key(item.get("role", ""))
    options = [role_key(value) for value in profile["roles"]]
    explicit_roles = [value for value in options if value != "sin experiencia"]
    observed_months = {
        origin["experience_months"] for origin in origins
        if type(origin.get("experience_months")) is int
    }
    observes_zero_experience = observed_months == {0}
    role_matches = any(
        any(_contains(title, term) for term in _ROLE_TERMS.get(option, (option,)))
        for option in explicit_roles
    )
    if options == ["sin experiencia"] and not observed_months:
        record("puesto", "desconocido", "No hay evidencia sobre experiencia inicial.")
    else:
        compare("puesto", [item["role"]] if title else [], options,
                role_matches or ("sin experiencia" in options and observes_zero_experience))

    experience = profile["experience_months"]
    if len(observed_months) != 1:
        record("experiencia", "desconocido", "Experiencia requerida no informada o contradictoria.")
    else:
        months = next(iter(observed_months))
        qualifies = months == 0 or (experience is not None and experience >= months)
        status = "cumplido" if qualifies else ("desconocido" if experience is None else "incompatible")
        record("experiencia", status, f"Experiencia indicada: {months} meses.")

    def observed_values(field):
        return list(dict.fromkeys(value for origin in origins for value in origin.get(field, [])))

    skills = {fold(value) for value in profile["skills"]}
    desired = observed_values("skills")
    if desired and skills and any(fold(value) in skills for value in desired):
        record("habilidades", "deseable", "Coinciden: " + ", ".join(v for v in desired if fold(v) in skills))
    elif desired and skills:
        record("habilidades", "incompatible", "Habilidades indicadas: " + ", ".join(desired))
    else:
        record("habilidades", "desconocido", "Faltan habilidades explícitas en el aviso o el perfil.")

    mandatory = observed_values("mandatory")
    unknown = observed_values("requirements")
    experience_reason = next(reason for reason in reasons if reason["criterion"] == "experiencia")
    if experience_reason["status"] == "incompatible":
        required_status, required_detail = "incompatible", experience_reason["detail"]
    elif mandatory and skills and any(fold(value) not in skills for value in mandatory):
        required_status, required_detail = "incompatible", "Faltan: " + ", ".join(
            value for value in mandatory if fold(value) not in skills
        )
    elif (mandatory and not skills) or unknown or experience_reason["status"] == "desconocido":
        required_status, required_detail = "desconocido", "Revisar requisitos sin verificar."
    else:
        required_status, required_detail = "cumplido", "Los requisitos explícitos evaluables coinciden."
    record("obligatorios", required_status, required_detail)

    for criterion, field, preferred in (
        ("localidad", "location", [profile["city"]] if profile["city"] else []),
        ("jornada", "shift", profile["shifts"]),
        ("modalidad", "modality", profile["modalities"]),
        ("canal", "channels", profile["channels"]),
        ("disponibilidad", "availability", profile["availability"]),
    ):
        if field in ("channels", "availability"):
            values = observed_values(field)
            match = bool({fold(v) for v in values} & {fold(v) for v in preferred})
        else:
            values = list(dict.fromkeys(origin[field] for origin in origins if origin.get(field)))
            allowed = {fold(v) for v in preferred}
            if len({fold(v) for v in values}) > 1:
                record(criterion, "desconocido", "Las fuentes informan valores distintos.", active=bool(preferred))
                continue
            match = any(
                fold(value) in allowed or (criterion == "localidad" and any(
                    _contains(fold(value), city) for city in allowed
                ))
                for value in values
            )
        compare(criterion, values, preferred, match)

    days = item.get("first_published_days", item.get("days"))
    if days is None or days < 0:
        record("antiguedad", "desconocido", "Fecha de publicación sin confirmar.")
    else:
        record("antiguedad", "cumplido" if days <= profile["max_age_days"] else "incompatible",
               f"Primera publicación observada: hace {days} días.")

    validity = item.get("status")
    record("vigencia", {"Vigente": "cumplido", "Vencida": "incompatible"}.get(validity, "desconocido"),
           validity or "Sin confirmar.")
    return {
        "score": round(100 * points / used_weight) if used_weight else None,
        "reasons": reasons,
        "score_coverage": round(100 * covered_weight / used_weight) if used_weight else None,
        "score_blocked": required_status == "incompatible" or validity == "Vencida",
        "score_version": 1,
    }
