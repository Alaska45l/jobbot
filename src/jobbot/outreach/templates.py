"""Email templates for ATICMA direct job application in Argentine Spanish."""

from __future__ import annotations

import re

from jobbot.cv.profiles import PROFILES, get_profile
from jobbot.cv.routing import palabras_en


ASUNTOS_POR_PERFIL = {
    code: (
        f"Postulación - {profile.title}",
        f"{{nombre_empresa}} - Postulación para {profile.title}",
    )
    for code, profile in PROFILES.items()
}
ASUNTOS = tuple(asunto for asuntos in ASUNTOS_POR_PERFIL.values() for asunto in asuntos)

CUERPOS: tuple[str, ...] = (
    """\
Estimado equipo de {nombre_empresa}:

{linea_encaje}

Soy {nombre_remitente}. {detalle_perfil} \
{contexto_empresa}

Adjunto mi CV y quedo a disposición si consideran que mi perfil puede \
encajar en el equipo.

{firma}""",

    """\
Buenos días,

Soy {nombre_remitente} y les acerco mi candidatura \
espontánea para {nombre_empresa}.

{linea_encaje}

{detalle_perfil} {fortaleza_perfil}

Adjunto mi CV para que puedan evaluarlo. Quedo a disposición para cualquier consulta.

{firma}""",

    """\
Hola equipo de {nombre_empresa},

Me presento: soy {nombre_remitente}. {linea_encaje}

{detalle_perfil}

{contexto_empresa}

Les adjunto mi CV en PDF. Muchas gracias por su tiempo.

{firma}""",

    """\
Buenas tardes,

Soy {nombre_remitente}. Me interesa presentar mi perfil para búsquedas \
actuales o futuras en {nombre_empresa}.

{linea_encaje}

{detalle_perfil}

Adjunto mi CV. Quedo a disposición para ampliar información.

{firma}""",

    """\
Estimados/as,

Mi nombre es {nombre_remitente}.

{linea_encaje}

{fortaleza_perfil} {detalle_perfil}

Si el perfil resulta relevante para {nombre_empresa}, con gusto podemos \
coordinar una entrevista.

{firma}""",

    """\
Hola,

Soy {nombre_remitente}. Les escribo para dejar mi postulación espontánea en \
{nombre_empresa}.

{linea_encaje}

{contexto_empresa} {detalle_perfil}

Adjunto mi CV y quedo a disposición para conversar.

{firma}""",
)


FIRMA_TEMPLATE: str = """\
{nombre_remitente}
Email: {email_remitente}"""


def normalizar_perfil_cv(perfil_cv: str | None) -> str:
    """Resuelve también los códigos usados en postulaciones anteriores."""
    return get_profile(perfil_cv).code


def asuntos_para_perfil(perfil_cv: str | None) -> tuple[str, ...]:
    return ASUNTOS_POR_PERFIL[normalizar_perfil_cv(perfil_cv)]


def detalle_para_correo(resumen: str, coincidencias: tuple[str, ...] = ()) -> str:
    """Usa frases completas del CV y evita reiterar coincidencias ya mencionadas."""
    frases = re.split(r"(?<=[.!?])\s+", " ".join(resumen.split()), maxsplit=2)
    detalle = frases[0] if len(frases[0]) <= 320 else ""
    if detalle and len(frases) > 1 and len(detalle) + len(frases[1]) < 320:
        detalle = f"{detalle} {frases[1]}"
    if detalle.startswith("Experiencia en "):
        detalle = f"Tengo {detalle[0].lower()}{detalle[1:]}"
    elif detalle.startswith(("Orientada a ", "Orientado a ")):
        detalle = f"Estoy {detalle[0].lower()}{detalle[1:]}"
    if detalle and detalle[-1] not in ".!?":
        detalle += "."

    faltantes = tuple(termino for termino in coincidencias if not palabras_en(detalle, (termino,)))[:2]
    if faltantes:
        foco = f"En el CV adjunto destaco {' y '.join(faltantes)}."
        return " ".join(part for part in (detalle, foco) if part)
    return detalle


def _limpiar_rubro(rubro: str | None) -> str:
    if not rubro:
        return ""
    limpio = " ".join(rubro.split())
    if len(limpio) <= 90:
        return limpio
    return limpio[:87].rsplit(" ", 1)[0].rstrip(".,;:") + "..."


def contexto_empresa_para_perfil(perfil_cv: str | None, rubro: str | None) -> str:
    rubro_limpio = _limpiar_rubro(rubro)
    if rubro_limpio:
        return f"Me interesa conocer sus búsquedas vinculadas con {rubro_limpio}."
    return ""


def variables_email_para_perfil(
    perfil_cv: str | None,
    rubro: str | None,
) -> dict[str, str]:
    profile = get_profile(perfil_cv)
    return {
        "linea_encaje": f"Me postulo para búsquedas vinculadas con {profile.title.lower()}.",
        "detalle_perfil": detalle_para_correo(profile.summary),
        "fortaleza_perfil": "",
        "contexto_empresa": contexto_empresa_para_perfil(profile.code, rubro),
    }
