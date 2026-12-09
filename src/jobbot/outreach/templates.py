"""Email templates for ATICMA direct job application in Argentine Spanish."""

from __future__ import annotations

from jobbot.cv.profiles import PROFILES, get_profile


ASUNTOS_POR_PERFIL = {
    code: (
        f"Postulación - {profile.title} - Mar del Plata",
        f"{{nombre_empresa}} - Postulación para {profile.title}",
    )
    for code, profile in PROFILES.items()
}
ASUNTOS = tuple(asunto for asuntos in ASUNTOS_POR_PERFIL.values() for asunto in asuntos)

_APORTES = {
    "CV_Camarera": "atención de salón y coordinación de pedidos",
    "CV_Barista": "preparación de café, servicio de barra y atención de mostrador",
    "CV_Caja_Reposicion": "manejo de caja, reposición y control de mercadería",
    "CV_Atencion_Cliente": "atención al público, cobros y seguimiento de pedidos",
    "CV_FrontOffice": "atención de consultas, organización de agendas y apoyo administrativo",
    "CV_Recepcion_Sanitaria": "atención al público y organización de turnos y documentación",
    "CV_Recepcion_Hotelera": "atención en temporada y comunicación en inglés",
    "CV_BackOffice": "seguimiento de pedidos, control de stock y revisión de reportes",
    "CV_Ciencia": "control de insumos, registro de datos y detección de inconsistencias",
    "CV_IT_QA": "pruebas funcionales, reproducción de errores y documentación de incidencias",
    "CV_Soporte_IT": "soporte a usuarios, diagnóstico de equipos y resolución de incidencias",
    "CV_FullStack": "desarrollo de aplicaciones web con Go, PostgreSQL y TypeScript",
}


CUERPOS: tuple[str, ...] = (
    """\
Estimado equipo de {nombre_empresa}:

{linea_encaje}

Soy {nombre_remitente}, vivo en Mar del Plata. {detalle_perfil} \
{contexto_empresa}

Adjunto mi CV y quedo a disposición si consideran que mi perfil puede \
encajar en el equipo.

{firma}""",

    """\
Buenos días,

Soy {nombre_remitente}, de Mar del Plata, y les acerco mi candidatura \
espontánea para {nombre_empresa}.

{linea_encaje}

{detalle_perfil} {fortaleza_perfil}

Adjunto mi CV para que puedan evaluarlo. Quedo atenta a cualquier consulta.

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

Mi nombre es {nombre_remitente} y resido en Mar del Plata.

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

Adjunto mi CV para evaluación y quedo atenta.

{firma}""",
)


FIRMA_TEMPLATE: str = """\
{nombre_remitente}
Mar del Plata, Buenos Aires
Email: {email_remitente}"""


def normalizar_perfil_cv(perfil_cv: str | None) -> str:
    """Resuelve también los códigos usados en postulaciones anteriores."""
    return get_profile(perfil_cv).code


def asuntos_para_perfil(perfil_cv: str | None) -> tuple[str, ...]:
    return ASUNTOS_POR_PERFIL[normalizar_perfil_cv(perfil_cv)]


def _limpiar_rubro(rubro: str | None) -> str:
    if not rubro:
        return ""
    limpio = " ".join(rubro.split())
    if len(limpio) <= 90:
        return limpio
    return limpio[:87].rsplit(" ", 1)[0].rstrip(".,;:") + "..."


def contexto_empresa_para_perfil(perfil_cv: str | None, rubro: str | None) -> str:
    perfil = normalizar_perfil_cv(perfil_cv)
    if perfil == "CV_BackOffice":
        aporte = "orden y seguimiento de operaciones"
    elif perfil == "CV_Ciencia":
        aporte = "registro y análisis de información"
    elif perfil == "CV_IT_QA":
        aporte = "seguimiento de errores y documentación clara"
    else:
        aporte = _APORTES[perfil]
    rubro_limpio = _limpiar_rubro(rubro)
    if rubro_limpio:
        return f"Por su actividad en {rubro_limpio}, creo que puedo aportar en {aporte}."
    return f"Me interesa aportar en {aporte}."


def variables_email_para_perfil(
    perfil_cv: str | None,
    rubro: str | None,
) -> dict[str, str]:
    profile = get_profile(perfil_cv)
    return {
        "linea_encaje": f"Me postulo para búsquedas vinculadas con {profile.title.lower()}.",
        "detalle_perfil": profile.summary,
        "fortaleza_perfil": f"Puedo colaborar en {_APORTES[profile.code]}.",
        "contexto_empresa": contexto_empresa_para_perfil(profile.code, rubro),
    }
