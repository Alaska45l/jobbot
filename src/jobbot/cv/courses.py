"""Formación sugerida con fuentes de las instituciones que publican la oferta."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class SuggestedCourse:
    title: str
    institution: str
    source: str
    offering: str
    status: str = "sugerido"


CFL_402 = "CFL N.º 402 · Mar del Plata"
UTN_MDP = "UTN Facultad Regional Mar del Plata"
CFL_402_OFFER = "https://centro402.com.ar/"
UTN_PROGRAM = "https://mdp.utn.edu.ar/novedad/mar-del-plata-programa/"

COURSES = {
    "salon": SuggestedCourse(
        "Mozo/a básico", CFL_402, CFL_402_OFFER, "Oferta publicada para 2026",
    ),
    "barista": SuggestedCourse(
        "Barista básico", "UTHGRA / CFL N.º 405 · Mar del Plata",
        "https://www.trabajo.gba.gov.ar/ipfl/sites/default/files/orientaciones-pedagogicas/Barista.pdf",
        "Programa oficial de la Provincia de Buenos Aires. Próxima edición por confirmar",
    ),
    "caja": SuggestedCourse(
        "Cajero Administrativo Comercial", "UCIP · Mar del Plata",
        "https://www.ucip.org.ar/cursospre/cajero-administrativo-comercial/",
        "Ficha institucional",
    ),
    "ventas": SuggestedCourse(
        "Escuela de ventas: cómo convertirte en vendedor profesional", "UCIP · Mar del Plata",
        "https://www.ucip.org.ar/cursospre/ventas-en-accion-estrategias-para-vender-mas-y-mejor/",
        "Ficha institucional",
    ),
    "medico": SuggestedCourse(
        "Secretariado Médico", "UCIP · Mar del Plata",
        "https://www.ucip.org.ar/cursospre/secretariado-medico/", "Ficha institucional",
    ),
    "hotel": SuggestedCourse(
        "Recepcionista y Conserje de Hotel", CFL_402, CFL_402_OFFER,
        "Oferta publicada para 2026",
    ),
    "administracion": SuggestedCourse(
        "Auxiliar Administrativo", "UCIP · Mar del Plata",
        "https://www.ucip.org.ar/cursospre/auxiliar-administrativo/", "Ficha institucional",
    ),
    "excel": SuggestedCourse(
        "Planillas de Cálculo", UTN_MDP,
        "https://mdp.utn.edu.ar/curso/planillas-de-calculo/", "Modalidad a distancia",
    ),
    "calidad": SuggestedCourse(
        "Calidad, productividad, rentabilidad: de la receta al producto final", UTN_MDP,
        "https://mdp.utn.edu.ar/curso/calidad-productividad-rentabilidad-de-la-receta-al-producto-final/",
        "Ficha institucional",
    ),
    "bpm": SuggestedCourse(
        "Buenas Prácticas de Manufactura y Procedimientos Operativos de Saneamiento",
        "INTI · Campus Virtual",
        "https://www.inti.gob.ar/capacitaciones/curso/1927-buenas-practicas-de-manufactura-y-procedimientos-operativos-de-saneamiento-en-establecimientos-elaboradores-de-alimento-carnicos",
        "Aplicado a establecimientos elaboradores de alimentos cárnicos",
    ),
    "haccp": SuggestedCourse(
        "Análisis de peligros y puntos críticos de control (HACCP) en la industria láctea",
        "INTI · Regional Pampeana",
        "https://www.inti.gob.ar/capacitaciones/curso/1996-analisis-de-peligros-y-puntos-criticos-de-control-haccp-en-la-industria-lactea",
        "Modalidad a distancia. Realización sujeta a cupo",
    ),
    "qa": SuggestedCourse(
        "Quality Assurance desde cero (QA Testing)", "Mar del Plata Programa / UTN",
        UTN_PROGRAM, "Edición 2023. Próxima convocatoria por confirmar",
    ),
    "soporte": SuggestedCourse(
        "Actualización, Armado y Reparación de PC", UTN_MDP,
        "https://mdp.utn.edu.ar/curso/actualizacion-armado-y-reparacion-de-pc/",
        "Modalidad presencial. Edición publicada para 2026",
    ),
    "desarrollo": SuggestedCourse(
        "Desarrollador Full Stack", "Mar del Plata Programa / UTN",
        UTN_PROGRAM, "Edición 2023. Próxima convocatoria por confirmar",
    ),
}
