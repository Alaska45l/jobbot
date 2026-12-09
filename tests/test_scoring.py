"""Scoring smoke tests."""

import pytest

from jobbot.aticma.router import derive_puesto_objetivo, route_company_to_cv
from jobbot.cv.profiles import PROFILES
from jobbot.scraper.extractor import analyze_company_html
from jobbot.scoring.engine import analizar_empresa


def test_scoring_returns_result_for_empty_site() -> None:
    result = analizar_empresa("", dominio="example.com")
    assert result.perfil_cv in {"CV_IT_QA", "CV_BackOffice", "CV_Ciencia"}


def test_scoring_assigns_hybrid_for_mixed_ops_and_it() -> None:
    html = """
    <html><body>
      Empresa de logística con departamento de sistemas, soporte técnico,
      automatización de procesos, redes TCP/IP, administración e inventario.
      <a href="mailto:rrhh@example.com">rrhh@example.com</a>
    </body></html>
    """
    result = analizar_empresa(html, dominio="example.com")
    assert result.perfil_cv == "CV_Ciencia"


def test_scoring_ignores_linkedin_contacts() -> None:
    html = """
    <html><body>
      Empresa de software en Mar del Plata.
      <a href="mailto:rrhh@example.com">rrhh@example.com</a>
      <a href="https://www.linkedin.com/company/example">LinkedIn</a>
      <a href="https://www.linkedin.com/in/recruiter-example">Recruiter</a>
    </body></html>
    """
    result = analizar_empresa(html, dominio="example.com")
    assert result.contactos
    assert {contacto.tipo for contacto in result.contactos} <= {"RRHH", "General", "WhatsApp"}


@pytest.mark.parametrize(("vacancy", "code"), (
    ("Buscamos camarera de salón", "CV_Camarera"),
    ("Se busca barista con experiencia en espresso", "CV_Barista"),
    ("Buscamos cajera y repositora", "CV_Caja_Reposicion"),
    ("Vacante para atención al público y caja", "CV_Atencion_Cliente"),
    ("Buscamos recepcionista para estudio contable", "CV_FrontOffice"),
    ("Clínica local: buscamos recepcionista", "CV_Recepcion_Sanitaria"),
    ("Incorporamos recepcionista para hotel", "CV_Recepcion_Hotelera"),
    ("Buscamos analista de back office", "CV_BackOffice"),
    ("Se busca auxiliar de control de calidad industrial", "CV_Ciencia"),
    ("Buscamos QA Tester Junior", "CV_IT_QA"),
    ("Buscamos soporte IT para mesa de ayuda", "CV_Soporte_IT"),
    ("Buscamos desarrolladora full-stack", "CV_FullStack"),
    ("Automatización de recepción sanitaria. Buscamos desarrolladora full stack.", "CV_FullStack"),
))
def test_new_vacancies_route_through_both_pipelines(vacancy: str, code: str) -> None:
    html = f"<html><body><h1>{vacancy}</h1></body></html>"
    assert analizar_empresa(html).perfil_cv == code
    extracted = analyze_company_html(html)
    assert route_company_to_cv(
        "Comercio local", "Empresa de prueba", scraped_job_profile=extracted.job_profile,
    ) == code
    assert derive_puesto_objetivo(code) == PROFILES[code].title


def test_router_keeps_sector_fallbacks_and_legacy_titles() -> None:
    assert route_company_to_cv("Agro y biotecnología vegetal", "Empresa de prueba") == "CV_Ciencia"
    assert route_company_to_cv("Consultoría de marketing y CRM", "Empresa de prueba") == "CV_BackOffice"
    assert route_company_to_cv("Empresa local", "Empresa de prueba") == "CV_IT_QA"
    assert derive_puesto_objetivo("CV_Tech") == "QA Tester Junior"


def test_job_opening_takes_precedence_over_company_page_title() -> None:
    html = """
    <head><title>Servicios de recepción hotelera</title></head>
    <body><h1>Buscamos QA Tester Junior para validar nuestra plataforma</h1></body>
    """
    assert analizar_empresa(html).perfil_cv == "CV_IT_QA"
    assert analyze_company_html(html).job_profile == "CV_IT_QA"
