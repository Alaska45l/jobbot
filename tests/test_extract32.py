"""Focused tests for JobBot 3.2 CIT role extraction, two-pass handling, and details."""

from __future__ import annotations

from dataclasses import asdict

import pytest

from jobbot.cit.extract import (
    Notice,
    NoticeDetails,
    detect_role,
    extract_details,
    extract_notice,
)
from jobbot.cit.ocr import Line


def _lines(text: str, confidence: float = 95.0) -> tuple[Line, ...]:
    return tuple(Line(row.strip(), confidence) for row in text.splitlines() if row.strip())


def test_vendedor_ambulante_single_and_multiline_and_two_pass():
    single = "BUSCAMOS @ | VENDEDORES/AS T Para venta ambulante de budines\nWhatsApp: +54 9 223 555 0144"
    notice = extract_notice(_lines(single), _lines(single))
    assert notice.role == "Vendedor/a ambulante"
    assert notice.phone == "+5492235550144"
    assert notice.whatsapp is True
    assert not notice.actionable

    multi = "BUSCAMOS @\n| VENDEDORES/AS T\nPara venta ambulante de budines\nEnviar CV a ventas@example.com"
    notice_multi = extract_notice(_lines(multi))
    assert notice_multi.role == "Vendedor/a ambulante"
    assert notice_multi.email == "ventas@example.com"
    assert not notice_multi.actionable

    # Two-pass recovery when pass 1 missed the headline but pass 2 read it cleanly
    noisy_first = _lines("BUSCAMOS @\n£\nEnviar CV a ventas@example.com")
    clean_second = _lines(multi)
    recovered = extract_notice(noisy_first, clean_second)
    assert recovered.role == "Vendedor/a ambulante"
    assert recovered.email == "ventas@example.com"
    assert not recovered.actionable


def test_incorporar_enfermera_profesional_preserves_contacts():
    text = (
        "Incorporar ENFERMERA PROFESIONAL\n"
        "Requisitos:\n"
        "- Matrícula habilitante\n"
        "- Experiencia en internación\n"
        "Enviar CV a salud@example.com"
    )
    notice = extract_notice(_lines(text), _lines(text))
    assert notice.role == "ENFERMERA PROFESIONAL"
    assert notice.profile == ""
    assert notice.email == "salud@example.com"
    assert not notice.actionable
    assert notice.reason == "El puesto o perfil requiere revisión"


@pytest.mark.parametrize(
    "text",
    [
        "@",
        "£",
        "| @ £ |",
        "BUSCAMOS @",
        "BUSCAMOS £",
        "Full time",
        "Part time",
        "Jornada completa",
        "Media jornada",
        "Turno mañana",
        "Horarios rotativos",
        "Disponibilidad horaria",
        "Buena presencia",
        "Proactivo",
        "Responsable",
        "Trabajo en equipo",
        "Mayor de 21 años",
        "Con experiencia",
        "Sin experiencia",
        "Secundario completo",
        "Urgente",
        "Mar del Plata",
        "BUSCAMOS\nJornada completa\nBuena presencia",
        "BUSCAMOS\n@\n£",
        "rrhh@example.com",
    ],
)
def test_rejects_noise_shifts_and_traits_as_titles(text: str):
    assert detect_role(_lines(text)).title == ""


def test_headline_kept_when_followed_by_shifts_and_traits():
    text = "BUSCAMOS Barista\nTurno mañana\nJornada parcial\nBuena presencia\nResponsable\nEnviar CV a cafe@example.com"
    notice = extract_notice(_lines(text), _lines(text))
    assert notice.role == "Barista"
    assert notice.profile == "CV_Barista"
    assert notice.email == "cafe@example.com"
    assert notice.actionable is True


def test_two_pass_conflicts_and_storage_contract_preserved():
    first = _lines("Buscamos Barista\nEnviar CV a cafe@example.com")
    conflict = _lines("Buscamos Cajera\nEnviar CV a cafe@example.com")
    res = extract_notice(first, conflict)
    assert not res.actionable
    assert res.reason == "El OCR no coincidió en ambas pasadas"
    assert res.email == "cafe@example.com"

    # Existing Notice storage contract fields are unchanged
    expected_fields = {
        "text", "role", "employer", "profile", "email", "phone", "whatsapp",
        "address", "subject", "evidence", "reason", "actionable", "physical_only", "email_hint",
    }
    assert set(asdict(res).keys()) == expected_fields
    assert isinstance(res, Notice)


def test_extract_details_structured_lines():
    lines = _lines(
        "Buscamos Cajera\n"
        "Requisitos:\n"
        "- Secundario completo\n"
        "- Manejo de caja y POS\n"
        "Condiciones:\n"
        "- Jornada parcial\n"
        "Horario: Lunes a viernes de 9 a 13 hs\n"
        "Enviar CV a tienda@example.com\n"
        "Dirección: Av. Colón 1234"
    )
    details = extract_details(lines)
    assert isinstance(details, NoticeDetails)
    assert details.source_format == "structured"
    assert "Secundario completo" in details.requirements
    assert "Manejo de caja y POS" in details.requirements
    assert "Jornada parcial" in details.conditions
    assert any("Lunes a viernes" in c for c in details.conditions)
    assert all("tienda@example.com" not in item for item in details.requirements + details.conditions)
    assert details.uncertain is False
    assert details.uncertainty_reasons == ()


def test_extract_details_plain_text_fallback_and_uncertainty():
    # Legacy plain-text notice stored in SQLite (str)
    plain = (
        "Buscamos repositor con experiencia comprobable y secundario completo. "
        "Jornada completa, modalidad presencial en Mar del Plata. "
        "Enviar CV a deposito@example.com"
    )
    details = extract_details(plain)
    assert details.source_format == "plain"
    assert details.requirements
    assert details.conditions
    assert details.uncertain is True
    assert any("texto plano" in r.lower() for r in details.uncertainty_reasons)

    # Empty text
    empty = extract_details("")
    assert empty.source_format == "empty"
    assert empty.uncertain is True
    assert "Sin texto legible" in empty.uncertainty_reasons

    # Low OCR confidence flags uncertainty
    low_conf = _lines("Requisitos:\n- Secundario completo\nCondiciones:\n- Jornada parcial", confidence=70.0)
    low = extract_details(low_conf)
    assert low.uncertain is True
    assert any("baja confianza" in r.lower() for r in low.uncertainty_reasons)

    # Contradictory schedule flags uncertainty
    conflict = _lines("Requisitos:\n- Experiencia previa\nCondiciones:\n- Full time\n- Media jornada")
    conf_details = extract_details(conflict)
    assert conf_details.uncertain is True
    assert any("contradictorias" in r.lower() for r in conf_details.uncertainty_reasons)

    # Ambiguous / mandatory requirement flags uncertainty
    amb = _lines("Requisitos:\n- Experiencia excluyente\n- CV con foto\nCondiciones:\n- Jornada parcial")
    amb_details = extract_details(amb)
    assert amb_details.uncertain is True
    assert any("excluyentes" in r.lower() for r in amb_details.uncertainty_reasons)

    # No details found flags uncertainty
    bare = extract_details("Buscamos personal")
    assert bare.requirements == ()
    assert bare.conditions == ()
    assert bare.uncertain is True
