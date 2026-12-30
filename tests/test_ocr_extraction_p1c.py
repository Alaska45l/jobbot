"""Synthetic P1-C evidence and regression tests for OCR and notice extraction.

Uses local Tesseract (spa+eng) on synthetic PNGs rendered in memory.
Never accesses external sites or real notices.
"""

from __future__ import annotations

import io
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont
import pytest

from jobbot.cit.extract import extract_details, extract_notice, review_stored_title
from jobbot.cit.ocr import Line, check_ocr, read_image


@pytest.mark.parametrize("fragment", [
    "contar con", "a domicilio", "Para incorporarse a nuestro", "Puestos disponibles",
    "lll ||| iii", "lIl | lIl", "Vacantes disponibles",
])
def test_stored_ocr_fragment_requires_title_review(fragment):
    assert review_stored_title(fragment, fragment) == ("Puesto por identificar", True)
    evidence = f"Puesto: {fragment}"
    assert review_stored_title(fragment, evidence) == ("Puesto por identificar", True)
    assert not extract_notice((Line(evidence, 95.0),)).role


@pytest.mark.parametrize("title", ["Vendedores disponibles", "QA", "CEO", "III", "ILL | III"])
def test_stored_ocr_keeps_occupations_and_acronyms(title):
    assert review_stored_title(title, "Se busca cocinero") == (title, False)


def test_home_service_phrase_keeps_complete_occupation():
    title = "Peluquera a domicilio"
    evidence = f"Puesto: {title}"
    assert review_stored_title(title, evidence) == (title, False)
    assert review_stored_title("a domicilio", evidence) == (title, True)
    assert extract_notice((Line(evidence, 95.0),)).role == title


def _ocr_ready() -> bool:
    try:
        check_ocr()
        return True
    except EnvironmentError:
        return False


def _font() -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    for path in (
        "/usr/share/fonts/TTF/BlexMonoNerdFont-Medium.ttf",
        "/usr/share/fonts/TTF/DejaVuSansMono.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",
    ):
        if Path(path).is_file():
            return ImageFont.truetype(path, 30)
    return ImageFont.load_default()


def _render_png(lines: list[str]) -> bytes:
    font = _font()
    img = Image.new("RGB", (1100, 120 + 52 * len(lines)), "white")
    draw = ImageDraw.Draw(img)
    y = 40
    for line in lines:
        draw.text((40, y), line, fill="black", font=font)
        y += 52
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


@pytest.mark.skipif(not _ocr_ready(), reason="Requires local Tesseract with spa+eng")
def test_real_tesseract_ocr_extraction_quality_and_safety():
    # 1) Complete synthetic notice with literal email.
    p1, p2 = read_image(_render_png([
        "BUSCAMOS BARISTA",
        "Empresa: Cafe Costa Sur",
        "Localidad: Mar del Plata",
        "Modalidad: Presencial",
        "Requisitos: Experiencia en maquina espresso y latte art",
        "Enviar CV a rrhh@example.com",
    ]))
    n1 = extract_notice(p1, p2)
    d1 = extract_details(p1)
    assert "barista" in n1.role.casefold()
    assert n1.employer == "Cafe Costa Sur"
    assert d1.requirements == ("Experiencia en maquina espresso y latte art",)
    assert d1.conditions == ("Modalidad: Presencial",)
    assert n1.email == "rrhh@example.com"
    assert n1.actionable is True
    assert n1.text.strip()

    # 2) Damaged "@" must NEVER be elevated to actionable dispatch email; stays email_hint.
    p1, p2 = read_image(_render_png([
        "Puesto: Cajera y repositora",
        "Empresa: Almacen Norte",
        "Enviar CV a seleccion (arroba) example.com",
    ]))
    n2 = extract_notice(p1, p2)
    assert "cajera" in n2.role.casefold()
    assert n2.employer == "Almacen Norte"
    assert n2.email == ""
    assert n2.email_hint == "seleccion@example.com"
    assert n2.actionable is False
    assert "arroba" in n2.reason.casefold()

    # 3) Real OCR damaged glyph "g" before provider domain stays hint only.
    p1, p2 = read_image(_render_png([
        "Puesto: Soporte IT",
        "Empresa: Mesa Demo",
        "Enviar CV a soporte g gmail.com",
    ]))
    n3 = extract_notice(p1, p2)
    assert n3.email == ""
    assert n3.actionable is False
    assert n3.email_hint in ("", "soporte@gmail.com")
    assert n3.text.strip()

    # 4) WhatsApp-only notice keeps normalized phone and never enables SMTP dispatch.
    p1, p2 = read_image(_render_png([
        "Se busca Camarera de salon",
        "Empresa: Bodegon Demo",
        "Enviar CV por WhatsApp al +54 9 223 5550199",
    ]))
    n4 = extract_notice(p1, p2)
    assert "camarera" in n4.role.casefold()
    assert n4.employer == "Bodegon Demo"
    assert n4.whatsapp is True
    assert n4.phone == "+5492235550199"
    assert n4.email == ""
    assert n4.actionable is False


def test_incomplete_ambiguous_non_job_and_physical_notices_never_invent_fields():
    # Incomplete notice keeps only evidenced fields.
    n_inc = extract_notice((Line("Puesto: Repositor", 95.0), Line("Jornada part time", 95.0)))
    assert n_inc.role == "Repositor"
    assert n_inc.employer == ""
    assert n_inc.email == ""
    assert n_inc.actionable is False
    assert "part time" in extract_details((Line("Puesto: Repositor", 95.0), Line("Jornada part time", 95.0))).conditions

    # Ambiguous multiple emails never pick one automatically.
    n_amb = extract_notice((
        Line("Buscamos QA Tester Junior", 95.0),
        Line("Empresa: Software Demo", 95.0),
        Line("Enviar CV a uno@example.com o dos@example.com", 95.0),
    ))
    assert n_amb.email == ""
    assert n_amb.actionable is False
    assert "más de un correo" in n_amb.reason.casefold()

    # Non-job commercial promo yields no role/employer/email and is non-actionable.
    n_ad = extract_notice((
        Line("PROMO 2x1 EN CAFE Y MEDIALUNAS", 95.0),
        Line("Solo por hoy en nuestro local. Segui nuestras redes.", 95.0),
    ))
    assert n_ad.role == ""
    assert n_ad.employer == ""
    assert n_ad.email == ""
    assert n_ad.actionable is False

    # Physical-only delivery preserves street address and never enables SMTP dispatch.
    n_phys = extract_notice((
        Line("Se busca Ayudante de cocina", 95.0),
        Line("Presentar CV en persona en Av. Colon 1234", 95.0),
        Line("Localidad: Mar del Plata", 95.0),
    ))
    assert n_phys.role == "Ayudante de cocina"
    assert n_phys.physical_only is True
    assert "1234" in n_phys.address
    assert n_phys.actionable is False
