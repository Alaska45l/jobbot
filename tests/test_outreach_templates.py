"""Outreach template tests."""

from jobbot.cv.profiles import PROFILES
from jobbot.outreach.templates import (
    ASUNTOS,
    ASUNTOS_POR_PERFIL,
    CUERPOS,
    asuntos_para_perfil,
    variables_email_para_perfil,
)


def test_template_counts_and_placeholders() -> None:
    assert len(ASUNTOS) >= 12
    assert len(CUERPOS) >= 6
    for cuerpo in CUERPOS:
        assert "{nombre_empresa}" in cuerpo
        assert "{nombre_remitente}" in cuerpo
        assert "{firma}" in cuerpo
        assert "{linea_encaje}" in cuerpo


def test_subjects_are_profile_aware() -> None:
    assert set(ASUNTOS_POR_PERFIL) == set(PROFILES)
    assert asuntos_para_perfil("CV_Tech") == ASUNTOS_POR_PERFIL["CV_IT_QA"]
    assert "QA Tester Junior" in asuntos_para_perfil("CV_IT_QA")[0]
    assert "Help Desk" in asuntos_para_perfil("CV_Soporte_IT")[0]
    assert "Atención al cliente y caja" in asuntos_para_perfil("CV_Manga_Anime")[0]
    assert "Back Office" in asuntos_para_perfil("CV_BackOffice")[0]
    assert "Control de calidad industrial" in asuntos_para_perfil("CV_Ciencia")[0]


def test_email_fragments_do_not_include_sensitive_outreach_terms() -> None:
    rendered = "\n".join(CUERPOS)
    fragments = variables_email_para_perfil("CV_IT_QA", "software")
    rendered += "\n".join(fragments.values())

    forbidden = ("LinkedIn", "JobBot", "scraping", "cold mailing", "envío automático")
    for term in forbidden:
        assert term.lower() not in rendered.lower()


def test_new_profile_email_includes_matching_pdf(tmp_path) -> None:
    import asyncio
    import shutil
    import subprocess

    import pytest

    from jobbot.outreach.mailer import ConfigSMTP, _construir_email
    from jobbot.scoring.engine import analizar_empresa

    if any(not shutil.which(tool) for tool in ("typst", "pdftotext")):
        pytest.skip("This integration check requires Typst and Poppler")

    config = ConfigSMTP("example.test", 587, "origen@example.test", "", "Candidata", "portfolio")
    result = analizar_empresa("<h1>Buscamos recepcionista para hotel</h1>")
    message, subject = asyncio.run(_construir_email(
        config, "destino@example.test", "Hotel de prueba", result.perfil_cv, "hotelería", set(),
    ))
    assert "Recepción hotelera" in subject
    assert "Web:" not in message.get_body().get_content()
    attachment, = message.iter_attachments()
    assert attachment.get_filename() == "CV_Candidata_Hotel_de_prueba.pdf"
    path = tmp_path / attachment.get_filename()
    path.write_bytes(attachment.get_payload(decode=True))
    assert "Recepción hotelera" in subprocess.check_output(
        ["pdftotext", path, "-"], text=True, encoding="utf-8",
    )
