"""CV builder and PDF regression tests."""

import asyncio
import shutil
import subprocess
from dataclasses import replace
from datetime import date, timedelta
from xml.etree import ElementTree

import pytest

from jobbot.cv import profiles
from jobbot.cv.builder import (
    _emphasize_keywords,
    _format_sections,
    _typst_string,
    _render_markers,
)
from jobbot.cv.builder import compilar_cv_dinamico
from jobbot.cv.profiles import CONTACT, PROFILES, PROFILE_ALIASES, Entry, get_profile


def test_typst_string_escapes_quotes() -> None:
    assert _typst_string('API "REST"') == r'"API \"REST\""'


def test_render_markers_replaces_only_original_markers() -> None:
    assert _render_markers(
        "Hola {{ EMPRESA }} {{ PERFIL }}",
        {"EMPRESA": "{{ PERFIL }}", "PERFIL": "QA"},
    ) == "Hola {{ PERFIL }} QA"


def test_emphasis_prefers_whole_phrases_and_highlights_each_once() -> None:
    render = _emphasize_keywords(("SQL", "SQL en PostgreSQL", "Go"))
    first = render("SQL en PostgreSQL, Google Workspace y Go.")
    second = render("Go y SQL.")
    assert '#strong(text("SQL en PostgreSQL"))' in first
    assert '#strong(text("Go"))' in first
    assert first.count("#strong(") == 2
    assert '#strong(text("Go"))' not in second
    assert '#strong(text("SQL"))' in second


def test_profile_codes_and_legacy_aliases() -> None:
    assert set(PROFILES) == {
        "CV_Camarera", "CV_Barista", "CV_Caja_Reposicion", "CV_Atencion_Cliente",
        "CV_FrontOffice", "CV_Recepcion_Sanitaria", "CV_Recepcion_Hotelera",
        "CV_BackOffice", "CV_Ciencia", "CV_IT_QA", "CV_Soporte_IT", "CV_FullStack",
    }
    assert all(get_profile(alias).code == code for alias, code in PROFILE_ALIASES.items())
    assert get_profile("CV_Manga_Anime").code == "CV_Atencion_Cliente"
    assert get_profile("CV_Administracion").code == "CV_Atencion_Cliente"
    assert get_profile(None).code == "CV_IT_QA"


requires_pdf_tools = pytest.mark.skipif(
    any(not shutil.which(command) for command in ("typst", "pdfinfo", "pdftotext")),
    reason="PDF integration checks require Typst and Poppler",
)


def _compile_pdf(tmp_path, code: str):
    pdf = tmp_path / f"{code}.pdf"
    pdf.write_bytes(asyncio.run(compilar_cv_dinamico("Empresa de prueba", [], code)))
    return pdf


def _pdf_tool(command: str, *args) -> str:
    return subprocess.check_output([command, *args], text=True, encoding="utf-8")


@requires_pdf_tools
@pytest.mark.parametrize("code", PROFILES)
def test_cv_pdf_content_layout_and_links(tmp_path, monkeypatch, code: str) -> None:
    profile = replace(
        PROFILES[code],
        experience=(Entry("Práctica demostrativa", detail="Ejemplo sintético", points=("Atención de consultas",)),),
        education=(Entry("Formación de ejemplo"),),
        projects=(Entry("Proyecto de ejemplo", url="https://example.test/proyecto"),),
    )
    monkeypatch.setitem(PROFILES, code, profile)
    pdf = _compile_pdf(tmp_path, code)
    content = _pdf_tool("pdftotext", "-raw", pdf, "-")
    text = " ".join(content.split())
    assert profile.title in text
    assert CONTACT["email"] in text
    assert "EDUCACIÓN" in text
    assert r"\@" not in text
    assert "\ufffd" not in text
    assert "Página 1" not in text
    assert "{{ " not in text
    assert all(entry.name in text for entry in profile.experience)
    assert "DEMOSTRACIÓN" in text

    info = _pdf_tool("pdfinfo", "-url", pdf)
    links = {line.split(maxsplit=2)[2] for line in info.splitlines()[1:]}
    expected = {f"mailto:{CONTACT['email']}"}
    if profile.show_portfolio:
        expected.add(f"https://{CONTACT['portfolio']}")
    if profile.show_github:
        expected.add(f"https://{CONTACT['github']}")
    expected.update(project.url for project in profile.projects if project.url)
    assert links == expected

    document = ElementTree.fromstring(_pdf_tool("pdftotext", "-bbox", pdf, "-"))
    pages = document.findall(".//{*}page")
    assert len(pages) == 1
    page = pages[0]
    width, height = float(page.attrib["width"]), float(page.attrib["height"])
    assert all(
        0 < float(word.attrib["xMin"]) < float(word.attrib["xMax"]) < width
        and 0 < float(word.attrib["yMin"]) < float(word.attrib["yMax"]) < height
        for word in page.findall("{*}word")
    )

@requires_pdf_tools
def test_mailto_encodes_uri_separately_from_visible_email(tmp_path, monkeypatch) -> None:
    email = "prueba+cv#mdp@example.test"
    monkeypatch.setitem(CONTACT, "email", email)
    pdf = _compile_pdf(tmp_path, "CV_Barista")
    assert email in _pdf_tool("pdftotext", pdf, "-")
    assert "mailto:prueba+cv%23mdp@example.test" in _pdf_tool("pdfinfo", "-url", pdf)


@requires_pdf_tools
def test_experience_block_moves_together_to_next_page(tmp_path, monkeypatch) -> None:
    code = "CV_Camarera"
    profile = PROFILES[code]
    experience = (
        Entry("Primera experiencia", points=tuple(f"Primer punto {i}" for i in range(29))),
        Entry("Segunda experiencia", points=tuple(f"Segundo punto {i}" for i in range(12))),
    )
    monkeypatch.setitem(PROFILES, code, replace(profile, experience=experience))
    pdf = _compile_pdf(tmp_path, code)
    pages = _pdf_tool("pdftotext", pdf, "-").split("\f")
    assert len(pages) == 3  # Poppler agrega un separador después de la última página.
    assert "Primera experiencia" in pages[0] and "Primer punto 28" in pages[0]
    assert "Segunda experiencia" in pages[1] and "Segundo punto 11" in pages[1]
    assert "Segunda experiencia" not in pages[0]
    assert "Página 1 de 2" in pages[0]
    assert "Página 2 de 2" in pages[1]


@requires_pdf_tools
@pytest.mark.parametrize("days_remaining,visible", ((None, False), (-1, False), (30, True)))
def test_food_certificate_requires_validity(tmp_path, monkeypatch, days_remaining, visible) -> None:
    expires = date.today() + timedelta(days=days_remaining) if days_remaining is not None else None
    monkeypatch.setattr(profiles, "CARNET_MANIPULACION_VENCE", expires)
    pdf = _compile_pdf(tmp_path, "CV_Barista")
    assert (profiles.CARNET_MANIPULACION in _pdf_tool("pdftotext", pdf, "-")) is visible


def test_optional_responsible_report_requires_evidence_and_relevance(monkeypatch) -> None:
    profile = PROFILES["CV_IT_QA"]
    assert profiles.REPORTE_RESPONSABLE not in _format_sections(profile, ["seguridad"], "")
    monkeypatch.setattr(profiles, "REPORTE_RESPONSABLE_REFERENCIA", "Constancia de recepción")
    assert profiles.REPORTE_RESPONSABLE not in _format_sections(profile, ["QA manual"], "")
    assert profiles.REPORTE_RESPONSABLE in _format_sections(profile, ["seguridad"], "")


def test_private_profile_loader_does_not_expose_invalid_data(tmp_path):
    import json

    path = tmp_path / "candidate.json"
    payload = {
        "version": 1,
        "contacto": {"nombre": "Candidata de prueba", "email": "candidata@example.test"},
        "perfiles": [{"code": "CV_Barista", "title": "Barista", "skills": ["Café filtrado"]}],
    }
    path.write_text(json.dumps(payload), encoding="utf-8")
    path.chmod(0o600)
    contact, catalog, expiry, reference = profiles.load_candidate(path)
    assert contact["nombre"] == "Candidata de prueba"
    assert tuple(catalog) == ("CV_Barista",)
    assert catalog["CV_Barista"].skills == ("Café filtrado",)
    assert expiry is reference is None

    payload["carnet_vence"] = "dato confidencial inválido"
    path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="Configuración del candidato inválida") as error:
        profiles.load_candidate(path)
    assert "dato confidencial" not in str(error.value)


def test_typst_is_killed_and_reaped_on_cancel(monkeypatch):
    from jobbot.cv import builder

    async def run():
        running = asyncio.Event()
        finished = asyncio.Event()

        class Process:
            killed = False
            reaped = False

            async def wait(self):
                running.set()
                await finished.wait()
                self.reaped = True

            def kill(self):
                self.killed = True
                finished.set()

        process = Process()

        async def start(*args, **kwargs):
            return process

        async def verify():
            pass

        monkeypatch.setattr(builder, "_verificar_typst", verify)
        monkeypatch.setattr(asyncio, "create_subprocess_exec", start)
        task = asyncio.create_task(compilar_cv_dinamico("Prueba", [], "CV_Barista"))
        await asyncio.wait_for(running.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 2)
        assert process.killed and process.reaped

    asyncio.run(run())
