import asyncio
import json

import pytest

from jobbot.aticma import pipeline
from jobbot.aticma.loader import import_aticma_to_db, parse_aticma_json
from jobbot.db import manager as db
from jobbot.scraper.engine import EstadoSitio, Sitio


@pytest.fixture
def catalogo(tmp_path):
    with db.usar_base(tmp_path / "catalog.sqlite"):
        db.init_db()
        yield


def test_directorio_malformado_continua_y_no_confunde_identidades(catalogo, tmp_path, monkeypatch):
    path = tmp_path / "socios.md"
    rows = [
        None,
        {"empresa": None},
        {"empresa": "A B", "sitio_web": ["https://ignored.example"]},
        {"empresa": "AB", "sitio_web": "https://linkedin.com/company/example"},
        {"empresa": "Identidad web", "sitio_web": "https://www.organizacion.example/carreras?tracking=123",
         "email": "info@organizacion.example"},
        {"empresa": "Otro", "email": "Ventas <sales@otro.example>"},
    ]
    path.write_text("# Socios\n\n```json\n" + json.dumps(rows) + "\n```\n", encoding="utf-8")
    monkeypatch.setenv("ATICMA_FILE", str(path))

    result = import_aticma_to_db()
    assert result == {"imported": 4, "contacts": 1, "skipped": 2, "invalid_fields": 3}
    with db.get_connection() as connection:
        identities = connection.execute("SELECT nombre, dominio FROM empresas ORDER BY id").fetchall()
        contacts = connection.execute("SELECT email_o_link, tipo FROM contactos").fetchall()
    assert identities[0]["dominio"] != identities[1]["dominio"]
    assert all(row["dominio"].endswith(".local") for row in identities[:2])
    row = db.get_empresa_by_dominio("organizacion.example")
    assert row is not None
    assert row["origen_url"] == "https://www.organizacion.example/carreras"
    assert [tuple(contact) for contact in contacts] == [("info@organizacion.example", "General")]


def test_directorio_rechaza_raiz_invalida(tmp_path):
    path = tmp_path / "socios.json"
    path.write_text('{"empresa":"Objeto individual"}', encoding="utf-8")
    with pytest.raises(ValueError, match="array"):
        parse_aticma_json(path)


def test_reimportar_conserva_identidad_y_evidencia_web(catalogo):
    input_record = {"empresa": "Sócia de prueba", "descripcion": "Desarrollo de software"}
    import_aticma_to_db(records=[input_record])
    with db.get_connection() as connection:
        original_id = connection.execute("SELECT id FROM empresas").fetchone()["id"]

    import_aticma_to_db(records=[{"empresa": "Sócia de prueba", "sitio_web": "socia.example"}])
    row = db.get_empresa_by_dominio("socia.example")
    assert row is not None
    assert row["id"] == original_id
    assert row["descripcion_aticma"] == input_record["descripcion"]

    db.update_empresa_scraped_data(original_id, perfil_cv=None, tiene_vacantes=True, score=68)
    import_aticma_to_db(records=[input_record])
    row = db.get_empresa_by_dominio("socia.example")
    assert row is not None
    assert row["perfil_cv"] is None
    assert row["tiene_vacantes"] == 1
    assert row["score"] == 68


def test_enriquecimiento_conserva_fallos_y_evidencia_de_contactos(catalogo, monkeypatch):
    import_aticma_to_db(records=[
        {"empresa": "Socia", "sitio_web": "socia.example/carreras"},
        {"empresa": "Reservada", "sitio_web": "reservada.example"},
    ])
    requests = []
    posting = {
        "@type": "JobPosting",
        "title": "QA Tester",
        "datePosted": "2026-01-01",
        "validThrough": "2099-01-01",
        "description": "Pruebas de software en Mar del Plata.",
    }
    page = (
        "<html><h1>Buscamos QA Tester en Mar del Plata</h1>"
        "<a href='mailto:rrhh@socia.example'>Enviá tu CV a Recursos Humanos</a>"
        f"<script type='application/ld+json'>{json.dumps(posting)}</script></html>"
    )

    async def fake_site(domain, *, inicio):
        requests.append((domain, inicio))
        if domain == "reservada.example":
            return Sitio(EstadoSitio.BLOQUEADO)
        return Sitio(EstadoSitio.OK, (("https://socia.example/carreras?tracking=x", page),))

    monkeypatch.setattr(pipeline, "obtener_sitio", fake_site)
    result = asyncio.run(pipeline.fase_scrape())
    assert result["ok"] == result["bloqueado"] == 1
    assert ("socia.example", "https://socia.example/carreras") in requests
    valid = db.get_empresa_by_dominio("socia.example")
    assert valid is not None
    evidence = json.loads(valid["evidencia_scraping"])
    assert valid["perfil_cv"] == "CV_IT_QA"
    assert evidence["contactos"][0]["fuente_url"] == "https://socia.example/carreras"
    assert valid["tiene_vacantes"] == 1
    assert db.get_contactos_by_empresa(valid["id"])[0]["tipo"] == "RRHH"
    blocked = db.get_empresa_by_dominio("reservada.example")
    assert blocked is not None
    assert blocked["estado_scraping"] == "bloqueado"
    assert blocked["fecha_scraping"].startswith("2000")
    requests.clear()
    assert asyncio.run(pipeline.fase_scrape())["ok"] == 0
    assert requests == []


def test_enriquecimiento_pide_revision_si_hay_vacantes_con_perfiles_distintos(catalogo, monkeypatch):
    import_aticma_to_db(records=[
        {"empresa": "Socia", "sitio_web": "socia.example", "descripcion": "Desarrollo de software"}
    ])
    postings = [
        {"@type": "JobPosting", "title": title, "description": "Trabajo presencial en Mar del Plata.",
         "validThrough": "2099-01-01"}
        for title in ("QA Tester", "Barista")
    ]
    html = f"<script type='application/ld+json'>{json.dumps(postings)}</script>"
    html += "<h2>QA Tester</h2><h2>Barista</h2>"

    async def fake_site(_domain, *, inicio):
        return Sitio(EstadoSitio.OK, (("https://socia.example/carreras", html),))

    monkeypatch.setattr(pipeline, "obtener_sitio", fake_site)
    assert asyncio.run(pipeline.fase_scrape())["ok"] == 1
    row = db.get_empresa_by_dominio("socia.example")
    assert row is not None
    assert row["tiene_vacantes"] == 1
    assert row["perfil_cv"] is None
    assert json.loads(row["evidencia_scraping"])["perfiles_vacantes"] == ["CV_Barista", "CV_IT_QA"]
