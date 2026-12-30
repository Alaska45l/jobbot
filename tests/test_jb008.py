"""Optional locality and validity filters in the local search and Explorar."""

from contextlib import closing
from datetime import datetime, timedelta
from html import unescape
import re
import sqlite3
from urllib.parse import parse_qs, urlsplit

from fastapi.testclient import TestClient
import pytest

from jobbot.cit.store import Store
from jobbot.cit.web import create_app
from jobbot.search import ZONE, listing, paths, search
from jobbot.search_refresh import save


@pytest.fixture
def dataset(tmp_path, monkeypatch):
    cit = tmp_path / "cit.db"
    catalog = tmp_path / "catalog.db"
    monkeypatch.setenv("CIT_DB_PATH", str(cit))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "web")
    store = Store(cit)
    store.init()
    with closing(sqlite3.connect(catalog)) as db, db:
        db.execute("CREATE TABLE empresas(nombre,fuente,ubicacion,evidencia_scraping,fecha_scraping,dominio)")
    today = datetime.now(ZONE).date()

    def record(role, location="", *, status="", days=1, reference="", source="Web"):
        return listing(source, {
            "role": role,
            "location": location,
            "status": status,
            "published": (today - timedelta(days=days)).isoformat() if days is not None else "",
            "employer": f"Comercio Demo {role}",
            "reference": reference,
            "source_url": f"https://demo.example/{source.lower()}/{role or 'empresa'}",
        })

    cache = paths()[2]
    save(cache, "Web", [
        record("Cajera"),
        record("Panadera", "Sin informar"),
        record("Tornero", "Mar del Plata", status="vigente"),
        record("Enfermera", status="vigente"),
        record("Soldador", "Mar del Plata", status="cerrado"),
        record("Cocinera", "Batán", days=None),
        record("Programadora", "Mar del Plata", status="vigente", reference="REF-1"),
        record("", "Mar del Plata"),
    ], "")
    save(cache, "ATICMA", [
        record("Programadora", "Mar del Plata", status="cerrado", reference="REF-1", source="ATICMA"),
    ], "")
    return store, catalog, today, record


def test_filters_are_independent_and_keep_expiry_and_age_semantics(dataset):
    _, _, today, _ = dataset

    def roles(**filters):
        return {row["role"] for row in search(today=today, **filters)["items"]}

    assert roles() == {"Cajera", "Enfermera", "Tornero", "Soldador", "Programadora"}
    assert roles(city="") == {
        "Cajera", "Panadera", "Enfermera", "Tornero", "Soldador", "Cocinera", "Programadora",
    }
    assert roles(city="Batán") == {"Cocinera"}
    assert roles(city="", known_location=True) == {"Tornero", "Soldador", "Cocinera", "Programadora"}
    assert roles(city="", known_validity=True) == {"Enfermera", "Tornero", "Soldador"}
    assert roles(city="", known_location=True, known_validity=True) == {"Tornero", "Soldador"}
    assert roles(city="", hide_expired=True) == {
        "Cajera", "Panadera", "Enfermera", "Tornero", "Cocinera", "Programadora",
    }
    assert roles(city="", known_validity=True, hide_expired=True) == {"Enfermera", "Tornero"}
    assert roles(city="", age="7", known_location=True) == {"Tornero", "Soldador", "Programadora"}
    assert roles(city="", age="Sin informar", known_location=True) == {"Cocinera"}
    assert roles(city="", section="companies", known_validity=True) == {""}


def test_explorar_keeps_filters_in_links_and_detail_return(dataset):
    store, catalog, _, record = dataset
    app = create_app(store, frozenset(), port=8766, tracking_db=catalog, start_workers=False)
    with TestClient(app, base_url="http://127.0.0.1:8766") as client:
        default = client.get("/buscar", params={"city": ""})
        assert default.status_code == 200
        assert "Localidad sin informar" in default.text
        assert "Vigencia sin confirmar" in default.text
        assert "Vigencia por revisar" in default.text
        assert 'name="known_location" value="1" checked' not in default.text
        assert 'name="known_validity" value="1" checked' not in default.text

        save(paths()[2], "Web", [
            record(f"Tornero {index}", "Mar del Plata", status="vigente")
            for index in range(26)
        ], "", retain=True)
        filters = {"city": "", "known_location": "1", "known_validity": "1",
                   "hide_expired": "1", "sort": "score"}
        filtered = client.get("/buscar", params=filters)
        assert filtered.status_code == 200
        assert 'name="known_location" value="1" checked' in filtered.text
        assert 'name="known_validity" value="1" checked' in filtered.text
        assert "Localidad sin informar" not in filtered.text
        assert "Vigencia sin confirmar" not in filtered.text
        for label in ("Empresas", "Siguiente →"):
            link = unescape(re.search(r'href="([^"]+)"[^>]*>' + label, filtered.text)[1])
            query = parse_qs(urlsplit(link).query, keep_blank_values=True)
            assert all(query[key] == [value] for key, value in filters.items())
            if label == "Empresas":
                companies = client.get(link)
                assert companies.status_code == 200
                assert 'type="hidden" name="known_validity" value="1"' in companies.text
        assert query["page"] == ["2"]
        next_page = client.get(link)
        assert next_page.status_code == 200

        detail_link = unescape(re.search(r'data-detail-url="([^"]+)"', next_page.text)[1])
        return_to = parse_qs(urlsplit(detail_link).query)["return_to"][0]
        return_url = urlsplit(return_to)
        assert return_url.fragment.startswith("opp-")
        assert parse_qs(return_url.query, keep_blank_values=True) == query
        detail = client.get(detail_link)
        assert detail.status_code == 200
        assert return_to in unescape(detail.text)
        returned = client.get(return_to)
        assert returned.status_code == 200
        assert f'id="{return_url.fragment}"' in returned.text

        clear = unescape(re.search(r'href="([^"]+)"[^>]*>Limpiar filtros', filtered.text)[1])
        assert parse_qs(urlsplit(clear).query, keep_blank_values=True) == {"section": ["jobs"], "city": [""]}
        cleared = client.get(clear + "&q=Cajera")
        assert cleared.status_code == 200
        assert "Vigencia sin confirmar" in cleared.text
        assert client.get("/buscar", params={"known_validity": "true"}).status_code == 400
