from html import unescape
import re

import pytest
from fastapi.testclient import TestClient

from jobbot import search, search_refresh
from jobbot.cit import web
from jobbot.cit.store import Store
from jobbot.db import tracking


@pytest.mark.parametrize("source,other_source", [("Web", "ATICMA"), ("ATICMA", "Web")])
def test_fuentes_company_link_bypasses_profile_city(tmp_path, monkeypatch, source, other_source):
    cit_db = tmp_path / "cit.sqlite"
    catalog = tmp_path / "catalog.sqlite"
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "Web,ATICMA")
    monkeypatch.setenv("ATICMA_FILE", str(tmp_path / "directorio.json"))

    store = Store(cit_db)
    store.init()
    tracking.save_profile({"city": "Miramar"}, db_path=catalog)
    companies = [
        search.listing(source, {"employer": name, "location": city}, url=f"https://{host}.example")
        for name, city, host in [("Faro Demo", "Miramar", "faro"), ("Puerto Demo", "Necochea", "puerto")]
    ]
    other_company = search.listing(
        other_source, {"employer": "Otra fuente", "location": "Necochea"}, url="https://otra.example",
    )
    search_refresh.save(search.paths()[2], source, companies, "")
    search_refresh.save(search.paths()[2], other_source, [other_company], "")

    app = web.create_app(store, frozenset(), port=18997, start_workers=False, tracking_db=catalog)
    with TestClient(app, base_url="http://127.0.0.1:18997") as client:
        sources_page = client.get("/fuentes")
        assert sources_page.status_code == 200
        company_links = re.findall(r'href="([^"]+)">Ver empresas</a>', sources_page.text)
        [company_link] = [unescape(link) for link in company_links if f"source={source}" in link]

        all_cities = client.get(company_link)
        assert all_cities.context["params"]["city"] == ""
        assert {row["employer"] for row in all_cities.context["rows"]} == {"Faro Demo", "Puerto Demo"}

        query = f"/buscar?section=companies&source={source}"
        default_city = client.get(query)
        assert default_city.context["params"]["city"] == "Miramar"
        assert [row["employer"] for row in default_city.context["rows"]] == ["Faro Demo"]

        explicit_city = client.get(f"{query}&city=Necochea")
        assert [row["employer"] for row in explicit_city.context["rows"]] == ["Puerto Demo"]
