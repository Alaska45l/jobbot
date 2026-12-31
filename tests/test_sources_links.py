from html import unescape
import re
import sqlite3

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
        all_cities = follow_count(client, sources_page.text, source, "Ver empresas", 2)
        assert all_cities.context["params"]["city"] == ""
        assert {row["employer"] for row in all_cities.context["rows"]} == {"Faro Demo", "Puerto Demo"}

        query = f"/buscar?section=companies&source={source}"
        default_city = client.get(query)
        assert default_city.context["params"]["city"] == "Miramar"
        assert [row["employer"] for row in default_city.context["rows"]] == ["Faro Demo"]

        explicit_city = client.get(f"{query}&city=Necochea")
        assert [row["employer"] for row in explicit_city.context["rows"]] == ["Puerto Demo"]


def follow_count(client, html, source, label, count):
    [card] = re.findall(rf'<article [^>]*data-source-card="{source}"[^>]*>(.*?)</article>', html, re.S)
    [link] = re.findall(rf'href="([^"]+)">{label} \({count}\)</a>', card)
    response = client.get(unescape(link))
    assert response.status_code == 200
    assert response.context["total"] == count
    assert response.context["params"]["city"] == ""
    assert response.context["params"]["source"] == source
    return response


def test_catalogue_without_manual_cache(tmp_path, monkeypatch):
    catalog = tmp_path / "catalog.sqlite"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "cit")
    monkeypatch.delenv("ATICMA_FILE", raising=False)
    monkeypatch.delenv("JOBBOT_WEB_SITES", raising=False)
    monkeypatch.delenv("JOBBOT_WEB_DISCOVERY", raising=False)
    store = Store(tmp_path / "jobbot-cit.db")
    store.init()
    with sqlite3.connect(catalog) as db:
        db.execute("CREATE TABLE empresas(nombre, fuente, fecha_scraping, evidencia_scraping)")
        db.executemany("INSERT INTO empresas VALUES(?,?,?,?)", [
            ("Uno", "Web", "2026-05-02", '{"vacantes":["Cocina"]}'),
            ("Dos", "ATICMA", "2026-06-01", "{}"),
        ])
    app = web.create_app(store, frozenset(), port=18997, start_workers=False, tracking_db=catalog)
    with TestClient(app, base_url="http://127.0.0.1:18997") as client:
        page = client.get("/fuentes")
        states = page.context["states"]
        assert states["Web"]["catalog_jobs"] == page.context["jobs"] == 1
        assert states["ATICMA"]["catalog_companies"] == page.context["companies"] == 1
        assert "2026-05-02" in page.text and "2026-06-01" in page.text
        assert "No hay sitios web autorizados" in page.text
        assert "Falta configurar el archivo" in page.text
        assert "Vacantes: <strong>1</strong>" in page.text
        assert "Empresas/directorio: <strong>1</strong>" in page.text
        assert follow_count(client, page.text, "Web", "Ver vacantes visibles", 1).context["params"]["section"] == "jobs"
        assert follow_count(client, page.text, "ATICMA", "Ver empresas", 1).context["params"]["section"] == "companies"
        follow_count(client, page.text, "ATICMA", "Ver vacantes visibles", 0)


def test_fuentes_partitions_cit_without_changing_explore_defaults(tmp_path, monkeypatch):
    catalog = tmp_path / "catalog.sqlite"
    store = Store(tmp_path / "cit.sqlite")
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    monkeypatch.setenv("CIT_DB_PATH", str(store.path))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "cit")
    store.init()
    tracking.save_profile({"city": "Miramar"}, db_path=catalog)
    listings = [
        search.listing("CIT", {"role": role, "employer": "Café Demo", "location": city},
                       url=f"https://cit.example/{i}")
        for i, (role, city) in enumerate([
            ("Barista", "Miramar"), ("Cocina", "Necochea"), ("Caja", "Necochea"),
            ("Recepción", "Miramar"), ("Limpieza", "Necochea"),
        ])
    ]
    search_refresh.save(search.paths()[2], "CIT", listings, "")
    items = search.search(city="", tracking_db=catalog)["items"]
    targets = {item["role"]: item["target_id"] for item in items}
    for role in ("Caja", "Limpieza"):
        tracking.set_discarded(targets[role], True, operation_id=role, version=0, db_path=catalog)
    for role in ("Recepción", "Limpieza"):
        tracking.save_tracking(targets[role], {"operation_id": role, "state": "archivada"}, db_path=catalog)

    app = web.create_app(store, frozenset(), port=18997, start_workers=False, tracking_db=catalog)
    with TestClient(app, base_url="http://127.0.0.1:18997") as client:
        page = client.get("/fuentes")
        assert page.context["states"]["CIT"]["catalog_jobs"] == page.context["jobs"] == 5
        assert "Archivadas (1)" in page.text
        visible = follow_count(client, page.text, "CIT", "Ver vacantes visibles", 2)
        discarded = follow_count(client, page.text, "CIT", "Ver descartadas", 2)
        assert {row["role"] for row in visible.context["rows"]} == {"Barista", "Cocina"}
        assert {row["role"] for row in discarded.context["rows"]} == {"Caja", "Limpieza"}
        assert discarded.context["discarded"]
        default = client.get("/buscar?source=CIT")
        assert default.context["params"]["city"] == "Miramar"
        assert [row["role"] for row in default.context["rows"]] == ["Barista"]


def test_personal_sources(tmp_path, monkeypatch):
    import runpy
    from pathlib import Path
    config = runpy.run_path(str(Path(__file__).resolve().parents[1] / "iniciar-personal.py"))
    setup = config["configurar_fuentes"]
    for key in config["FUENTES"]:
        monkeypatch.delenv(key, raising=False)
        monkeypatch.setenv(key, "")
        monkeypatch.delenv(key)
    monkeypatch.setenv("JOBBOT_WEB_DISCOVERY", "1")
    monkeypatch.setitem(setup.__globals__, "SOURCE", tmp_path)
    monkeypatch.setitem(setup.__globals__, "ROOT", tmp_path / "project")
    (tmp_path / ".env").write_text("ATICMA_FILE=socios.json\nJOBBOT_WEB_SITES=https://uno.example\n")
    setup()
    import os
    assert os.environ["JOBBOT_WEB_DISCOVERY"] == "0"
    assert os.environ["JOBBOT_SEARCH_SOURCES"] == "cit,web,aticma"
    assert os.environ["ATICMA_FILE"] == str(tmp_path / "socios.json")
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "cit")
    setup()
    assert os.environ["JOBBOT_SEARCH_SOURCES"] == "cit"


@pytest.mark.parametrize(
    "option, env_origin, dotenv_origin, periodic, expected_origin, expected_periodic",
    [
        pytest.param(None, None, None, None, None, "0", id="json-solo"),
        pytest.param("0", None, None, None, None, "0", id="opcion-apagada"),
        pytest.param("1", None, None, None, "local", "1", id="cotejo-local"),
        pytest.param("1", "", "explicit", None, "", "0", id="entorno-vacio"),
        pytest.param("1", "explicit", "", None, "explicit", "1", id="entorno-prevalece"),
        pytest.param("1", None, "explicit", None, "explicit", "1", id="dotenv-prevalece"),
        pytest.param("1", None, "", None, "", "0", id="dotenv-vacio"),
        pytest.param("1", None, None, "0", "local", "0", id="periodicidad-apagada"),
    ],
)
def test_personal_sources_cold_start(
    tmp_path, monkeypatch, option, env_origin, dotenv_origin, periodic, expected_origin, expected_periodic,
):
    import asyncio
    import json
    import os
    import runpy
    import subprocess
    import sys
    from pathlib import Path
    from unittest.mock import AsyncMock, Mock

    launcher = Path(__file__).resolve().parents[1] / "iniciar-personal.py"
    home = tmp_path / ".jobbot" / "personal"
    live = home / "activa"
    live.mkdir(parents=True)
    explicit = tmp_path / "explicit.json"
    approved = {"source": "Web", "url": "https://importar.example", "evidence": "https://importar.example",
                "approved": True}
    explicit.write_text(json.dumps([approved]))
    local = home / "origenes-jb003.json"
    local.write_text(json.dumps([
        {"source": "Web", "url": "https://cotejo.example", "evidence": "https://cotejo.example",
         "blocked": "Importación bloqueada", "verify": True},
        approved,
    ]))
    if option is not None:
        (home / "verificar-origenes").write_text(option + "\n")
    origin_key = "JOBBOT_PUBLIC_ORIGINS_FILE"
    periodic_key = "JOBBOT_PUBLIC_ORIGINS_PERIODIC"
    values = {"local": str(local), "explicit": str(explicit), "": "", None: None}
    if dotenv_origin is not None:
        relative = explicit.name if dotenv_origin else ""
        (tmp_path / ".env").write_text(f"{origin_key}={relative}\n")

    parent_env = {"PYTHON_DOTENV_DISABLED": "1", "JOBBOT_SEARCH_SOURCES": "Web,ATICMA"}
    if env_origin is not None:
        parent_env[origin_key] = values[env_origin]
    if periodic is not None:
        parent_env[periodic_key] = periodic
    monkeypatch.setattr(os, "environ", parent_env)
    monkeypatch.setattr(os, "umask", Mock())
    monkeypatch.chdir(tmp_path)
    launch = Mock(return_value=0)
    monkeypatch.setattr(subprocess, "call", launch)
    monkeypatch.setattr(sys, "argv", [str(launcher), "--iniciar"])
    main = runpy.run_path(str(launcher))["main"]
    main.__globals__["ROOT"] = tmp_path
    assert main() == 0
    command = launch.call_args.args[0]
    assert command[0] == "systemd-run"
    assert command[-1] == "--servir"

    # La unidad nueva recibe sólo las variables que le pasa el lanzador.
    child_env = {"PYTHON_DOTENV_DISABLED": "1"}
    for arg in command:
        if arg.startswith("--setenv="):
            key = arg.removeprefix("--setenv=")
            child_env[key] = parent_env[key]
    monkeypatch.setattr(os, "environ", child_env)
    monkeypatch.setattr(sys, "argv", [str(launcher), command[-1]])
    execv = Mock()
    monkeypatch.setattr(os, "execv", execv)
    with sqlite3.connect(live / "jobbot.db"):
        pass
    Store(live / "jobbot-cit.db").init()
    main = runpy.run_path(str(launcher))["main"]
    main.__globals__.update(ROOT=tmp_path, SOURCE=tmp_path / "upstream", HOME=home, LIVE=live)
    main()
    execv.assert_called_once()
    assert child_env.get(origin_key) == values[expected_origin]
    assert child_env[periodic_key] == expected_periodic
    assert search_refresh.enabled() == (["CIT", "Web"] if expected_origin == "explicit" else ["CIT"])
    if expected_origin == "local" and expected_periodic == "1":
        verify = AsyncMock()
        import_origins = AsyncMock()
        monkeypatch.setattr(search_refresh, "_verify_links", verify)
        monkeypatch.setattr(search_refresh, "_refresh_origins", import_origins)
        asyncio.run(search_refresh.refresh(periodic=True))
        assert [origin.url for origin in verify.call_args.args[2]] == ["https://cotejo.example/"]
        with pytest.raises(ValueError, match="Fuente deshabilitada"):
            asyncio.run(search_refresh.refresh(only="Web"))
        import_origins.assert_not_awaited()
