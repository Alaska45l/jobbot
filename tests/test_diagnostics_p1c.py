"""Synthetic P1-C tests for source refresh diagnostics, cache provenance and SQLite compatibility."""

from __future__ import annotations

import asyncio
from contextlib import closing
from datetime import datetime, timedelta
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from jobbot import search, search_refresh
from jobbot.cit import web
from jobbot.cit.store import Store


@pytest.mark.parametrize("invalid", [
    b'{"fresh_count":"valor invalido"}', b'{"stages":{"received":true}}',
    b'{"sites":{"web.example":{"status":[]}}}', b'[]', b'{', b'\xff',
])
def test_invalid_source_metadata_preserves_cached_listings_and_healthy_sources(tmp_path, monkeypatch, invalid):
    monkeypatch.setenv("CIT_DB_PATH", str(tmp_path / "cit.sqlite"))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(tmp_path / "catalog.sqlite"))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "CIT,Web")
    monkeypatch.setenv("JOBBOT_WEB_SITES", "https://web.example")
    _, _, cache = search.paths()
    cit = search.listing("CIT", {"role": "Cajera"}, url="https://cit.example/1")
    web_entry = search.listing("Web", {"role": "Barista"}, url="https://web.example/1")
    meta = {"fresh_count": 1, "stages": {"received": 1}}
    search_refresh.save(cache, "CIT", [cit], "", meta=meta)
    search_refresh.save(cache, "Web", [web_entry], "", meta=meta)
    with closing(sqlite3.connect(cache)) as db, db:
        db.execute("UPDATE public_search SET meta=CAST(? AS TEXT) WHERE source='CIT'", (invalid,))

    entries, states = search_refresh.cached(cache)
    assert entries == [cit, web_entry]
    assert states["CIT"]["status"] == "error"
    assert states["CIT"]["provenance"] == "cached"
    assert states["CIT"]["cached_count"] == 1
    assert states["CIT"]["stages"] == {}
    assert states["Web"]["status"] == "fresh"
    assert states["Web"]["stages"] == {"received": 1}
    assert "Actualización" not in states
    warnings = search.search()["warnings"]
    assert any(warning.startswith("CIT · No se pudieron leer los metadatos") for warning in warnings)
    assert not any(warning.startswith("Web") for warning in warnings)

    search_refresh.save(cache, "CIT", [cit], "", retain=True, meta=meta)
    repaired, states = search_refresh.cached(cache)
    assert repaired == entries
    assert states["CIT"]["status"] == "fresh"
    assert states["CIT"]["stages"] == {"received": 1}


def test_diagnostics_fresh_empty_partial_error_and_stale_cache(tmp_path: Path, monkeypatch):
    cache_path = tmp_path / "jobbot-search.sqlite"

    # 1) Empty valid read is distinguished from failure.
    search_refresh.save(cache_path, "Web", [], "", retain=True, status="empty", meta={"fresh_count": 0, "failed_count": 0})
    entries, states = search_refresh.cached(cache_path)
    assert entries == []
    assert states["Web"]["status"] == "empty"
    assert states["Web"]["provenance"] == "empty"
    assert states["Web"]["error"] == ""
    assert states["Web"]["stamp"] != ""

    # 2) Fresh read with distinct vacancies + one company (no vacancy).
    vac_a = search.listing(
        "Web",
        {"role": "Barista", "employer": "Cafe Norte", "location": "Mar del Plata", "published": "2026-12-20"},
        url="https://uno.example.com/a",
    )
    vac_b = search.listing(
        "Web",
        {"role": "Barista", "employer": "Cafe Norte", "location": "Mar del Plata", "published": "2026-12-21"},
        url="https://uno.example.com/b",
    )
    comp_a = search.listing("ATICMA", {"employer": "Estudio Demo", "location": "Mar del Plata"}, url="https://estudio.example.com")
    search_refresh.save(cache_path, "Web", [vac_a, vac_b], "", retain=True, status="fresh")
    search_refresh.save(cache_path, "ATICMA", [comp_a], "", retain=True, status="fresh")
    entries, states = search_refresh.cached(cache_path)
    assert len(entries) == 3
    # Same employer and title with distinct URL/date must NOT be merged.
    web_urls = {e["url"] for e in entries if e["source"] == "Web"}
    assert web_urls == {"https://uno.example.com/a", "https://uno.example.com/b"}
    assert states["Web"]["status"] == "fresh"
    assert states["Web"]["vacancies"] == 2
    assert states["Web"]["companies"] == 0
    assert states["ATICMA"]["vacancies"] == 0
    assert states["ATICMA"]["companies"] == 1

    # 3) Partial read preserves fresh item + prior cached item and surfaces error.
    vac_c = search.listing(
        "Web",
        {"role": "Repositor", "employer": "Tienda Dos", "location": "Mar del Plata", "published": "2026-12-22"},
        url="https://dos.example.com/c",
    )
    search_refresh.save(
        cache_path,
        "Web",
        [vac_c],
        "Lectura parcial: 1 sitio falló. Se conservan resultados válidos y caché previa.",
        retain=True,
        status="partial",
        meta={"fresh_count": 1, "failed_count": 1},
    )
    entries, states = search_refresh.cached(cache_path)
    assert states["Web"]["status"] == "partial"
    assert states["Web"]["provenance"] == "fresh_and_cache"
    assert states["Web"]["failed_count"] == 1
    assert states["Web"]["cached_count"] == 2
    assert "Lectura parcial" in states["Web"]["error"]
    assert {e["url"] for e in entries if e["source"] == "Web"} == {
        "https://uno.example.com/a",
        "https://uno.example.com/b",
        "https://dos.example.com/c",
    }

    # 4) Full outage keeps prior cache and marks usable cache; >7 days marks stale_cache.
    old_stamp = (datetime.now(search.ZONE) - timedelta(days=10)).isoformat(timespec="seconds")
    search_refresh.save(cache_path, "Web", [], "Falló la consulta. Se conserva la última lectura disponible.", retain=True, status="error")
    with closing(sqlite3.connect(cache_path)) as db, db:
        db.execute("UPDATE public_search SET stamp=? WHERE source='Web'", (old_stamp,))
    entries, states = search_refresh.cached(cache_path)
    assert states["Web"]["status"] == "error"
    assert states["Web"]["cache_usable"] is True
    assert states["Web"]["stale"] is True
    assert states["Web"]["provenance"] == "stale_cache"
    assert states["Web"]["cached_count"] == 3
    assert states["Web"]["stamp"] == old_stamp
    assert states["Web"]["last_attempt"] != old_stamp
    assert sum(1 for e in entries if e["source"] == "Web") == 3

    # 5) Legacy SQLite schema without status/meta/last_attempt remains compatible and migrates cleanly.
    legacy_path = tmp_path / "legacy-search.sqlite"
    with closing(sqlite3.connect(legacy_path)) as db, db:
        db.execute("CREATE TABLE public_search(source TEXT PRIMARY KEY, stamp TEXT, error TEXT, items TEXT)")
        db.execute(
            "INSERT INTO public_search VALUES('Web', '2026-12-27T10:00:00-03:00', '', ?)",
            (json.dumps([vac_a]),),
        )
    leg_entries, leg_states = search_refresh.cached(legacy_path)
    assert len(leg_entries) == 1
    assert leg_states["Web"]["status"] == "fresh"
    assert leg_states["Web"]["vacancies"] == 1
    search_refresh.save(legacy_path, "Web", [vac_b], "", retain=True, status="fresh")
    leg_entries2, leg_states2 = search_refresh.cached(legacy_path)
    assert {e["url"] for e in leg_entries2} == {"https://uno.example.com/a", "https://uno.example.com/b"}
    assert leg_states2["Web"]["status"] == "fresh"


def test_collect_web_and_aticma_partial_and_empty(tmp_path: Path, monkeypatch):
    # Web empty (no sites configured and discovery off) -> empty valid, not error.
    monkeypatch.setenv("JOBBOT_WEB_SITES", "")
    monkeypatch.setenv("JOBBOT_WEB_DISCOVERY", "0")
    entries, meta = asyncio.run(search_refresh.collect_with_status("Web"))
    assert entries == [] and meta["status"] == "empty"

    # Web partial: one site ok, one fails -> preserves ok site and reports partial.
    monkeypatch.setenv("JOBBOT_WEB_SITES", "https://ok.example.com,https://fail.example.com")

    async def fake_fetch(url: str):
        if "fail." in url:
            return SimpleNamespace(estado="error", paginas=[])
        return SimpleNamespace(
            estado="ok",
            paginas=[(url + "/empleos", "<html><head><title>OK</title></head><body><h1>Trabaja con nosotros</h1></body></html>")],
        )

    monkeypatch.setattr("jobbot.scraper.engine.obtener_sitio", fake_fetch)
    entries, meta = asyncio.run(search_refresh.collect_with_status("Web"))
    assert meta["status"] == "partial"
    assert meta["failed_count"] == 1
    assert "fail.example.com" in meta["failed_domains"]
    assert any("ok.example.com" in e["url"] for e in entries)

    # ATICMA empty directory -> empty valid.
    empty_json = tmp_path / "empty_aticma.json"
    empty_json.write_text("[]", encoding="utf-8")
    monkeypatch.setenv("ATICMA_FILE", str(empty_json))
    a_entries, a_meta = asyncio.run(search_refresh.collect_with_status("ATICMA"))
    assert a_entries == [] and a_meta["status"] == "empty"

    # ATICMA record whose site fails keeps company entry without inventing vacancies.
    one_json = tmp_path / "one_aticma.json"
    one_json.write_text(json.dumps([{"empresa": "Firma Demo", "ubicacion": "Mar del Plata", "sitio_web": "https://fail.example.com"}]), encoding="utf-8")
    monkeypatch.setenv("ATICMA_FILE", str(one_json))
    a_entries, a_meta = asyncio.run(search_refresh.collect_with_status("ATICMA"))
    assert a_meta["status"] == "partial"
    assert a_meta["failed_count"] == 1
    assert len(a_entries) == 1
    assert a_entries[0]["employer"] == "Firma Demo"
    assert a_entries[0]["role"] == ""


def test_fuentes_ui_renders_provenance_and_states(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("JOBBOT_CANDIDATE_FILE", "")
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "CIT,Web,ATICMA")
    monkeypatch.setenv("JOBBOT_WEB_SITES", "https://soft.example.com")
    monkeypatch.setenv("ATICMA_FILE", str(tmp_path / "directorio.json"))
    cit_db = tmp_path / "cit.sqlite"
    catalog_db = tmp_path / "catalog.sqlite"
    cache_db = tmp_path / "jobbot-search.sqlite"
    monkeypatch.setattr(search, "paths", lambda: (cit_db, catalog_db, cache_db))

    search_refresh.save(cache_db, "CIT", [], "", retain=True, status="empty")
    vac = search.listing("Web", {"role": "QA", "employer": "Soft Demo", "published": "2026-12-20"}, url="https://soft.example.com/qa")
    search_refresh.save(cache_db, "Web", [vac], "Lectura parcial: 1 sitio falló.", retain=True, status="partial", meta={"fresh_count": 1, "failed_count": 1})
    comp = search.listing("ATICMA", {"employer": "Socio Demo"}, url="https://socio.example.com")
    search_refresh.save(cache_db, "ATICMA", [comp], "", retain=True, status="fresh")
    search_refresh.save(cache_db, "ATICMA", [], "Falló la consulta.", retain=True, status="error")

    store = Store(cit_db)
    store.init()
    app = web.create_app(store, frozenset(), port=18997, start_workers=False, tracking_db=catalog_db)
    with TestClient(app, base_url="http://127.0.0.1:18997", client=("127.0.0.1", 50000)) as client:
        resp = client.get("/fuentes")
        assert resp.status_code == 200
        assert "Vacío válido" in resp.text
        assert "Parcial" in resp.text
        assert "Caída" in resp.text
        assert "caché utilizable" in resp.text
        assert "Última lectura válida:" in resp.text
        assert "Último intento:" in resp.text
        assert "Empresas/directorio:" in resp.text


def test_cit_partial_refresh_preserves_entries_provenance_and_cache_age(tmp_path: Path, monkeypatch):
    from dataclasses import make_dataclass

    cit_db = tmp_path / "cit.sqlite"
    catalog_db = tmp_path / "catalog.sqlite"
    cache_db = tmp_path / "jobbot-search.sqlite"
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "CIT")
    monkeypatch.setattr(search_refresh, "paths", lambda: (cit_db, catalog_db, cache_db))

    FakeNotice = make_dataclass(
        "FakeNotice",
        ["text", "role", "employer", "profile", "email", "phone", "whatsapp", "address",
         "subject", "evidence", "reason", "actionable", "physical_only", "phone_only", "email_hint"],
    )
    notice_obj = FakeNotice(
        text="Buscamos Barista en Mar del Plata",
        role="Barista",
        employer="Cafe CIT",
        profile="CV_Barista",
        email="rrhh@example.com",
        phone="",
        whatsapp=False,
        address="",
        subject="",
        evidence="",
        reason="",
        actionable=True,
        physical_only=False,
        phone_only=False,
        email_hint="",
    )
    post_obj = SimpleNamespace(
        id="p1",
        url="https://cit.example.com/post/1",
        published="2026-12-27",
        images=(),
    )

    def sync_partial(sink):
        fp = "fp-cit-1"
        sink.save_notice(fp, notice_obj, False)
        sink.finish_post(post_obj, [fp])
        raise RuntimeError("segundo post falló")

    monkeypatch.setattr("jobbot.cit.service.sync", sync_partial)
    asyncio.run(search_refresh.refresh("CIT"))
    entries, states = search_refresh.cached(cache_db)
    assert len(entries) == 1
    assert entries[0]["fingerprint"] == "fp-cit-1"
    assert entries[0]["cit_text"] == "Buscamos Barista en Mar del Plata"
    assert states["CIT"]["status"] == "partial"
    assert states["CIT"]["provenance"] == "fresh_partial"
    assert states["CIT"]["cached_count"] == 0
    assert states["CIT"]["fresh_count"] == 1
    first_stamp = states["CIT"]["stamp"]
    assert first_stamp != ""

    # Subsequent full outage with that 1 cached CIT notice reports cached_count == 1.
    def sync_fail(sink):
        raise RuntimeError("caída total CIT")

    monkeypatch.setattr("jobbot.cit.service.sync", sync_fail)
    asyncio.run(search_refresh.refresh("CIT"))
    entries2, states2 = search_refresh.cached(cache_db)
    assert len(entries2) == 1
    assert entries2[0]["fingerprint"] == "fp-cit-1"
    assert states2["CIT"]["status"] == "error"
    assert states2["CIT"]["provenance"] == "cached"
    assert states2["CIT"]["cached_count"] == 1
    assert states2["CIT"]["stamp"] == first_stamp

    # Old stamp is preserved when a partial read retains prior cached entries.
    old_stamp = (datetime.now(search.ZONE) - timedelta(days=10)).isoformat(timespec="seconds")
    with closing(sqlite3.connect(cache_db)) as db, db:
        db.execute("UPDATE public_search SET stamp=? WHERE source='CIT'", (old_stamp,))

    def sync_partial_second(sink):
        fp2 = "fp-cit-2"
        sink.save_notice(fp2, notice_obj, False)
        sink.finish_post(SimpleNamespace(id="p2", url="https://cit.example.com/post/2", published="2026-12-28", images=()), [fp2])
        raise RuntimeError("tercer post falló")

    monkeypatch.setattr("jobbot.cit.service.sync", sync_partial_second)
    asyncio.run(search_refresh.refresh("CIT"))
    entries3, states3 = search_refresh.cached(cache_db)
    assert {e["fingerprint"] for e in entries3} == {"fp-cit-1", "fp-cit-2"}
    assert states3["CIT"]["status"] == "partial"
    assert states3["CIT"]["provenance"] == "fresh_and_cache"
    assert states3["CIT"]["cached_count"] == 1
    assert states3["CIT"]["fresh_count"] == 1
    assert states3["CIT"]["stamp"] == old_stamp
    assert states3["CIT"]["stale"] is True


def test_inicio_refresh_isolates_cit_images_and_explains_zero(tmp_path, monkeypatch):
    from jobbot.cit import service
    from jobbot.cit.ocr import Line
    from jobbot.cit.source import Post

    cit_db = tmp_path / "cit.sqlite"
    catalog_db = tmp_path / "catalog.sqlite"
    cache_db = tmp_path / "jobbot-search.sqlite"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "CIT")
    monkeypatch.delenv("ATICMA_FILE", raising=False)
    monkeypatch.setattr("jobbot.cit.ocr.check_ocr", lambda: None)
    url = "https://cit.example/aviso"
    timestamp = service.now_us()
    images = ("1", "2", "3")
    post = Post("post", url, "Aviso", timestamp, timestamp, "", images)
    selected = [post]
    downloaded = []
    ocr = []
    fail_second = True

    monkeypatch.setattr(service, "read_page", lambda _: (selected, ""))

    def download(image_url, *, image):
        assert image
        downloaded.append(image_url)
        if image_url == "2" and fail_second:
            raise OSError("mensaje privado de prueba")
        return image_url.encode()

    def read_image(data):
        ocr.append(data)
        roles = {b"1": "Cajera", b"2": "Barista", b"3": "Camarero"}
        return (Line(f"Buscamos {roles[data]}"),), ()

    monkeypatch.setattr(service, "download", download)
    monkeypatch.setattr(service, "read_image", read_image)
    store = Store(cit_db)
    store.init()
    origin = "http://127.0.0.1:18997"
    app = web.create_app(store, frozenset(), port=18997, start_workers=False, tracking_db=catalog_db)
    with TestClient(app, base_url=origin, client=("127.0.0.1", 50000)) as client:
        panel = client.get("/inicio")
        assert not downloaded
        assert 'action="/buscar/actualizar"' in panel.text
        assert "Sin lectura" in panel.text and "Sin medir" in panel.text
        assert "ATICMA · Desactivada" in panel.text
        assert "source=Web&amp;city=Mar%20del%20Plata&amp;hide_expired=1" in panel.text
        assert 'source=Web&amp;city=">Ver vacantes' in client.get("/fuentes").text

        def refresh_panel():
            response = client.post(
                "/buscar/actualizar", headers={"Origin": origin},
                data={"token": panel.context["token"], "next": "/inicio?updated=1"},
            )
            assert response.url.path == "/inicio"
            assert "Actualización terminada." in response.text
            return response

        updated = refresh_panel()
        entries, states = search_refresh.cached(cache_db)
        assert [item["role"] for item in entries] == ["Cajera", "Camarero"]
        assert downloaded == ["1", "2", "3"]
        assert states["CIT"]["status"] == "partial"
        assert states["CIT"]["stages"]["images_failed"] == 1
        assert states["CIT"]["stages"]["images_read"] == 2
        assert states["CIT"]["retry_posts"] == [url]
        assert "mensaje privado" not in updated.text
        assert "Vacantes excluidas por filtros" in updated.text

        fail_second = False
        refresh_panel()
        entries, states = search_refresh.cached(cache_db)
        assert {item["role"] for item in entries} == {"Cajera", "Barista", "Camarero"}
        assert len(entries) == 3 and states["CIT"]["status"] == "fresh"
        assert not states["CIT"]["retry_posts"]
        assert ocr == [b"1", b"3", b"1", b"2", b"3"]

        selected.clear()
        refresh_panel()
        _, states = search_refresh.cached(cache_db)
        assert states["CIT"]["status"] == "empty"
        assert states["CIT"]["stages"]["received"] == 0

        selected.append(Post("ad", url, "Espacio publicitario", timestamp, timestamp, "Espacio publicitario", images))
        refresh_panel()
        _, states = search_refresh.cached(cache_db)
        assert states["CIT"]["status"] == "empty"
        assert states["CIT"]["stages"]["advertisements"] == 1

        from jobbot.cit.ocr import ImageUnreadable

        def unreadable(_):
            raise ImageUnreadable("Imagen dañada")

        selected[:] = [post]
        monkeypatch.setattr(service, "read_image", unreadable)
        refresh_panel()
        entries, states = search_refresh.cached(cache_db)
        assert len(entries) == 3
        assert states["CIT"]["status"] == "error"
        assert states["CIT"]["stages"]["images_failed"] == 3

    snapshot = search.search(source="CIT", cit_path=cit_db)
    assert not any("ATICMA" in warning for warning in snapshot["warnings"])


def test_aticma_directory_and_web_discovery_keep_separate_metrics(tmp_path, monkeypatch):
    directory = tmp_path / "directorio.json"
    directory.write_text(json.dumps([{"empresa": "Firma Demo"}]), encoding="utf-8")
    monkeypatch.setenv("ATICMA_FILE", str(directory))
    records, aticma = asyncio.run(search_refresh.collect_with_status("ATICMA"))
    assert len(records) == 1 and not records[0]["role"]
    assert aticma["stages"]["companies_imported"] == 1
    assert aticma["stages"]["sites_read"] == aticma["fresh_count"] == 0

    monkeypatch.setenv("JOBBOT_WEB_SITES", "https://manual.example")
    monkeypatch.setenv("JOBBOT_WEB_DISCOVERY", "1")

    async def fail_discovery():
        raise RuntimeError("detalle privado")

    async def fetch(url):
        return SimpleNamespace(estado="ok", paginas=[(url, "<html><h1>Empresa</h1></html>")])

    monkeypatch.setattr(search_refresh, "discover", fail_discovery)
    monkeypatch.setattr("jobbot.scraper.engine.obtener_sitio", fetch)
    records, web_meta = asyncio.run(search_refresh.collect_with_status("Web"))
    assert records and web_meta["status"] == "partial"
    assert web_meta["stages"]["sites_read"] == web_meta["stages"]["sites_without_jobs"] == 1
    assert web_meta["fresh_count"] == 0
    assert "detalle privado" not in web_meta["error"]


def test_persona_remains_reviewable_without_a_conclusive_score(tmp_path, monkeypatch):
    from jobbot.cit.extract import extract_notice
    from jobbot.cit.ocr import Line

    assert not extract_notice((Line("Se necesita persona con experiencia"),)).role
    assert extract_notice((Line("Se busca camarero/a"),)).role == "camarero/a"
    assert extract_notice((Line("Se busca persona para atención al cliente"),)).role == "atención al cliente"
    catalog_db = tmp_path / "catalog.sqlite"
    cache_db = tmp_path / "jobbot-search.sqlite"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    search_refresh.save(cache_db, "CIT", [search.listing("CIT", {
        "role": "persona", "text": "Se necesita persona con experiencia", "employer": "Firma Demo",
        "source_url": "https://cit.example/aviso",
    })], "")
    item, = search.search(source="CIT")["items"]
    assert item["role"] == "Puesto por identificar"
    assert item["score"] is None and item["uncertain_title"]
    assert item["origins"][0]["evidence"] == "Se necesita persona con experiencia"


def test_scoped_diagnostics_distinguish_stale_and_disabled_sources(tmp_path, monkeypatch):
    catalog_db = tmp_path / "catalog.sqlite"
    cache_db = tmp_path / "jobbot-search.sqlite"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "CIT,Web")
    monkeypatch.setenv("JOBBOT_WEB_SITES", "https://demo.example")
    monkeypatch.delenv("ATICMA_FILE", raising=False)
    search_refresh.save(cache_db, "CIT", [], "", status="empty")
    search_refresh.save(cache_db, "Web", [], "", status="empty")
    search_refresh.save(cache_db, "ATICMA", [], "Sin archivo configurado.", status="error")
    stale = (datetime.now(search.ZONE) - timedelta(days=8)).isoformat()
    with closing(sqlite3.connect(cache_db)) as db, db:
        db.execute(
            "UPDATE public_search SET stamp=? WHERE source='Web'",
            (stale,),
        )
    cit_view = search.search(source="CIT")
    assert not cit_view["sources_partial"]
    assert cit_view["states"]["ATICMA"]["diagnostic_status"] == "disabled"
    all_sources = search.search()
    assert all_sources["sources_partial"]
    assert all_sources["states"]["CIT"]["diagnostic_status"] == "empty"
    assert all_sources["states"]["Web"]["diagnostic_status"] == "stale"
    assert "Web · Última lectura desactualizada." in all_sources["warnings"]


@pytest.mark.parametrize("damage", ["items", "meta", "database", "cache"])
def test_read_only_local_corruption_is_visible(tmp_path, monkeypatch, damage):
    monkeypatch.setenv("CIT_DB_PATH", str(tmp_path / "cit.sqlite"))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(tmp_path / "catalog.sqlite"))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "")
    cit, catalog, cache = search.paths()
    if damage == "database":
        cit.write_bytes(b"invalid sqlite")
        catalog.write_bytes(b"invalid sqlite")
    elif damage == "cache":
        cache.write_bytes(b"invalid sqlite")
    else:
        search_refresh.save(cache, "Web", [], "", status="empty")
        with closing(sqlite3.connect(cache)) as db, db:
            db.execute(f"UPDATE public_search SET {damage}='{{' WHERE source='Web'")
    result = search.search()
    assert result["sources_partial"] and result["warnings"]
    if damage != "cache":
        assert result["states"]["Web"]["diagnostic_status"] == "error"
        assert "leer" in result["states"]["Web"]["local_error"]


def test_total_site_failure_does_not_refresh_empty_directory(tmp_path):
    cache = tmp_path / "search.sqlite"
    old = (datetime.now(search.ZONE) - timedelta(days=9)).isoformat()
    entries = [search.listing("ATICMA", {"employer": "Demo"}, url="https://demo.example")]
    search_refresh.save(cache, "ATICMA", entries, "", status="empty")
    with closing(sqlite3.connect(cache)) as db, db:
        db.execute("UPDATE public_search SET stamp=?", (old,))
    search_refresh.save(cache, "ATICMA", entries, "Sin conexión", retain=True, status="partial",
                        meta={"stages": {"sites_checked": 2, "sites_read": 0}})
    _, states = search_refresh.cached(cache)
    assert states["ATICMA"]["stamp"] == old
    assert states["ATICMA"]["stale"]
    assert states["ATICMA"]["last_attempt"] != old


@pytest.mark.parametrize("source", ["Web", "ATICMA"])
def test_generic_directory_role_keeps_original_for_review(tmp_path, monkeypatch, source):
    monkeypatch.setenv("JOBBOT_DB_PATH", str(tmp_path / "catalog.sqlite"))
    entry = search.listing(source, {"role": "Persona", "employer": "Demo"}, url="https://demo.example")
    search_refresh.save(tmp_path / "jobbot-search.sqlite", source, [entry], "")
    item, = search.search(source=source)["items"]
    assert item["role"] == "Puesto por identificar"
    assert item["origins"][0]["role"] == "Persona"
    assert item["score"] is None and item["uncertain_title"]


@pytest.mark.parametrize("source", ["Web", "ATICMA"])
@pytest.mark.parametrize(("html_text", "expected_orig"), [
    ("Se busca persona con experiencia", "persona con experiencia"),
    ("Se busca persona con experiencia previa", "persona con experiencia previa"),
    ("Se busca persona sin experiencia", "persona sin experiencia"),
    ("Se busca persona con o sin experiencia", "persona con o sin experiencia"),
    ("Se busca persona resolutiva", "persona resolutiva"),
    ("Buscamos persona proactiva y responsable", "persona proactiva y responsable"),
    ("Buscamos persona para trabajar turno mañana", "persona para trabajar turno manana"),
    ("Se busca personal con experiencia", "personal con experiencia"),
    ("Buscamos gente proactiva", "gente proactiva"),
    ("Buscamos talento con experiencia", "talento con experiencia"),
    ("Buscamos un perfil dinámico", "un perfil dinamico"),
])
def test_generic_compound_html_titles_review_without_score_and_preserve_origin(
    tmp_path, monkeypatch, source, html_text, expected_orig,
):
    from jobbot.scoring.vacancies import detect_vacancies
    from jobbot.utils.html import parse_page

    today = datetime.now(search.ZONE).date()
    url = f"https://{source.lower()}.example/aviso"
    page = parse_page(f"<html><body><h1>{html_text}</h1></body></html>")
    vac, = detect_vacancies(page, url, today=today)
    assert vac.title == expected_orig

    catalog_db = tmp_path / "catalog.sqlite"
    cache_db = tmp_path / "jobbot-search.sqlite"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.setenv("CIT_DB_PATH", str(tmp_path / "cit.sqlite"))
    entry = search.listing(
        source,
        {"role": vac.title, "employer": "Firma Demo", "evidence": html_text},
        url=vac.source_url,
    )
    search_refresh.save(cache_db, source, [entry], "")
    item, = search.search(source=source)["items"]
    assert item["role"] == "Puesto por identificar"
    assert item["review"] is True
    assert item["uncertain_title"] is True
    assert item["score"] is None
    assert item["reasons"] == []
    assert item["origins"][0]["role"] == expected_orig
    assert item["origins"][0]["url"] == url


@pytest.mark.parametrize(("cached_title", "is_generic"), [
    ("con experiencia", True),
    ("sin experiencia", True),
    ("Persona con experiencia en el puesto", True),
    ("Persona con experiencia - turno mañana", True),
    ("Persona con experiencia – turno mañana", True),
    ("Persona con experiencia — turno mañana", True),
    ("Persona mayor de 21 años", True),
    ("Persona menor de 21 años", True),
    ("Personas mayores de 21 años", True),
    ("Personas menores de 21 años", True),
    ("Persona empática", True),
    ("Maestro mayor de obras", False),
    ("Vendedor mayorista", False),
    ("persona con disponibilidad inmediata", True),
    ("persona para atención al cliente", False),
    ("persona con experiencia en ventas", False),
    ("camarero/a con experiencia", False),
    ("persona de limpieza", False),
    ("personal técnico", False),
    ("personal de cocina", False),
    ("Persona para atención al cliente", False),
])
def test_cached_titles_distinguish_generic_compounds_from_real_roles(
    tmp_path, monkeypatch, cached_title, is_generic,
):
    catalog_db = tmp_path / "catalog.sqlite"
    cache_db = tmp_path / "jobbot-search.sqlite"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.setenv("CIT_DB_PATH", str(tmp_path / "cit.sqlite"))
    url = "https://demo.example/cache"
    entry = search.listing("Web", {"role": cached_title, "employer": "Cache Demo"}, url=url)
    search_refresh.save(cache_db, "Web", [entry], "")
    item, = search.search(source="Web")["items"]
    assert bool(item.get("uncertain_title")) is is_generic
    assert item["review"] is is_generic
    assert item["origins"][0]["role"] == cached_title
    assert item["origins"][0]["url"] == url
    if is_generic:
        assert item["role"] == "Puesto por identificar"
        assert item["score"] is None
    else:
        assert item["role"] == cached_title
        assert item["score"] is not None


def test_generic_html_json_ld_ui_and_manual_override_restore_score(tmp_path, monkeypatch):
    from jobbot.db import tracking
    from jobbot.scoring.vacancies import detect_vacancies
    from jobbot.utils.html import parse_page

    today = datetime.now(search.ZONE).date()
    url = "https://web.example/oferta-ld"
    html = (
        '<html><head><script type="application/ld+json">'
        '{"@type":"JobPosting","title":"Persona con experiencia","validThrough":"2099-01-01"}'
        "</script></head><body><h1>Persona con experiencia</h1></body></html>"
    )
    vac, = detect_vacancies(parse_page(html), url, today=today)
    assert vac.title == "Persona con experiencia"

    cit_db = tmp_path / "cit.sqlite"
    catalog_db = tmp_path / "catalog.sqlite"
    cache_db = tmp_path / "jobbot-search.sqlite"
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    store = Store(cit_db)
    store.init()
    entry = search.listing(
        "Web",
        {"role": vac.title, "employer": "Comercio LD", "evidence": "Persona con experiencia"},
        url=url,
    )
    search_refresh.save(cache_db, "Web", [entry], "")

    before, = search.search(source="Web", tracking_db=catalog_db)["items"]
    assert before["role"] == "Puesto por identificar"
    assert before["score"] is None and before["uncertain_title"] is True
    assert before["origins"][0]["role"] == "Persona con experiencia"
    assert before["origins"][0]["url"] == url

    app = web.create_app(store, frozenset(), port=8793, start_workers=False, tracking_db=catalog_db)
    with TestClient(app, base_url="http://127.0.0.1:8793") as client:
        page = client.get("/buscar?source=Web")
        assert page.status_code == 200
        assert "Puesto por identificar" in page.text
        assert "Revisar coincidencia" in page.text
        assert "Omitimos el puntaje porque la lectura es incierta." in page.text
        assert url in page.text

    tracking.save_override(
        before["target_id"],
        {"role": "Atención al cliente"},
        operation_id="ov-p3-role",
        version=0,
        db_path=catalog_db,
    )
    after, = search.search(source="Web", tracking_db=catalog_db)["items"]
    assert after["target_id"] == before["target_id"]
    assert after["role"] == "Atención al cliente"
    assert after["uncertain_title"] is False
    assert after["score"] is not None
    assert after["original_fields"]["role"] == "Puesto por identificar"
    assert after["origins"][0]["role"] == "Persona con experiencia"
    assert after["origins"][0]["url"] == url


@pytest.mark.parametrize(("title", "expected_generic"), [
    ("persona con experiencia" + ", " * 40 + "cajera", False),
    ("persona con experiencia" + " / - , " * 40 + "recepcionista", False),
    ("persona" + ", y " * 40 + "cajera", False),
    ("persona con experiencia" + ", " * 40 + "responsable", True),
    ("persona" + " , " * 40 + "con experiencia" + " - " * 40 + "y" + " , " * 40 + "proactiva", True),
    ("persona responsablemente", False),
])
def test_generic_role_classification_is_linear_with_repeated_separators(
    tmp_path, monkeypatch, title, expected_generic,
):
    import time

    catalog_db = tmp_path / "catalog.sqlite"
    cache_db = tmp_path / "jobbot-search.sqlite"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.setenv("CIT_DB_PATH", str(tmp_path / "cit.sqlite"))
    entry = search.listing("Web", {"role": title, "employer": "Sep Demo"}, url="https://web.example/sep")
    search_refresh.save(cache_db, "Web", [entry], "")

    started = time.perf_counter()
    assert search._is_generic_role(title) is expected_generic
    item, = search.search(source="Web")["items"]
    elapsed = time.perf_counter() - started
    assert elapsed < 0.5
    assert bool(item.get("uncertain_title")) is expected_generic
    assert item["origins"][0]["role"] == search.text(title)
    if expected_generic:
        assert item["role"] == "Puesto por identificar"
        assert item["score"] is None
    else:
        assert item["role"] == search.text(title)
        assert item["score"] is not None


def test_cit_only_preserves_prior_rules_and_cit_role_prevails_over_directory(tmp_path, monkeypatch):
    catalog_db = tmp_path / "catalog.sqlite"
    cache_db = tmp_path / "jobbot-search.sqlite"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.setenv("CIT_DB_PATH", str(tmp_path / "cit.sqlite"))

    # Sólo CIT: conserva regla previa (persona/personas + revisión OCR propia), sin pasar por _is_generic_role.
    cit_entries = [
        search.listing(
            "CIT",
            {"role": "persona", "text": "Se busca persona para atención al cliente", "employer": "CIT Demo 1"},
            url="https://cit.example/1",
        ),
        search.listing(
            "CIT",
            {"role": "un talento con experiencia", "text": "Aviso legado CIT", "employer": "CIT Demo 2"},
            url="https://cit.example/2",
        ),
    ]
    search_refresh.save(cache_db, "CIT", cit_entries, "")
    items = {it["employer"]: it for it in search.search(source="CIT")["items"]}
    # Revisión OCR propia de CIT resuelve el oficio real desde la evidencia y conserva uncertain_title/score=None previos.
    assert items["CIT Demo 1"]["role"] == "atención al cliente"
    assert items["CIT Demo 1"]["review"] is True
    assert items["CIT Demo 1"]["uncertain_title"] is True
    assert items["CIT Demo 1"]["score"] is None
    assert items["CIT Demo 1"]["origins"][0]["role"] == "persona"
    # No aplica la nueva clasificación de Web/ATICMA a grupos sólo CIT.
    assert items["CIT Demo 2"]["role"] == "un talento con experiencia"
    assert not items["CIT Demo 2"].get("uncertain_title")

    # Grupo mixto CIT + Web: si CIT ya propuso un oficio aceptado por su propia revisión, prevalece.
    mixed_cit = search.listing(
        "CIT",
        {"role": "un talento con experiencia", "reference": "REF-MIX", "employer": "Firma Mixta"},
        url="https://cit.example/mix",
    )
    mixed_web = search.listing(
        "Web",
        {"role": "un talento con experiencia", "reference": "REF-MIX", "employer": "Firma Mixta"},
        url="https://web.example/mix",
    )
    search_refresh.save(cache_db, "CIT", [mixed_cit], "")
    search_refresh.save(cache_db, "Web", [mixed_web], "")
    mixed_item, = search.search(city="")["items"]
    assert set(mixed_item["sources"]) == {"CIT", "Web"}
    assert mixed_item["role"] == "un talento con experiencia"
    assert not mixed_item.get("uncertain_title")
