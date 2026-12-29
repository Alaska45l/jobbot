"""Synthetic P1-C tests for source refresh diagnostics, cache provenance and SQLite compatibility."""

from __future__ import annotations

import asyncio
from contextlib import closing
from datetime import datetime, timedelta
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace

from fastapi.testclient import TestClient

from jobbot import search, search_refresh
from jobbot.cit import web
from jobbot.cit.store import Store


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
