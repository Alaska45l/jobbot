"""JobBot 3.1 backend tests with synthetic SQLite data and collectors."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date
import json
import sqlite3

import pytest

from jobbot import search_refresh
from jobbot.cit.store import Store
from jobbot.db import manager, tracking
from jobbot.search import listing, paths, search

TODAY = date(2026, 12, 27)


@pytest.fixture
def local(monkeypatch, tmp_path):
    catalog = tmp_path / "catalog.db"
    cit = tmp_path / "cit.db"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    monkeypatch.setenv("CIT_DB_PATH", str(cit))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "CIT,Web,ATICMA")
    monkeypatch.setenv("JOBBOT_WEB_SITES", "https://jobs.example.com")
    monkeypatch.setenv("ATICMA_FILE", str(tmp_path / "directory.json"))
    return catalog, cit, paths()[2]


def test_legacy_migration_double_and_restore(local, tmp_path):
    catalog, _, _ = local
    with closing(sqlite3.connect(catalog)) as conn, conn:
        for statement in manager._DDL_STATEMENTS:
            conn.execute(statement)
        conn.execute(
            "INSERT INTO empresas(id,nombre,dominio) VALUES (1,'Faro Demo','example.com')"
        )
    assert tracking.get_profile()["city"] == "Mar del Plata"
    assert tracking.list_tracking() == []
    before = catalog.read_bytes()
    assert tracking.history("vac-test") == []
    assert catalog.read_bytes() == before

    manager.init_db(catalog)
    original = tracking.save_profile({"experience_months": 0, "roles": ["Caja"]})
    record = tracking.save_tracking("vac-test", {
        "operation_id": "save-1", "employer": "Faro Demo", "role": "Caja",
        "favorite": True, "state": "guardada",
    })
    manager.init_db(catalog)
    backup = tmp_path / "restore.db"
    with closing(sqlite3.connect(catalog)) as source, closing(sqlite3.connect(backup)) as target:
        source.backup(target)
        assert target.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert target.execute("PRAGMA foreign_key_check").fetchall() == []
        assert target.execute("SELECT id, nombre FROM empresas").fetchall() == [(1, "Faro Demo")]
    assert tracking.get_profile(db_path=backup) == original
    assert tracking.list_tracking(db_path=backup) == [record]
    assert tracking.history("vac-test", db_path=backup)[0]["state"] == "guardada"


def test_migration_failure_rolls_back_ddl(local, monkeypatch):
    catalog, _, _ = local
    with closing(sqlite3.connect(catalog)) as conn, conn:
        conn.execute("CREATE TABLE marcador(valor TEXT)")
        conn.execute("INSERT INTO marcador VALUES ('sintético')")
    install = tracking.init_tracking

    def fail(conn):
        install(conn)
        raise sqlite3.IntegrityError("synthetic migration failure")

    monkeypatch.setattr(tracking, "init_tracking", fail)
    with pytest.raises(sqlite3.IntegrityError):
        manager.init_db(catalog)
    with closing(sqlite3.connect(catalog)) as conn:
        assert conn.execute("SELECT valor FROM marcador").fetchone() == ("sintético",)
        assert conn.execute(
            "SELECT name FROM sqlite_master WHERE name LIKE 'jobbot_%' OR name='empresas'"
        ).fetchall() == []


def test_write_concurrency_and_rollback(local):
    catalog, _, _ = local
    first = {"operation_id": "once", "state": "guardada", "role": "Caja"}
    with ThreadPoolExecutor(2) as workers:
        first_results = list(workers.map(lambda _: tracking.save_tracking("vac-test", first), range(2)))
    assert first_results[0] == first_results[1]
    assert len(tracking.history("vac-test")) == 1

    with pytest.raises(RuntimeError):
        tracking.save_tracking("vac-test", dict(first, state="archivada"))
    with pytest.raises(RuntimeError):
        tracking.save_tracking("vac-test", {"operation_id": "stale", "version": 0, "notes": "stale"})

    with closing(sqlite3.connect(catalog)) as conn, conn:
        conn.execute("""CREATE TRIGGER reject_history BEFORE INSERT ON jobbot_tracking_history
                        BEGIN SELECT RAISE(ABORT, 'synthetic history failure'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        tracking.save_tracking("vac-test", {"operation_id": "rollback", "version": 1, "notes": "revertir"})
    assert tracking.list_tracking() == [first_results[0]]
    assert len(tracking.history("vac-test")) == 1
    assert tracking.save_tracking("vac-test", first) == first_results[0]


def test_manual_kinds_and_confirmed_application(local):
    linked = tracking.save_tracking("", {
        "operation_id": "linked", "employer": "Faro Demo", "role": "Reposición",
        "state": "por_preparar",
    })
    spontaneous = tracking.save_tracking("", {
        "operation_id": "spontaneous", "kind": "espontanea", "employer": "Faro Demo",
    })
    assert linked["target_id"] != spontaneous["target_id"]
    with pytest.raises(RuntimeError):
        tracking.save_tracking("", {
            "operation_id": "duplicate", "employer": "FARO DEMO", "role": "reposición",
        })
    with pytest.raises(ValueError):
        tracking.save_tracking("emp-123", {"operation_id": "bad-target", "role": "Caja"})
    with pytest.raises(ValueError):
        tracking.save_tracking(linked["target_id"], {
            "operation_id": "not-sent", "version": 1, "state": "postulada",
        })
    payload = {
        "operation_id": "reported", "version": 1, "state": "postulada",
        "applied_on": "2026-12-27", "channel": "Presencial",
        "notes": "Registro de ejemplo", "reminder": "2027-01-02", "next_action": "Consultar",
        "cv": "CV_demo",
    }
    reported = tracking.save_tracking(linked["target_id"], payload)
    assert tracking.save_tracking(linked["target_id"], payload) == reported
    assert [event["state"] for event in tracking.history(linked["target_id"])] == [
        "por_preparar", "postulada",
    ]
    assert reported["version"] == 2


def test_cit_cached_first_and_republished(local, monkeypatch):
    _, cit, cache = local

    def entry(published, path):
        item = listing("CIT", {
            "title": "Cajera", "employer": "Faro Demo", "published": published,
            "reference": "FR-01", "location": "Mar del Plata",
        }, url=f"https://cit.example.com/{path}")
        return dict(item, fingerprint="synthetic-notice")

    original = entry("2026-12-01", "original")
    newer = entry("2026-12-27", "repost")
    search_refresh.save(cache, "CIT", [original], "")
    before = search("caja", today=TODAY)["items"][0]
    assert before["notice_id"] is None and before["target_id"]
    tracking.save_tracking(before["target_id"], {
        "operation_id": "cached-save", "state": "guardada", "favorite": True,
    })

    async def collect(source):
        assert source == "CIT"
        return [newer]

    monkeypatch.setattr(search_refresh, "collect", collect)
    asyncio.run(search_refresh.refresh("CIT"))
    store = Store(cit)
    store.init()
    with store.connect() as conn:
        conn.execute("""INSERT INTO cit_notices(
            id, fingerprint, text, role, employer, profile, email, phone,
            whatsapp, address, subject, evidence, reason, actionable, historical, discovered
        ) VALUES (17, 'synthetic-notice', 'Ref. FR-01', 'Cajera', 'Faro Demo',
            '', '', '', 0, '', '', '', '', 0, 0, 1798383600000000)""")
        conn.execute("""INSERT INTO cit_posts VALUES
            ('original', 'https://cit.example.com/original', 1796137200000000, 1796137200000000, 1)""")
        conn.execute("INSERT INTO cit_post_notices VALUES ('original',17,'')")
    after = search("caja", today=TODAY, favorite=True)["items"][0]
    assert after["target_id"] == before["target_id"]
    assert after["notice_id"] == 17
    assert after["tracking"]["state"] == "guardada"
    assert after["first_published"] == "2026-12-01"
    assert after["published"] == "2026-12-27"
    assert {publication["url"] for publication in after["publications"]} == {
        "https://cit.example.com/repost", "https://cit.example.com/original",
    }
    assert all("fingerprint" not in origin for origin in after["origins"])
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) FROM cit_attempts").fetchone()[0] == 0


def test_rank_filters_source_failures_and_distinct_posts(local, monkeypatch):
    _, _, cache = local
    tracking.save_profile({
        "roles": ["caja", "reposición", "atención al cliente", "administración", "comercial"],
        "experience_months": 0, "skills": ["POS"], "shifts": ["Parcial"],
        "modalities": ["Presencial"], "availability": ["Mañana"], "channels": ["Correo"],
    })
    common = {
        "employer": "Faro Demo", "location": "Mar del Plata", "reference": "FR-21",
        "shift": "Parcial", "modality": "Presencial", "availability": ["Mañana"],
        "email": "shared@example.com", "datePosted": "2026-12-25",
    }
    data = [
        listing("Web", dict(common, title="Cajera", experience_months=0,
                            mandatory=["POS"], skills=["POS"], validThrough="2026-12-27"),
                url="https://jobs.example.com/careers"),
        listing("Web", dict(common, title="Reposición", experience_months=12,
                            validThrough="2026-12-26"),
                url="https://jobs.example.com/careers"),
        listing("Web", dict(common, title="Caja", modality="Remota"),
                url="https://jobs.example.com/careers"),
    ]
    directory = listing("ATICMA", {"employer": "Directorio Demo", "location": "Mar del Plata"},
                        url="https://directory.example.com")
    search_refresh.save(cache, "Web", data, "")
    search_refresh.save(cache, "ATICMA", [directory], "")
    before_stamp = search()["states"]["Web"]["stamp"]

    async def collect(source):
        raise OSError("private synthetic diagnostic")

    monkeypatch.setattr(search_refresh, "collect", collect)
    asyncio.run(search_refresh.refresh("Web"))
    result = search("caja, reposición", today=TODAY, sort="score")
    assert result["total"] == 3
    assert len({item["target_id"] for item in result["items"]}) == 3
    assert result["states"]["Web"]["stamp"] == before_stamp
    assert result["states"]["Web"]["last_attempt"] and result["states"]["Web"]["error"]
    assert "private synthetic diagnostic" not in json.dumps(result)
    head, _, expired = result["items"]
    assert head["status"] == "Vigente" and expired["status"] == "Vencida"
    reasons = {reason["criterion"]: reason["status"] for reason in head["reasons"]}
    assert reasons["experiencia"] == "cumplido"
    assert reasons["obligatorios"] == "cumplido"
    assert reasons["habilidades"] == "deseable"
    assert search("caja, reposición", source="Web", shift="Parcial", channel="Correo",
                  age="7", modality="Presencial", hide_expired=True, today=TODAY)["total"] == 1
    assert search(section="companies")["items"][0]["target_id"].startswith("emp-")
    tracking.save_profile({"weights": dict.fromkeys(tracking.get_profile()["weights"], 0)})
    assert search("caja", today=TODAY)["items"][0]["score"] is None


def test_old_cache_and_source_corruption_isolated(local):
    _, _, cache = local
    item = listing("CIT", {"title": "Administración",
                           "evidence": "Se busca personal sin experiencia"})
    for key in ("skills", "mandatory", "availability", "experience_months", "catalog_key"):
        item.pop(key)
    with closing(sqlite3.connect(cache)) as conn, conn:
        conn.execute("CREATE TABLE public_search(source TEXT PRIMARY KEY, stamp, error, items)")
        conn.execute("INSERT INTO public_search VALUES ('CIT','old','',?)", (json.dumps([item]),))
        conn.execute("INSERT INTO public_search VALUES ('Web','old','','broken')")
    result = search("administración")
    assert result["total"] == 1
    assert result["states"]["Web"]["error"]
    assert result["states"]["CIT"]["last_attempt"] == "old"


def test_republication_validity_uses_latest_edition_without_erasing_evidence(local, monkeypatch):
    _, _, cache = local
    common = {"employer": "Faro Demo", "title": "Administración", "reference": "A-12"}
    older = listing("Web", dict(common, published="2026-12-01", text="Vence 10/12/2026"),
                    url="https://jobs.example.com/a-12")
    newer = listing("Web", dict(common, published="2026-12-26", text="Postulaciones hasta: 2027-01-05"),
                    url="https://jobs.example.com/relanzamiento/a-12")
    search_refresh.save(cache, "Web", [older], "")
    result = search(today=TODAY)["items"][0]
    assert result["status"] == "Vencida"

    async def collect(source):
        return [newer]

    monkeypatch.setattr(search_refresh, "collect", collect)
    asyncio.run(search_refresh.refresh("Web"))
    refreshed = search(today=TODAY, hide_expired=True)["items"][0]
    assert refreshed["target_id"] == result["target_id"]
    assert refreshed["status"] == "Vigente" and refreshed["until"] == "2027-01-05"
    assert refreshed["first_published"] == "2026-12-01"
    assert refreshed["last_published"] == "2026-12-26"
    assert len(refreshed["origins"]) == 2


def test_cit_same_asset_keeps_distinct_roles_and_only_verified_management(local):
    _, cit, cache = local
    store = Store(cit)
    store.init()
    with store.connect() as conn:
        conn.execute("""INSERT INTO cit_notices(
            id, fingerprint, text, role, employer, profile, email, phone,
            whatsapp, address, subject, evidence, reason, actionable, historical, discovered
        ) VALUES (17, 'multiple-roles', '', 'Cajera', 'Faro Demo',
            '', '', '', 0, '', '', '', '', 0, 0, 1798383600000000)""")
    rows = [
        dict(listing("CIT", {"title": role, "employer": "Faro Demo"}, url="https://cit.example.com/1"),
             fingerprint="multiple-roles")
        for role in ("Caja", "Reposición")
    ]
    search_refresh.save(cache, "CIT", rows, "")
    items = {item["role"]: item for item in search(today=TODAY)["items"]}
    assert items["Caja"]["notice_id"] == 17
    assert items["Reposición"]["notice_id"] is None
    assert items["Caja"]["target_id"] != items["Reposición"]["target_id"]


@pytest.mark.parametrize("schema", ["empty", "profile", "tracking", "normal", "damaged", "view"])
def test_catalogue_initialization_and_failures_keep_valid_cache(local, schema):
    catalog, _, cache = local
    if schema == "empty":
        catalog.touch()
    elif schema == "profile":
        tracking.save_profile({"roles": ["Caja"]})
    elif schema == "tracking":
        tracking.save_tracking("vac-example", {"operation_id": "test", "state": "guardada"})
    elif schema == "damaged":
        catalog.write_bytes(b"non-SQLite synthetic test content")
    elif schema == "view":
        with closing(sqlite3.connect(catalog)) as db, db:
            db.execute("CREATE VIEW empresas AS SELECT 'Faro Demo' AS nombre")
    else:
        manager.init_db(catalog)
        with manager.get_connection(catalog) as db:
            db.execute("INSERT INTO empresas(nombre, dominio) VALUES ('Faro Demo', 'example.com')")

    cached = listing("Web", {"title": "Caja", "employer": "Faro Caché"},
                     url="https://example.com/caja")
    search_refresh.save(cache, "Web", [cached], "")
    before = catalog.read_bytes(), cache.read_bytes()

    result = search("caja", today=TODAY)
    assert [item["employer"] for item in result["items"]] == ["Faro Caché"]
    assert not result["states"]["Web"]["error"]
    for source in ("Web", "ATICMA"):
        assert (f"{source} · No se pudo leer la base local." in result["warnings"]) == (
            schema in {"damaged", "view"}
        )
    if schema == "normal":
        directory = search(section="companies", today=TODAY)
        assert [item["employer"] for item in directory["items"]] == ["Faro Demo"]
    assert (catalog.read_bytes(), cache.read_bytes()) == before


def test_uninitialized_catalogue_reports_damaged_cache_separately(local):
    catalog, _, cache = local
    tracking.save_profile({"roles": ["Caja"]})
    cache.write_bytes(b"non-SQLite synthetic cache content")
    before = catalog.read_bytes(), cache.read_bytes()

    result = search(today=TODAY)
    assert result["items"] == []
    assert result["states"]["Actualización"]["error"] == "No se pudo leer la copia local."
    assert not any("No se pudo leer la base local." in warning for warning in result["warnings"])
    assert (catalog.read_bytes(), cache.read_bytes()) == before
