"""Search integration for CIT identities and local discards, with synthetic data."""

from contextlib import closing
from datetime import date
import json
import sqlite3

import pytest

from jobbot import search_refresh
from jobbot.cit.store import Store
from jobbot.db import tracking
from jobbot.matching import cit_target_key, target_key
from jobbot.search import listing, paths, search

TODAY = date(2026, 12, 27)
TEXT = "BUSCAMOS @ | VENDEDORES/AS T Para venta ambulante de budines"


@pytest.fixture
def isolated(tmp_path, monkeypatch):
    catalog = tmp_path / "catalog.db"
    cit = tmp_path / "cit.db"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    monkeypatch.setenv("CIT_DB_PATH", str(cit))
    monkeypatch.setenv("ATICMA_FILE", str(tmp_path / "synthetic.json"))
    store = Store(cit)
    store.init()
    return store, paths()[2], tmp_path / "separate-tracking.db"


def cit_item(role, fingerprint, *, publication="2026-12-01", shift="", reference="",
             evidence=TEXT, path="original"):
    item = listing("CIT", {
        "role": role, "employer": "Faro Demo", "text": evidence,
        "published": publication, "shift": shift, "reference": reference,
    }, url=f"https://cit.example.com/{path}")
    return dict(item, fingerprint=fingerprint)


def add_notice(store, notice_id, item, *, discarded=False):
    epoch_us = 1796137200000000
    with store.connect() as db:
        db.execute(
            """INSERT INTO cit_notices
               (id, fingerprint, text, role, employer, profile, email, phone, whatsapp,
                address, subject, evidence, reason, actionable, discarded, historical, discovered)
               VALUES (?, ?, ?, ?, ?, '', '', '', 0, '', '', '', '', 0, ?, 0, ?)""",
            (notice_id, item["fingerprint"], item["evidence"], item["role"],
             item["employer"], discarded, epoch_us),
        )
        post_id = f"post-{notice_id}"
        db.execute("INSERT INTO cit_posts VALUES (?, ?, ?, ?, 1)",
                   (post_id, item["url"], epoch_us, epoch_us))
        db.execute("INSERT INTO cit_post_notices VALUES (?, ?, '')", (post_id, notice_id))


@pytest.mark.parametrize(("fragment", "hint"), [
    ("contar con", None),
    ("a domicilio", None),
    ("Para incorporarse a nuestro", None),
    ("Puestos disponibles", None),
    ("lll ||| iii", "Cocinero"),
    ("lIl | lIl", "Cocinero"),
    ("Vacantes disponibles", "Cocinero"),
])
def test_cit_ocr_fragment_is_unscored_until_corrected(isolated, fragment, hint):
    store, cache, tracking_db = isolated
    evidence = f"Se busca {hint}" if hint else fragment
    item = cit_item(fragment, "fp-fragment", evidence=evidence)
    add_notice(store, 41, item)
    search_refresh.save(cache, "CIT", [item], "")

    before, = search(today=TODAY, source="CIT", tracking_db=tracking_db)["items"]
    assert before["score"] is None
    assert before["role"] == (hint or "Puesto por identificar")
    assert before["review"] and before["uncertain_title"]
    assert before["target_id"] == cit_target_key(item)
    assert before["notice_id"] == 41
    assert before["origins"][0]["role"] == fragment
    assert before["origins"][0]["url"] == item["url"]

    tracking.save_override(
        before["target_id"], {"role": "Peluquera a domicilio"},
        operation_id="correct-fragment", version=0, db_path=tracking_db,
    )
    after, = search(today=TODAY, source="CIT", tracking_db=tracking_db)["items"]
    assert after["target_id"] == before["target_id"]
    assert after["notice_id"] == before["notice_id"]
    assert after["origins"] == before["origins"]
    assert after["role"] == "Peluquera a domicilio"
    assert not after["uncertain_title"] and after["score"] is not None


@pytest.mark.parametrize("web_storage", ["catalog", "cache"])
@pytest.mark.parametrize(("title", "needs_review"), [
    ("Persona con experiencia", True),
    ("Peluquera a domicilio", False),
])
def test_mixed_cit_title_review_is_independent_of_origin_order(isolated, web_storage, title, needs_review):
    _, cache, tracking_db = isolated
    cit = cit_item(title.lower(), "fp-mixed", reference="1234", evidence=title.lower())
    web_url = "https://web.example.com/mixed"
    vacancy = {"role": title, "reference": "1234", "published": cit["published"]}
    search_refresh.save(cache, "CIT", [cit], "")
    if web_storage == "catalog":
        with closing(sqlite3.connect(paths()[1])) as db, db:
            db.execute("CREATE TABLE empresas (nombre TEXT, origen_url TEXT, evidencia_scraping TEXT)")
            db.execute("INSERT INTO empresas VALUES (?, ?, ?)",
                       (cit["employer"], web_url, json.dumps({"vacantes": [vacancy]})))
    else:
        web = listing("Web", vacancy, company=cit["employer"], url=web_url)
        search_refresh.save(cache, "Web", [web], "")

    item, = search(today=TODAY, tracking_db=tracking_db)["items"]
    expected_origins = [("Web", title, web_url), ("CIT", cit["role"], cit["url"])]
    if web_storage == "cache":
        expected_origins.reverse()
    assert [(o["source"], o["role"], o["url"]) for o in item["origins"]] == expected_origins
    assert item["target_id"] == cit_target_key(cit)
    assert bool(item.get("uncertain_title")) is needs_review
    assert item["review"] is needs_review
    assert (item["score"] is None) is needs_review
    assert item["role"] == ("Puesto por identificar" if needs_review else expected_origins[0][1])


def test_cit_cache_regeneration_keeps_historical_id_and_application(isolated):
    store, cache, tracking_db = isolated
    original = cit_item("@", "fp-budines")
    legacy = target_key(original)
    refreshed = cit_item("Vendedor/a ambulante", "fp-budines",
                         publication="2026-12-27", path="republicacion")
    other = cit_item("Enfermera profesional", "fp-enfermera",
                     evidence="Incorporar ENFERMERA PROFESIONAL", path="enfermera")
    add_notice(store, 11, original)
    add_notice(store, 22, other)
    search_refresh.save(cache, "CIT", [original, other], "")
    record = tracking.save_tracking(legacy, {
        "operation_id": "saved-from-31", "state": "postulada", "favorite": True,
        "notes": "Seguimiento histórico", "role": "@", "employer": "Faro Demo",
        "channel": "Presencial", "applied_on": "2026-12-01",
    }, db_path=tracking_db)
    history = tracking.history(legacy, db_path=tracking_db)

    def find(**filters):
        return search(today=TODAY, tracking_db=tracking_db, **filters)["items"]

    original_row = next(row for row in find() if row["notice_id"] == 11)
    assert original_row["role"] == "Vendedor/a ambulante"
    assert original_row["target_id"] == legacy and original_row["tracking"] == record
    assert original_row["origins"][0]["role"] == "@"

    hidden = tracking.set_discarded(
        legacy, True, operation_id="hide", version=0, db_path=tracking_db,
    )
    search_refresh.save(cache, "CIT", [refreshed, other], "", retain=True)
    search_refresh.save(cache, "CIT", [], "Fallo sintético.", retain=True)
    assert [row["notice_id"] for row in find()] == [22]
    row, = find(discarded=True)
    assert row["target_id"] == legacy and row["tracking"] == record
    assert row["notice_id"] == 11 and row["discard_version"] == hidden["version"]
    assert row["discarded"] and row["discard_available"]
    assert row["first_published"] == "2026-12-01" and row["last_published"] == "2026-12-27"
    assert row["origins"][0]["role"] == refreshed["role"]
    tracking.set_discarded(legacy, False, operation_id="restore", version=1, db_path=tracking_db)
    assert {row["notice_id"] for row in find()} == {11, 22}
    assert find(discarded=True) == []
    assert tracking.history(legacy, db_path=tracking_db) == history


@pytest.mark.parametrize("fingerprinted", [True, False])
def test_legacy_cit_discard_cannot_reappear_from_cached_corrected_title(isolated, fingerprinted):
    store, cache, tracking_db = isolated
    original = cit_item("@", "fp-local-discard")
    corrected = cit_item("Vendedor/a ambulante", "fp-local-discard")
    if not fingerprinted:
        corrected.pop("fingerprint")
    add_notice(store, 1, original, discarded=True)
    search_refresh.save(cache, "CIT", [corrected], "", retain=True)
    assert search(tracking_db=tracking_db)["items"] == []
    row, = search(discarded=True, tracking_db=tracking_db)["items"]
    assert row["notice_id"] == 1 and row["role"] == "Vendedor/a ambulante"
    assert row["discard_available"] and row["discard_version"] == 0
    restored = tracking.set_discarded(
        row["target_id"], False, operation_id="restore-legacy", version=0, db_path=tracking_db,
    )
    visible, = search(tracking_db=tracking_db)["items"]
    assert visible["discard_version"] == restored["version"] and not visible["discarded"]
    with store.connect() as conn:
        assert conn.execute("SELECT discarded FROM cit_notices WHERE id=1").fetchone()[0] == 1


def test_distinct_roles_and_shifts_on_same_asset_are_never_merged(isolated):
    _, cache, tracking_db = isolated
    partial = cit_item("Vendedor/a ambulante", "fp-shifts", shift="Parcial", reference="T-01")
    full = cit_item("Vendedor/a ambulante", "fp-shifts", shift="Completa", reference="T-02",
                    publication="2026-12-27")
    other = cit_item("Reposición", "fp-shifts", reference="T-03", publication="2026-12-27")
    search_refresh.save(cache, "CIT", [partial], "")
    search_refresh.save(cache, "CIT", [full, other], "", retain=True)
    rows = search(tracking_db=tracking_db)["items"]
    ids = {row["reference"]: row["target_id"] for row in rows}
    assert set(ids) == {"T-01", "T-02", "T-03"} and len(set(ids.values())) == 3
    tracking.set_discarded(ids["T-01"], True, operation_id="one-shift", version=0, db_path=tracking_db)
    assert {row["reference"] for row in search(tracking_db=tracking_db)["items"]} == {"T-02", "T-03"}


def test_discard_only_historical_id_survives_cache_replacement(isolated):
    _, cache, tracking_db = isolated
    old = cit_item("Vendedores/as", "fp-archive")
    new = cit_item("Vendedor/a ambulante", "fp-archive")
    search_refresh.save(cache, "CIT", [old], "")
    historical = target_key(old)
    assert historical != cit_target_key(new)
    tracking.set_discarded(historical, True, operation_id="migrated-hide", version=0, db_path=tracking_db)
    search_refresh.save(cache, "CIT", [new], "", retain=True)
    row, = search(discarded=True, tracking_db=tracking_db)["items"]
    assert row["target_id"] == historical
    assert row["role"] == new["role"] and row["discard_available"]
    assert search(tracking_db=tracking_db)["total"] == 0


def test_separate_tracking_db_and_archived_filter_keep_catalogue_path(isolated):
    _, cache, tracking_db = isolated
    web = listing("Web", {"role": "Caja", "employer": "Faro Demo"},
                  url="https://jobs.example.com/caja")
    search_refresh.save(cache, "Web", [web], "")
    target = target_key(web)
    tracking.save_profile({"roles": ["Administración"], "city": "Miramar"}, db_path=tracking_db)
    tracking.save_tracking(target, {"operation_id": "archive", "state": "archivada"}, db_path=tracking_db)
    assert search(tracking_db=tracking_db)["items"] == []
    assert search(tracking_db=tracking_db, state="archivada")["items"][0]["target_id"] == target
    assert search()["items"][0]["target_id"] == target
    assert search(tracking_db=tracking_db)["ranking_profile_version"] != search()["ranking_profile_version"]


def test_discard_read_failure_disables_writes_but_keeps_cached_jobs(isolated, monkeypatch):
    import sqlite3

    _, cache, tracking_db = isolated
    item = cit_item("Reposición", "fp-keep")
    unowned = listing("Web", {"role": "Caja"})
    search_refresh.save(cache, "CIT", [item], "")
    search_refresh.save(cache, "Web", [unowned], "")
    before = search(tracking_db=tracking_db)
    assert not next(row for row in before["items"] if row["role"] == "Caja")["discard_available"]

    def failed(**kwargs):
        raise sqlite3.OperationalError("sintético")

    monkeypatch.setattr(tracking, "list_discards", failed)
    result = search(tracking_db=tracking_db)
    assert len(result["items"]) == 2
    assert all(not row["discard_available"] for row in result["items"])
    assert "No se pudieron leer los descartes locales." in result["warnings"]


def test_unreadable_cit_vacancy_survives_local_and_public_ingestion(isolated):
    from types import SimpleNamespace

    store, cache, tracking_db = isolated
    text = "BUSCAMOS £"
    add_notice(store, 1, cit_item("", "unreadable", evidence=text))
    feed = search_refresh.Feed()
    feed.notices = {
        "unreadable": dict(role="", text=text, employer="Faro Demo"),
        "ad": dict(role="", text=text, reason="Publicidad"),
        "empty": dict(role="", text="£"),
    }
    feed.finish_post(SimpleNamespace(published="2026-12-01", url="https://cit.example.com/original"),
                     list(feed.notices))
    entry, = feed.entries
    assert entry["fingerprint"] == "unreadable"
    for entries in ([], [entry]):
        search_refresh.save(cache, "CIT", entries, "")
        row, = search(today=TODAY, tracking_db=tracking_db)["items"]
        assert row["role"] == "Puesto por identificar"
        assert row["uncertain_title"] and row["score"] is None
        assert row["notice_id"] == 1
