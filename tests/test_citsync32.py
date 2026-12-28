"""CIT and Explore discard transitions in isolated databases with no delivery."""

import os
import sqlite3
import subprocess
import sys
from contextlib import contextmanager
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlencode

import pytest
from fastapi.testclient import TestClient

from jobbot import search_refresh
from jobbot.cit import web
from jobbot.cit.store import Draft, Store
from jobbot.db import tracking
from jobbot.search import listing, paths, search

ORIGIN = "http://127.0.0.1:8766"
HEADERS = {"Origin": ORIGIN}


@pytest.fixture
def local(tmp_path, monkeypatch):
    catalog, cit = tmp_path / "catalog.db", tmp_path / "cit.db"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    monkeypatch.setenv("CIT_DB_PATH", str(cit))
    monkeypatch.setenv("ATICMA_FILE", str(tmp_path / "synthetic.json"))
    store = Store(cit)
    store.init()
    items = []
    for notice_id, name in ((11, "Faro Demo"), (22, "Costa Demo")):
        text = f"Buscamos Barista\nEmpresa: {name}\nEnviar CV a empleo@example.com"
        url = f"https://cit.example.com/{notice_id}"
        fingerprint = f"synthetic-{notice_id}"
        with store.connect() as conn:
            conn.execute(
                """INSERT INTO cit_notices
                  (id,fingerprint,text,role,employer,profile,email,phone,whatsapp,address,
                   subject,evidence,reason,actionable,historical,discovered)
                  VALUES (?, ?, ?, 'Barista', ?, 'CV_Barista', 'empleo@example.com', '', 0, '',
                          '', '', '', 0, 0, 1798383600000000)""",
                (notice_id, fingerprint, text, name),
            )
            conn.execute("INSERT INTO cit_posts VALUES (?, ?, 1798383600000000, 1798383600000000, 1)",
                         (str(notice_id), url))
            conn.execute("INSERT INTO cit_post_notices VALUES (?, ?, '')", (str(notice_id), notice_id))
        items.append(dict(listing("CIT", {"role": "Barista", "employer": name, "text": text}, url=url),
                          fingerprint=fingerprint))
    search_refresh.save(paths()[2], "CIT", items, "")
    app = web.create_app(store, frozenset(), port=8766, start_workers=False, tracking_db=catalog)
    with TestClient(app, base_url=ORIGIN, follow_redirects=False) as client:
        yield client, store, catalog


def row_for(notice_id, *, discarded=False):
    return next(row for row in search(discarded=discarded)["items"] if row["notice_id"] == notice_id)


class Forms(HTMLParser):
    def __init__(self):
        super().__init__()
        self.current = None
        self.forms = []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "form":
            self.current = {"action": attrs.get("action"), "fields": {}}
            self.forms.append(self.current)
        elif tag == "input" and self.current is not None and attrs.get("name"):
            self.current["fields"][attrs["name"]] = attrs.get("value", "")

    def handle_endtag(self, tag):
        if tag == "form":
            self.current = None


def form_for(page, action, **fields):
    assert page.status_code in (200, 503)
    parser = Forms()
    parser.feed(page.text)
    forms = [
        form for form in parser.forms
        if form["action"] == action and all(form["fields"].get(key) == value for key, value in fields.items())
    ]
    assert len(forms) == 1
    return forms[0]


def discard_form(page, target_id, intent):
    return form_for(page, "/oportunidades/descarte", target_id=target_id, intent=intent)


def submit(client, form):
    return client.post(form["action"], headers=HEADERS, data=form["fields"])


def native(client, intent, notice_id=11):
    return submit(client, form_for(client.get(f"/avisos/{notice_id}"), f"/avisos/{notice_id}/{intent}"))


def explore(client, intent, target_id, path=None):
    path = path or ("/buscar?discarded=1" if intent == "restore" else "/buscar")
    page = client.get(path)
    assert page.status_code == 200
    return submit(client, discard_form(page, target_id, intent))


def draft(store, status):
    draft = Draft(
        "empleo@example.com", "Demo <demo@example.com>", "CV_Barista", "Asunto demo",
        "Borrador sintético", "Demo.pdf", b"%PDF-synthetic", "<demo@example.com>", "demo",
    )
    store.save_draft(11, draft)
    if status != "borrador":
        with store.connect() as conn:
            conn.execute("UPDATE cit_outbox SET status=? WHERE notice_id=11", (status,))


def outbox(store):
    with store.connect() as conn:
        return dict(conn.execute("SELECT * FROM cit_outbox WHERE notice_id=11").fetchone())


def test_cit_and_explore_alternate_without_resurrection_or_lost_draft(local):
    client, store, catalog = local
    target = row_for(11)["target_id"]
    sibling = row_for(22)["target_id"]
    tracked = tracking.save_tracking(target, {
        "operation_id": "tracked", "state": "postulada", "role": "Barista",
        "favorite": True, "notes": "Nota sintética", "applied_on": "2026-12-26", "channel": "Correo",
    }, db_path=catalog)
    events = tracking.history(target, db_path=catalog)
    draft(store, "borrador")
    original = outbox(store)

    assert native(client, "descartar").status_code == 303
    assert row_for(11, discarded=True)["discard_version"] == 0
    assert explore(client, "restore", target).status_code == 303
    assert row_for(11)["discard_version"] == 1 and not store.get_notice(11)["discarded"]
    assert 'href="/avisos/11"' in client.get("/buscar").text
    reopened = client.get("/avisos/11")
    assert reopened.context["can_edit"]
    assert form_for(reopened, "/avisos/11/preparar")
    assert native(client, "descartar").status_code == 303
    assert row_for(11, discarded=True)["discard_version"] == 2
    assert native(client, "restaurar").status_code == 303
    assert row_for(11)["discard_version"] == 3 and not store.get_notice(11)["discarded"]
    discarded = explore(client, "discard", target)
    assert discarded.status_code == 303 and store.get_notice(11)["discarded"]
    assert '/avisos/11"' not in client.get("/").text
    assert '/avisos/11"' in client.get("/descartados").text
    assert explore(client, "undo", target, path=discarded.headers["location"]).status_code == 303
    assert client.get("/avisos/11").context["can_edit"]
    assert row_for(11)["discard_version"] == 5
    assert row_for(22)["target_id"] == sibling
    assert outbox(store) == original
    assert tracking.history(target, db_path=catalog) == events
    assert tracking.list_tracking(db_path=catalog) == [tracked]


@pytest.mark.parametrize("status", ["pendiente", "enviando", "aceptado"])
def test_native_discard_keeps_delivery_safe(local, status):
    client, store, _ = local
    draft(store, status)
    original = outbox(store)
    if status == "pendiente":
        result = native(client, "descartar")
        assert result.status_code == 303
        assert native(client, "restaurar").status_code == 303
        restored = outbox(store)
        assert restored["status"] == "obsoleto"
        assert restored["pdf"] == original["pdf"] and restored["body"] == original["body"]
        assert store.status_counts()["queued"] == 0
    else:
        # CIT hides its controls during delivery. Explorar's visible form still
        # reaches the server-side guard.
        target = row_for(11)["target_id"]
        result = explore(client, "discard", target)
        assert result.status_code == 409
        assert row_for(11)["discard_version"] == 0
        assert not store.get_notice(11)["discarded"]
        assert outbox(store) == original
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) FROM cit_attempts").fetchone()[0] == 0


def test_partial_write_is_visible_and_retry_is_safe(local, monkeypatch):
    client, store, catalog = local
    target = row_for(11)["target_id"]
    tracking.set_discarded(target, False, operation_id="restore", version=0, db_path=catalog)
    draft(store, "borrador")
    initial = outbox(store)

    def fail(*args, **kwargs):
        raise sqlite3.OperationalError("detalle sintético interno")

    with monkeypatch.context() as patch:
        patch.setattr(store, "set_discarded", fail)
        result = native(client, "descartar")
        assert result.status_code == 503 and "El aviso CIT sigue igual." in result.text
        assert not store.get_notice(11)["discarded"]

    with monkeypatch.context() as patch:
        patch.setattr(tracking, "set_discarded", fail)
        result = native(client, "descartar")
        assert result.status_code == 503 and "El aviso CIT sigue igual." in result.text
        assert 'href="/buscar?discarded=1"' in result.text and "detalle sintético interno" not in result.text
        assert "Reintentar la sincronización" in result.text
        assert not store.get_notice(11)["discarded"] and outbox(store) == initial
        assert row_for(11)["discard_version"] == 1
    assert submit(client, form_for(result, "/avisos/11/descartar")).status_code == 303
    assert row_for(11, discarded=True)["discard_version"] == 2


def test_restoring_legacy_discard_never_requeues_pending_draft(local):
    client, store, _ = local
    draft(store, "pendiente")
    with store.connect() as conn:
        conn.execute("UPDATE cit_notices SET discarded=1 WHERE id=11")
    assert native(client, "restaurar").status_code == 303
    assert outbox(store)["status"] == "obsoleto"
    assert outbox(store)["pdf"] == b"%PDF-synthetic"
    assert store.status_counts()["queued"] == 0


def test_concurrent_explore_change_is_not_overwritten(local, monkeypatch):
    client, store, catalog = local
    target = row_for(11)["target_id"]
    tracking.set_discarded(target, False, operation_id="explicit", version=0, db_path=catalog)
    update = tracking.set_discarded

    def concurrent_change(*args, **kwargs):
        update(target, True, operation_id="other-client", version=1, db_path=catalog)
        update(target, False, operation_id="other-restored", version=2, db_path=catalog)
        return update(*args, **kwargs)

    monkeypatch.setattr(tracking, "set_discarded", concurrent_change)
    result = native(client, "descartar")
    assert result.status_code == 409 and "Explorar cambió mientras tanto" in result.text
    assert not store.get_notice(11)["discarded"] and row_for(11)["discard_version"] == 3


def test_ambiguous_link_leaves_both_stores_unchanged(local, monkeypatch):
    client, store, catalog = local
    target = row_for(11)["target_id"]
    before = tracking.set_discarded(target, False, operation_id="explicit", version=0, db_path=catalog)
    item = row_for(11)
    item["origins"].append({"source": "CIT", "notice_id": 22})
    monkeypatch.setattr(web, "discard_items", lambda **kwargs: iter([(item, {11, 22})]))
    result = native(client, "descartar")
    assert result.status_code == 409 and "más de una coincidencia" in result.text
    assert not store.get_notice(11)["discarded"] and not store.get_notice(22)["discarded"]
    assert tracking.list_discards(db_path=catalog) == {target: before}

@pytest.mark.parametrize("missing", ["role", "ready"])
@pytest.mark.parametrize("related", [False, True])
def test_cit_notice_absent_from_search(local, missing, related):
    client, store, catalog = local
    target = row_for(11 if related else 22)["target_id"]
    tracking.set_discarded(target, False, operation_id="existing", version=0, db_path=catalog)
    search_refresh.save(paths()[2], "CIT", [], "")
    with store.connect() as conn:
        if missing == "role":
            conn.execute("UPDATE cit_notices SET role='', text='Aviso sintético ilegible' WHERE id=11")
        else:
            conn.execute("UPDATE cit_notices SET discarded=1 WHERE id=11")
            conn.execute("UPDATE cit_posts SET ready=0 WHERE id='11'")
    assert not any(row["notice_id"] == 11 for row in search()["items"])
    intent = "descartar" if missing == "role" else "restaurar"
    result = native(client, intent)
    assert result.status_code == (409 if related else 303)
    assert bool(store.get_notice(11)["discarded"]) == ((missing == "ready") if related else (missing == "role"))
    assert tracking.list_discards(db_path=catalog)[target]["version"] == 1


def test_explore_rolls_back_cit_on_catalog_error(local, monkeypatch):
    client, store, catalog = local
    target = row_for(11)["target_id"]
    draft(store, "pendiente")
    initial = outbox(store)
    form = discard_form(client.get("/buscar"), target, "discard")

    def fail(*args, **kwargs):
        raise sqlite3.OperationalError("error sintético")

    with monkeypatch.context() as patch:
        patch.setattr(tracking, "set_discarded", fail)
        result = submit(client, form)
        assert "discard_notice=read" in result.headers["location"]
        assert not store.get_notice(11)["discarded"]
        assert outbox(store) == initial
        assert tracking.list_discards(db_path=catalog) == {}

    result = submit(client, form)
    assert result.status_code == 303 and store.get_notice(11)["discarded"]
    assert outbox(store)["status"] == "obsoleto"
    assert outbox(store)["pdf"] == initial["pdf"]
    assert explore(client, "undo", target, result.headers["location"]).status_code == 303
    assert not store.get_notice(11)["discarded"] and store.status_counts()["queued"] == 0
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) FROM cit_attempts").fetchone()[0] == 0


def test_explore_retries_cit_commit_without_replaying_old_state(local, monkeypatch):
    client, store, catalog = local
    target = row_for(11)["target_id"]
    form = discard_form(client.get("/buscar"), target, "discard")
    with monkeypatch.context() as patch:
        fail_cit_commit(store, patch)
        result = submit(client, form)
    assert result.status_code == 503 and "El cambio se guardó en Explorar." in result.text
    assert not store.get_notice(11)["discarded"]
    retry = form_for(result, "/oportunidades/descarte")
    assert retry == form
    assert submit(client, retry).status_code == 303
    assert store.get_notice(11)["discarded"]
    assert tracking.list_discards(db_path=catalog)[target]["version"] == 1
    assert explore(client, "restore", target).status_code == 303
    stale = submit(client, retry)
    assert "discard_notice=conflict" in stale.headers["location"]
    assert not store.get_notice(11)["discarded"]

def fail_cit_commit(store, patch):
    connect = store.connect

    @contextmanager
    def broken_connection():
        with connect() as conn:
            yield conn
            if conn.in_transaction:
                raise sqlite3.OperationalError("fallo sintético de commit CIT")

    patch.setattr(store, "connect", broken_connection)


@pytest.mark.parametrize(("interrupted", "opposite"), [
    ("discard", "restore"),
    ("discard", "undo"),
    ("restore", "discard"),
])
def test_explore_opposite_action_recovers_live_store(local, monkeypatch, interrupted, opposite):
    client, store, catalog = local
    target = row_for(11)["target_id"]
    draft(store, "pendiente")
    original = outbox(store)
    if interrupted == "restore":
        assert explore(client, "discard", target).status_code == 303
    with monkeypatch.context() as patch:
        fail_cit_commit(store, patch)
        failure = explore(client, interrupted, target)
    assert failure.status_code == 503
    assert bool(store.get_notice(11)["discarded"]) == (interrupted == "restore")
    assert store.claim(frozenset(), daily_limit=10, interval=0) is None
    decision = tracking.list_discards(db_path=catalog)[target]
    if opposite == "undo":
        query = urlencode({
            "undo_target": target,
            "undo_operation": decision["discard_operation_id"],
            "undo_next": "/buscar",
        })
        result = explore(client, "undo", target, path=f"/buscar?{query}")
    else:
        result = explore(client, opposite, target)
    assert result.status_code == 303
    final = tracking.list_discards(db_path=catalog)[target]
    assert final["version"] == decision["version"] + 1
    assert bool(final["discarded"]) == bool(store.get_notice(11)["discarded"]) == (opposite == "discard")
    assert outbox(store)["status"] == "obsoleto"
    assert outbox(store)["pdf"] == original["pdf"] and outbox(store)["body"] == original["body"]
    stale = submit(client, form_for(failure, "/oportunidades/descarte"))
    assert stale.status_code == 303 and "discard_notice=conflict" in stale.headers["location"]
    assert tracking.list_discards(db_path=catalog)[target] == final
    with store.connect() as conn:
        for table in ("cit_discard_intents", "cit_attempts"):
            assert conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0


def test_native_retries_cit_commit_without_overwriting_newer_decision(local, monkeypatch):
    client, store, catalog = local
    target = row_for(11)["target_id"]
    tracking.set_discarded(target, False, operation_id="existing", version=0, db_path=catalog)
    with monkeypatch.context() as patch:
        fail_cit_commit(store, patch)
        result = native(client, "descartar")
    assert result.status_code == 503 and "El cambio se guardó en Explorar." in result.text
    assert not store.get_notice(11)["discarded"]
    retry = form_for(result, "/avisos/11/descartar")
    assert submit(client, retry).status_code == 303 and store.get_notice(11)["discarded"]
    assert row_for(11, discarded=True)["discard_version"] == 2
    assert explore(client, "restore", target).status_code == 303
    assert submit(client, retry).status_code == 409
    assert not store.get_notice(11)["discarded"] and row_for(11)["discard_version"] == 3


def _submit_and_interrupt(action, target, undo_url, when):
    """Run a visible form in a dedicated process and stop it at the catalog boundary."""
    store = Store(Path(os.environ["CIT_DB_PATH"]))
    catalog = Path(os.environ["JOBBOT_DB_PATH"])
    app = web.create_app(store, frozenset(), port=8766, start_workers=False, tracking_db=catalog)
    operation = "undo_discard" if action == "undo" else "set_discarded"
    write = getattr(tracking, operation)

    def interrupted(*args, **kwargs):
        if when == "after":
            write(*args, **kwargs)
        os._exit(73)

    setattr(tracking, operation, interrupted)
    with TestClient(app, base_url=ORIGIN, follow_redirects=False) as client:
        if action in ("descartar", "restaurar"):
            native(client, action)
        else:
            explore(client, action, target, path=undo_url or None)
    raise AssertionError("The catalog boundary was not reached.")


@pytest.mark.parametrize(("action", "status", "when"), [
    ("discard", "pendiente", "after"),
    ("descartar", "borrador", "after"),
    ("restore", "pendiente", "after"),
    ("restaurar", "borrador", "after"),
    ("undo", "pendiente", "after"),
    ("discard", "pendiente", "before"),
])
def test_reopens_after_interruption_at_catalog_commit(local, action, status, when):
    client, store, catalog = local
    target = row_for(11)["target_id"]
    tracking.save_tracking(target, {"operation_id": "history", "role": "Barista"}, db_path=catalog)
    history = tracking.history(target, db_path=catalog)
    draft(store, status)
    initial = action in ("restore", "restaurar", "undo")
    undo_url = ""
    if initial:
        discard = explore(client, "discard", target)
        assert discard.status_code == 303
        if action == "undo":
            undo_url = discard.headers["location"]
        # Simulate a legacy pending entry on a notice that was already discarded.
        with store.connect() as conn:
            conn.execute("UPDATE cit_outbox SET status = ? WHERE notice_id = 11", (status,))
    else:
        tracking.set_discarded(target, False, operation_id="existing", version=0, db_path=catalog)
    original = outbox(store)
    cut = subprocess.run(
        [sys.executable, "-c", """
import runpy, sys
runpy.run_path(sys.argv[1])["_submit_and_interrupt"](*sys.argv[2:])
""", __file__, action, target, undo_url, when],
        capture_output=True, text=True, timeout=20,
    )
    assert cut.returncode == 73, cut.stderr
    desired = initial if when == "before" else not initial
    assert bool(store.get_notice(11)["discarded"]) == initial
    assert tracking.list_discards(db_path=catalog)[target]["discarded"] == desired
    assert Store(store.path).claim(frozenset(), daily_limit=2, interval=0) is None
    assert outbox(store) == original

    reopened = Store(store.path)
    if action == "discard" and when == "after":
        unavailable = catalog.with_suffix(".unavailable")
        catalog.rename(unavailable)
        try:
            reopened.init()
            assert reopened.claim(frozenset(), daily_limit=2, interval=0) is None
            assert outbox(reopened) == original
        finally:
            unavailable.rename(catalog)
    reopened.init()
    reopened.init()
    assert bool(reopened.get_notice(11)["discarded"]) == desired
    assert row_for(11, discarded=desired)["target_id"] == target
    assert client.get("/avisos/11").context["can_edit"] == (not desired and when == "after")
    result = outbox(reopened)
    assert result["status"] == ("obsoleto" if when == "after" and status == "pendiente" else status)
    assert result["pdf"] == original["pdf"] and result["body"] == original["body"]
    assert tracking.history(target, db_path=catalog) == history
    if when == "after":
        assert reopened.claim(frozenset(), daily_limit=2, interval=0) is None
    with reopened.connect() as conn:
        for table in ("cit_discard_intents", "cit_attempts"):
            assert conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
