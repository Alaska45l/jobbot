"""Integrated web discard forms using only temporary synthetic opportunities."""

from html.parser import HTMLParser
from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi.testclient import TestClient

from jobbot import search_refresh
from jobbot.cit import web
from jobbot.cit.store import Store
from jobbot.db import tracking
from jobbot.search import listing, paths, search

ORIGIN = "http://127.0.0.1:8766"
HEADERS = {"Origin": ORIGIN}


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


def discard_form(html, target_id, intent=None):
    parser = Forms()
    parser.feed(html)
    found = [
        form for form in parser.forms
        if form["action"] == "/oportunidades/descarte"
        and form["fields"].get("target_id") == target_id
        and (intent is None or form["fields"].get("intent") == intent)
    ]
    assert len(found) == 1
    return found[0]


@pytest.fixture
def integrated(tmp_path, monkeypatch):
    catalog = tmp_path / "catalog.sqlite"
    cit_path = tmp_path / "cit.sqlite"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    monkeypatch.setenv("CIT_DB_PATH", str(cit_path))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "Web")
    monkeypatch.setenv("ATICMA_FILE", str(tmp_path / "no-aticma-synthetic.json"))
    store = Store(cit_path)
    store.init()
    tracking.save_profile({"city": "Miramar"}, db_path=catalog)
    synthetic = [
        listing("Web", {"role": role, "employer": employer, "location": "Miramar", "shift": "Completa"},
                url=f"https://jobs.example.com/{number}")
        for number, role, employer in (
            (1, "Caja", "Faro Demo"),
            (2, "Reposición", "Costa Demo"),
        )
    ]
    search_refresh.save(paths()[2], "Web", synthetic, "")
    return store, catalog


def client_for(integrated):
    store, catalog = integrated
    app = web.create_app(store, frozenset(), port=8766, start_workers=False, tracking_db=catalog)
    return TestClient(app, base_url=ORIGIN, follow_redirects=False)


def test_discard_restore_from_filtered_search_and_cit_discard_link(integrated):
    target_id = search("caja", city="Miramar", tracking_db=integrated[1])["items"][0]["target_id"]
    saved = tracking.save_tracking(target_id, {
        "operation_id": "synthetic-save-before-discard", "kind": "vinculada", "state": "guardada",
        "employer": "Faro Demo", "role": "Caja", "favorite": True, "notes": "Nota sintética",
    }, db_path=integrated[1])
    history_before = tracking.history(target_id, db_path=integrated[1])
    with client_for(integrated) as client:
        page = client.get("/buscar?q=caja&city=Miramar&sort=score")
        form = discard_form(page.text, target_id, "discard")
        assert form["fields"]["csrf"] == page.context["csrf"]
        assert client.post(form["action"], data={**form["fields"], "csrf": "incorrect"}, headers=HEADERS).status_code == 403
        assert client.post(form["action"], data=form["fields"], headers={"Origin": "https://jobs.example.com"}).status_code == 403
        assert tracking.list_discards(db_path=integrated[1]) == {}

        result = client.post(form["action"], data=form["fields"], headers=HEADERS)
        assert result.status_code == 303
        location = urlsplit(result.headers["location"])
        assert location.path == "/buscar"
        query = parse_qs(location.query)
        assert query["q"] == ["caja"] and query["city"] == ["Miramar"]
        assert query["discard_notice"] == ["discarded"]
        assert tracking.list_discards(db_path=integrated[1])[target_id]["discarded"] is True
        assert tracking.list_tracking(db_path=integrated[1]) == [saved]
        assert tracking.history(target_id, db_path=integrated[1]) == history_before
        assert search("caja", city="Miramar", tracking_db=integrated[1])["items"] == []

        discarded = client.get("/buscar?discarded=1")
        assert discarded.status_code == 200
        assert discarded.context["discarded"] is True
        assert 'name="discarded" value="1"' in discarded.text
        row = next(row for row in discarded.context["rows"] if row["target_id"] == target_id)
        assert row["discarded"] is True and row["discard_version"] == 1 and row["discard_available"]
        restore = discard_form(discarded.text, target_id, "restore")
        restored = client.post(restore["action"], data=restore["fields"], headers=HEADERS)
        assert restored.status_code == 303
        assert parse_qs(urlsplit(restored.headers["location"]).query)["discarded"] == ["1"]
        assert tracking.list_discards(db_path=integrated[1])[target_id]["discarded"] is False
        assert tracking.list_tracking(db_path=integrated[1]) == [saved]
        assert tracking.history(target_id, db_path=integrated[1]) == history_before
        assert search("caja", city="Miramar", tracking_db=integrated[1])["items"]

        cit_discarded = client.get("/descartados")
        assert cit_discarded.status_code == 200
        assert "Ver oportunidades descartadas de Explorar" in cit_discarded.text


def test_undo_window_and_stale_conflict(integrated):
    target_id = search("reposicion", city="Miramar", tracking_db=integrated[1])["items"][0]["target_id"]
    with client_for(integrated) as client:
        page = client.get("/inicio")
        form = discard_form(page.text, target_id, "discard")
        result = client.post(form["action"], data=form["fields"], headers=HEADERS)
        query = parse_qs(urlsplit(result.headers["location"]).query)
        assert query["undo_target"] == [target_id]
        after = client.get(result.headers["location"])
        undo = discard_form(after.text, target_id, "undo")
        assert undo["fields"]["discard_operation_id"] == query["undo_operation"][0]
        response = client.post(undo["action"], data=undo["fields"], headers=HEADERS)
        assert response.status_code == 303
        assert tracking.list_discards(db_path=integrated[1])[target_id]["discarded"] is False
        assert search("reposicion", city="Miramar", tracking_db=integrated[1])["items"]

        stale = discard_form(client.get("/buscar?q=reposicion&city=Miramar").text, target_id, "discard")
        tracking.set_discarded(target_id, True, operation_id="synthetic-concurrent", version=2,
                               db_path=integrated[1])
        conflict = client.post(stale["action"], data=stale["fields"], headers=HEADERS)
        assert conflict.status_code == 303
        assert parse_qs(urlsplit(conflict.headers["location"]).query)["discard_notice"] == ["conflict"]
        assert tracking.list_discards(db_path=integrated[1])[target_id]["version"] == 3


def test_discard_read_failure_disables_controls_and_reports_without_writing(integrated, monkeypatch):
    target_id = search("caja", city="Miramar", tracking_db=integrated[1])["items"][0]["target_id"]
    with client_for(integrated) as client:
        normal = client.get("/buscar?q=caja&city=Miramar")
        form = discard_form(normal.text, target_id, "discard")

        def failed(**kwargs):
            raise OSError("synthetic private diagnostic")

        def unexpected(*args, **kwargs):
            pytest.fail("No se debe escribir si no se pudo leer la versión del descarte")

        monkeypatch.setattr(tracking, "list_discards", failed)
        monkeypatch.setattr(tracking, "set_discarded", unexpected)
        page = client.get("/buscar?q=caja&city=Miramar")
        assert "No se pudo completar el descarte. Revisá el almacenamiento local." in page.text
        assert "/oportunidades/descarte" not in page.text
        post = client.post(form["action"], data=form["fields"], headers=HEADERS)
        assert post.status_code == 303
        assert parse_qs(urlsplit(post.headers["location"]).query)["discard_notice"] == ["read"]
        failed_page = client.get(post.headers["location"])
        assert "No se pudo completar el descarte" in failed_page.text
        assert "synthetic private diagnostic" not in failed_page.text
