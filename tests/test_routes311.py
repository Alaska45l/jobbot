"""Route contracts for the JobBot 3.1.1 interface, using local synthetic data."""

import re
import sqlite3
from html.parser import HTMLParser
from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi.testclient import TestClient

from jobbot import search_refresh
from jobbot.cit import search_web, web
from jobbot.cit.store import Store
from jobbot.db import tracking
from jobbot.search import listing, paths, search

ORIGIN = "http://127.0.0.1:8766"
HEADERS = {"Origin": ORIGIN}


def quick_save_fields(response, target_id, *, form_class="opp-quick-save"):
    class Forms(HTMLParser):
        def __init__(self):
            super().__init__()
            self.current = None
            self.forms = []

        def handle_starttag(self, tag, attrs):
            attributes = dict(attrs)
            if tag == "form" and form_class in attributes.get("class", "").split():
                assert attributes.get("method") == "post"
                self.current = {}
                self.forms.append((attributes.get("action"), self.current))
            elif tag == "input" and self.current is not None and attributes.get("name"):
                self.current[attributes["name"]] = attributes.get("value", "")

        def handle_endtag(self, tag):
            if tag == "form":
                self.current = None

    parser = Forms()
    parser.feed(response.text)
    forms = [(action, fields) for action, fields in parser.forms if fields.get("target_id") == target_id]
    assert len(forms) == 1
    return forms[0]


@pytest.fixture
def local_app(tmp_path, monkeypatch):
    catalog_path = tmp_path / "catalog.sqlite"
    cit_path = tmp_path / "cit.sqlite"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_path))
    monkeypatch.setenv("CIT_DB_PATH", str(cit_path))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "CIT,Web,ATICMA")
    monkeypatch.setenv("ATICMA_FILE", str(tmp_path / "synthetic.json"))
    store = Store(cit_path)
    store.init()
    tracking.save_profile({"city": "Miramar"})
    jobs = [
        listing("Web", {"role": role, "employer": employer, "location": city},
                url=f"https://jobs.example.com/{number}")
        for number, role, employer, city in (
            (1, "Caja", "Faro Demo", "Miramar"),
            (2, "Reposición", "Costa Demo", "Miramar"),
            (3, "Atención al cliente", "Atlántico Demo", "Mar del Plata"),
        )
    ]
    search_refresh.save(paths()[2], "Web", jobs, "")
    return store, catalog_path


def app_client(local_app):
    store, catalog_path = local_app
    app = web.create_app(store, frozenset(), port=8766, start_workers=False,
                         tracking_db=catalog_path)
    return TestClient(app, base_url=ORIGIN, follow_redirects=False)


@pytest.mark.parametrize("page", ["/inicio", "/buscar?q=caja&city=Miramar&sort=score"])
@pytest.mark.parametrize("existing", [False, True], ids=["new", "reviewed"])
def test_save_from_rendered_form_preserves_identity_and_retries(local_app, page, existing):
    target_id = search("caja", city="Miramar")["items"][0]["target_id"]
    seeded = None
    if existing:
        seeded = tracking.save_tracking(target_id, {
            "operation_id": "reviewed", "state": "revisada", "employer": "Faro Demo",
            "role": "Caja", "favorite": False, "notes": "Preservar nota",
            "reminder": "2027-02-01", "next_action": "Revisar el aviso",
            "channel": "Presencial", "cv": "CV_Caja_Reposicion",
        })
    with app_client(local_app) as client:
        response = client.get(page)
        ctx = response.context
        assert ctx["tracking_available"]
        assert ctx["tracking_map"] == ({target_id: seeded} if seeded else {})
        item = next(row for row in ctx.get("rows", ctx.get("top_items")) if row["role"] == "Caja")
        assert item["target_id"] == target_id
        action, data = quick_save_fields(response, target_id)
        stale_action, stale_form = quick_save_fields(client.get(page), target_id)
        assert action == stale_action == "/seguimiento"
        assert data["csrf"] == ctx["csrf"] and data["version"] == str(int(existing))
        assert data["operation_id"] != stale_form["operation_id"]
        assert client.post(action, data=dict(data, csrf="invalid"), headers=HEADERS).status_code == 403
        assert client.post(action, data=data, headers={"Origin": "https://example.com"}).status_code == 403
        assert tracking.list_tracking() == ([seeded] if seeded else [])
        saved = client.post(action, data=data, headers=HEADERS)
        assert saved.status_code == 303
        dest = urlsplit(saved.headers["location"])
        assert dest.path == urlsplit(page).path
        assert parse_qs(dest.query).get("ok") == ["1"]
        assert all(parse_qs(dest.query).get(k) == v for k, v in parse_qs(urlsplit(page).query).items())
        assert client.post(action, data=data, headers=HEADERS).status_code == 303
        assert len(tracking.history(target_id)) == 1 + existing
        result = client.get(saved.headers["location"])
        assert result.context["flash_ok"] and result.context["flash_ok"] in result.text

        advanced = tracking.save_tracking(target_id, {
            "operation_id": "prepare", "version": 1 + existing, "state": "por_preparar",
        })
        assert client.post(stale_action, data=stale_form, headers=HEADERS).status_code == 409
        assert tracking.list_tracking() == [advanced]
        if seeded:
            assert advanced == dict(seeded, state="por_preparar", version=3)

    with app_client(local_app) as client:
        inicio = client.get("/inicio").context
        buscar = client.get("/buscar").context
        for context in (inicio, buscar):
            record = context["tracking_map"][target_id]
            assert record == advanced
        reposicion = next(row for row in inicio["top_items"] if row["role"] == "Reposición")
        assert reposicion["target_id"] not in inicio["tracking_map"]


@pytest.mark.parametrize("favorite", [False, True])
def test_remove_from_saved_row_preserves_tracking(local_app, favorite):
    target_id = search("caja", city="Miramar")["items"][0]["target_id"]
    seeded = tracking.save_tracking(target_id, {
        "operation_id": "seed", "state": "guardada", "employer": "Faro Demo",
        "role": "Caja", "favorite": favorite, "notes": "Preservar nota", "cv": "CV_Caja_Reposicion",
    })
    with app_client(local_app) as client:
        row_page = client.get("/inicio")
        label = "Quitar de guardadas: Caja (favorita)" if favorite else "Quitar de guardadas: Caja"
        assert f'aria-label="{label}"' in row_page.text
        assert ('fill-rule="evenodd"' in row_page.text) == favorite
        action, data = quick_save_fields(row_page, target_id, form_class="opp-quick-unsave")
        response = client.post(action, data=data, headers=HEADERS)
        assert response.status_code == 303
        assert tracking.list_tracking() == [dict(seeded, state="revisada", favorite=False, version=2)]
        assert 'class="opp-quick-unsave"' not in client.get(response.headers["location"]).text
        assert len(tracking.history(target_id)) == 2


@pytest.mark.parametrize("page", ["/inicio", "/buscar?q=caja&city=Miramar&sort=score"])
@pytest.mark.parametrize("state", ["nueva", "revisada"])
def test_remove_favorite_from_row_without_changing_state(local_app, page, state):
    target_id = search("caja", city="Miramar")["items"][0]["target_id"]
    with app_client(local_app) as client:
        seeded = client.post("/seguimiento", headers=HEADERS, data={
            "csrf": client.get(page).context["csrf"], "operation_id": "seed-favorite",
            "target_id": target_id, "version": "0", "state": state, "edit_state": "1",
            "favorite": "1", "notes": "Preservar\r\nnota", "employer": "Faro Demo",
            "role": "Caja", "next": page,
        })
        assert seeded.status_code == 303
        original, = tracking.list_tracking()
        assert original["state"] == state and original["favorite"]
        assert client.get("/guardadas").context["items"] == [original]
        original_history = tracking.history(target_id)

        row_page = client.get(page)
        action, data = quick_save_fields(row_page, target_id, form_class="opp-quick-unsave")
        in_inicio = page == "/inicio"
        label = "Quitar de guardadas: Caja (favorita)" if in_inicio else "Quitar de guardadas: Caja"
        marker = re.search(
            rf'class="btn btn-sm opp-bookmarked" aria-label="{re.escape(label)}">\s*'
            r'(<svg[^>]*fill="currentColor"[^>]*>.*?</svg>)',
            row_page.text, re.DOTALL,
        )
        assert marker is not None
        assert ('fill-rule="evenodd"' in marker[1]) == in_inicio
        assert ('title="Favorita">★ Favorita' in row_page.text) != in_inicio
        assert 'aria-label="Guardar Caja"' not in row_page.text
        assert action == "/seguimiento" and data["favorite"] == "0"
        assert "state" not in data
        assert data["version"] == str(original["version"])
        assert client.post(action, data=dict(data, csrf="invalid"), headers=HEADERS).status_code == 403

        removed = client.post(action, data=data, headers=HEADERS)
        assert removed.status_code == 303
        dest = urlsplit(removed.headers["location"])
        assert dest.path == urlsplit(page).path
        assert dest.fragment == urlsplit(data["next"]).fragment
        assert f'id="{dest.fragment}" data-target-id="{target_id}"' in row_page.text
        assert all(parse_qs(dest.query).get(k) == v for k, v in parse_qs(urlsplit(page).query).items())
        reloaded = client.get(removed.headers["location"])
        assert 'aria-label="Quitar de guardadas: Caja' not in reloaded.text
        assert 'aria-label="Guardar Caja"' in reloaded.text
        assert client.get("/guardadas").context["items"] == []
        assert tracking.list_tracking() == [dict(original, favorite=False, version=2)]
        history = tracking.history(target_id)
        assert history[:-1] == original_history
        assert history[-1]["operation_id"] == data["operation_id"]

        protected = tracking.save_tracking(target_id, {
            "operation_id": "prepare", "version": 2, "state": "por_preparar", "favorite": True,
        })
        protected_page = client.get(page)
        assert 'aria-label="Quitar de guardadas: Caja' not in protected_page.text
        assert 'aria-label="Guardar Caja"' not in protected_page.text
        protected_label = "Guardada como favorita" if in_inicio else "Guardada"
        assert f'role="img" aria-label="{protected_label}"' in protected_page.text
        assert ('fill-rule="evenodd"' in protected_page.text) == in_inicio
        assert client.post(action, data=dict(data, operation_id="stale-remove"), headers=HEADERS).status_code == 409
        assert tracking.list_tracking() == [protected]


@pytest.mark.parametrize("state", ["revisada", "por_preparar", "postulada", "archivada"])
def test_save_and_quick_note_preserve_existing_pipeline(local_app, state):
    target_id = search("caja", city="Miramar")["items"][0]["target_id"]
    original = tracking.save_tracking(target_id, {
        "operation_id": "seed", "state": state, "employer": "Faro Demo", "role": "Caja",
        "notes": "Nota original", "favorite": True, "reminder": "2027-02-01",
        "next_action": "Revisar", "channel": "Presencial", "applied_on": "2026-12-27",
        "cv": "CV_Caja_Reposicion",
    })
    with app_client(local_app) as client:
        page = client.get("/buscar?city=Miramar&q=caja").context
        data = {
            "csrf": page["csrf"], "operation_id": "save-existing", "target_id": target_id,
            "version": "1", "next": "/buscar?city=Miramar&q=caja", "state": "guardada",
            "employer": "Ignorar metadatos de la ficha", "role": "Ignorar otro puesto",
        }
        assert client.post("/seguimiento", data=data, headers=HEADERS).status_code == 303
        after_save = tracking.list_tracking()[0]
        if state == "revisada":
            assert after_save == dict(original, state="guardada", version=2)
            conflict = client.post(
                "/seguimiento", data=dict(data, operation_id="different-stale"), headers=HEADERS,
            )
            assert conflict.status_code == 409
            expected_state = "guardada"
        else:
            assert after_save == original
            expected_state = state
        data.update(
            version=str(after_save["version"]), operation_id="note",
            notes="Primera línea\r\nSegunda línea",
        )
        data.pop("employer")
        data.pop("role")
        assert client.post("/seguimiento", data=data, headers=HEADERS).status_code == 303
        assert tracking.list_tracking() == [
            dict(after_save, version=after_save["version"] + 1,
                 notes="Primera línea\nSegunda línea", state=expected_state)
        ]


def test_tracking_read_failure_is_visible_and_disables_writes(local_app, monkeypatch):
    def failed(**kwargs):
        raise sqlite3.OperationalError("synthetic internal diagnostic")

    def unexpected_write(*args, **kwargs):
        pytest.fail("No se debe escribir cuando falla la lectura de seguimiento")

    monkeypatch.setattr(tracking, "list_tracking", failed)
    monkeypatch.setattr(tracking, "save_tracking", unexpected_write)
    with app_client(local_app) as client:
        inicio, buscar = client.get("/inicio"), client.get("/buscar")
        for page in (inicio, buscar):
            assert page.status_code == 200
            assert page.context["tracking_map"] == {}
            assert page.context["tracking_available"] is False
            assert page.context["tracking_error"] == "No se pudo leer el seguimiento local."
        row = inicio.context["top_items"][0]
        response = client.post("/seguimiento", headers=HEADERS, data={
            "csrf": inicio.context["csrf"], "target_id": row["target_id"],
            "operation_id": "no-write", "state": "guardada", "next": "/inicio",
        })
        assert response.status_code == 503
        assert "No se pudo leer el seguimiento local." in response.text
        assert "synthetic internal diagnostic" not in response.text


def test_home_keeps_profile_error_when_tracking_fails_too(local_app, monkeypatch):
    def failed(**kwargs):
        raise sqlite3.OperationalError("synthetic internal diagnostic")

    monkeypatch.setattr(tracking, "get_profile", failed)
    with app_client(local_app) as client:
        page = client.get("/inicio")
        assert page.context["default_city"] == "Mar del Plata"
        assert page.context["tracking_available"] is True
        assert "No se pudo leer el perfil local." in page.text

        monkeypatch.setattr(tracking, "list_tracking", failed)
        page = client.get("/inicio")
        assert page.context["tracking_available"] is False
        assert "No se pudo leer el seguimiento local." in page.text
        assert "No se pudo leer el perfil local." in page.text
        assert "synthetic internal diagnostic" not in page.text


def test_application_filters_and_source_diagnostics(local_app, monkeypatch):
    for index, (kind, state) in enumerate([
        ("vinculada", "rechazada"), ("espontanea", "contratada"),
        ("vinculada", "entrevista"), ("vinculada", "archivada"),
        ("espontanea", "postulada"),
    ]):
        tracking.save_tracking("", {
            "operation_id": f"seed-{index}", "kind": kind, "state": state,
            "employer": f"Faro Demo {index}", "role": "Caja" if kind == "vinculada" else "",
            "applied_on": "2026-12-27", "channel": "Presencial",
        })
    search_refresh.save(paths()[2], "ATICMA", [], "Falló la lectura sintética.")

    async def fake_refresh(only, *, cit_path):
        assert only == "ATICMA" and cit_path == local_app[0].path

    monkeypatch.setattr(search_web, "refresh", fake_refresh)
    with app_client(local_app) as client:
        for query, expected in (
            ("state=activas", {"postulada", "entrevista"}),
            ("state=activas&kind=vinculada", {"entrevista"}),
            ("state=finalizadas", {"rechazada", "contratada"}),
            ("state=finalizadas&kind=espontanea", {"contratada"}),
            ("state=rechazada", {"rechazada"}),
            ("state=entrevista", {"entrevista"}),
            ("state=archivada", {"archivada"}),
        ):
            board = client.get("/seguimiento?" + query)
            assert board.status_code == 200
            assert {item["state"] for item in board.context["items"]} == expected
        assert client.get("/seguimiento?state=inexistente").status_code == 400
        inicio = client.get("/inicio")
        assert 'href="/seguimiento"' in inicio.text
        for state in ("activas", "finalizadas"):
            response = client.post("/seguimiento", headers=HEADERS, data={
                "csrf": inicio.context["csrf"], "operation_id": state,
                "employer": "Faro Demo", "state": state,
            })
            assert response.status_code == 422
        assert len(tracking.list_tracking()) == 5
        sources = client.get("/fuentes")
        ctx = sources.context
        assert ctx["search_warnings"] == ctx["warnings"]
        assert any("Falló la lectura sintética" in warning for warning in ctx["search_warnings"])
        data = {"token": ctx["token"], "only": "ATICMA"}
        result = client.post("/buscar/actualizar", headers=HEADERS,
                             data=dict(data, next="/fuentes#diagnostico"))
        assert result.status_code == 303 and result.headers["location"] == "/fuentes#diagnostico"
        blocked = client.post("/buscar/actualizar", headers=HEADERS,
                              data=dict(data, next="//example.com/fuentes"))
        assert blocked.headers["location"].startswith("/buscar?")


def test_cit_confirmation_still_requires_same_origin_and_csrf(local_app):
    with app_client(local_app) as client:
        form = {"csrf": "invalid", "token": "synthetic"}
        assert client.post("/avisos/1/confirmar", data=form, headers=HEADERS).status_code == 403
        assert client.post("/avisos/1/confirmar", data=form,
                           headers={"Origin": "https://example.com"}).status_code == 403
    with local_app[0].connect() as conn:
        assert conn.execute("SELECT count(*) FROM cit_attempts").fetchone()[0] == 0


@pytest.mark.parametrize("page", ["/inicio", "/buscar?q=caja"])
@pytest.mark.parametrize("state", ["guardada", "revisada", "nueva"])
def test_explicit_edit_from_preparing(local_app, page, state):
    target = search("caja", city="Miramar")["items"][0]["target_id"]
    tracking.save_tracking(target, {"operation_id": "seed", "state": "por_preparar",
                                    "employer": "Faro Demo", "role": "Caja"})
    with app_client(local_app) as client:
        response = client.get(page)
        assert 'name="edit_state" value="1"' in response.text
        data = dict(csrf=response.context["csrf"], target_id=target, operation_id="change",
                    version="1", next=page, state=state, edit_state="1", notes="Texto")
        assert client.post("/seguimiento", data=data, headers=HEADERS).status_code == 303
        assert tracking.list_tracking()[0]["state"] == state


@pytest.mark.parametrize("until", ["2027-01-15", ""])
def test_card_uses_consolidated_conditions(local_app, until):
    with app_client(local_app) as client:
        response = client.get("/buscar?q=caja")
        row = response.context["rows"][0]
        row["origins"][0].update(until="2026-12-10", modality="Presencial")
        row.update(until=until, modality="Remota")
        card = response.template.environment.get_template("opportunity_card.html").module.opportunity_card(row)
        assert "<dt>Modalidad</dt><dd>Remota</dd>" in card
        assert ("<dt>Vence</dt>" in card) == bool(until)
        if until:
            assert f"<dt>Vence</dt><dd>{until}</dd>" in card


def test_profile_storage_error_keeps_input(local_app, monkeypatch):
    def fail(*args, **kwargs):
        raise sqlite3.OperationalError("synthetic")
    with app_client(local_app) as client:
        csrf = client.get("/configuracion").context["csrf"]
        monkeypatch.setattr(tracking, "save_profile", fail)
        response = client.post("/configuracion", data={"csrf": csrf, "city": "Necochea"}, headers=HEADERS)
        assert response.status_code == 503
        assert "No se pudo guardar el perfil" in response.text and "Necochea" in response.text
