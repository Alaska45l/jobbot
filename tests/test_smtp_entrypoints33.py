"""P0 regression tests using rendered links, synthetic data and no real transport."""

from html.parser import HTMLParser
from urllib.parse import parse_qs, urlsplit

from tests.test_preparar_smtp32 import (
    HEADERS, ORIGIN, PORT, RECIPIENT, TestClient, _empty_catalog, _fields, _forms,
    _make_env, _seed_notice, _target_id_for, application, cit_web, tracking,
)


class PrepareLinks(HTMLParser):
    def __init__(self, target_id):
        super().__init__()
        self.target_id = target_id
        self.links = set()

    def handle_starttag(self, tag, attrs):
        href = dict(attrs).get("href") or ""
        url = urlsplit(href)
        if tag == "a" and url.path == "/preparar":
            if parse_qs(url.query).get("target_id") == [self.target_id]:
                self.links.add(href)


def test_same_notice_from_six_rendered_entrypoints(tmp_path, monkeypatch):
    store, tracking_db, cv_store, _, sent = _make_env(tmp_path, monkeypatch)
    notice_id = _seed_notice(store)
    target_id = _target_id_for(store, tracking_db, notice_id)
    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=_empty_catalog(tmp_path),
    )

    def follow(client, page):
        response = client.get(page)
        assert response.status_code == 200
        parser = PrepareLinks(target_id)
        parser.feed(response.text)
        assert len(parser.links) == 1, page
        preparation = client.get(parser.links.pop())
        assert preparation.status_code == 200
        fields = _fields(_forms(preparation.text, f"/avisos/{notice_id}/preparar")[0])
        return {key: fields[key] for key in ("target_id", "recipient", "profile", "cv_ref")}

    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 54321)) as client:
        pages = ("/inicio", "/buscar", f"/oportunidades/detalle?target_id={target_id}")
        results = [follow(client, page) for page in pages]
        tracking.save_tracking(
            target_id, {
                "operation_id": "guardar-p0", "state": "por_preparar",
                "role": "Barista", "employer": "Café Sintético",
                "channel": "Correo", "cv": "CV_Barista",
            }, db_path=tracking_db,
        )
        pages = ("/guardadas", "/seguimiento", f"/seguimiento/detalle?target_id={target_id}")
        results.extend(follow(client, page) for page in pages)
    assert results == [{
        "target_id": target_id, "recipient": RECIPIENT, "profile": "CV_Barista", "cv_ref": "",
    }] * 6
    assert sent == []


def test_stopped_dispatch_does_not_queue_reviewed_pdf(tmp_path, monkeypatch):
    store, tracking_db, cv_store, _, sent = _make_env(tmp_path, monkeypatch)
    notice_id = _seed_notice(store)
    target_id = _target_id_for(store, tracking_db, notice_id)
    content = b"%PDF-1.7\n%PDF sintetico P0\n"

    async def compile_pdf(*args, **kwargs):
        return content

    monkeypatch.setattr(application, "compilar_cv_dinamico", compile_pdf)
    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=_empty_catalog(tmp_path),
    )
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 54321)) as client:
        prep = client.get("/preparar", params={"target_id": target_id})
        action = f"/avisos/{notice_id}"
        fields = _fields(_forms(prep.text, action + "/preparar")[0])
        review = client.post(action + "/preparar", data=fields, headers=HEADERS, follow_redirects=False)
        assert review.status_code == 303
        url = review.headers["location"]
        review_page = client.get(url)
        assert review_page.status_code == 200
        assert "data-pdf-viewer" in review_page.text
        assert f'src="{url}/cv"' in review_page.text
        assert "data-smtp-blocked" in review_page.text
        assert "despachador SMTP está detenido" in review_page.text
        assert _forms(review_page.text, action + "/confirmar")[0]["disabled_submit"]
        assert client.get(url + "/cv").content == content
        draft = store.preview(notice_id)
        confirmation = {"csrf": fields["csrf"], "token": draft["token"]}
        blocked = client.post(action + "/confirmar", data=confirmation, headers=HEADERS)
        assert blocked.status_code == 409
        assert "despachador SMTP está detenido" in blocked.text
        assert store.preview(notice_id, draft["token"]) is not None
        assert sent == []

    with TestClient(app, base_url=ORIGIN, client=("192.0.2.3", 54321)) as client:
        assert client.get(url + "/cv").status_code == 403


def test_cache_origin_is_imported_once_for_manual_review(tmp_path, monkeypatch):
    from jobbot.search import listing, paths
    from jobbot.search_refresh import save

    store, tracking_db, cv_store, _, sent = _make_env(tmp_path, monkeypatch)
    evidence = f"Buscamos Barista\nEmpresa: Café de Prueba\nEnviar CV a {RECIPIENT}\nAsunto: CACHE-33"
    entry = listing("CIT", {
        "text": evidence, "role": "Barista", "employer": "Café de Prueba",
        "email": RECIPIENT, "profile": "CV_Barista", "published": "2026-12-27",
    }, url="https://bolsadetrabajocitmdp.blogspot.com/2026/12/prueba-p0.html")
    entry.update(fingerprint="a" * 64, cit_text=evidence)
    _, _, cache_path = paths()
    save(cache_path, "CIT", [entry], "")
    app = cit_web.create_app(
        store, frozenset({"CV_Barista"}), port=PORT, start_workers=False,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=_empty_catalog(tmp_path),
    )
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 54321)) as client:
        explore = client.get("/buscar")
        target_id = explore.context["rows"][0]["target_id"]
        prep = client.get("/preparar", params={"target_id": target_id})
        assert prep.context["smtp_import_choices"][0]["fingerprint"] == entry["fingerprint"]
        assert prep.context["notice_id"] is None
        data = {"csrf": prep.context["csrf"], "target_id": target_id, "fingerprint": entry["fingerprint"]}
        forged = client.post("/preparar/vincular-cit", data={**data, "fingerprint": "b" * 64}, headers=HEADERS)
        assert forged.status_code == 409
        first = client.post("/preparar/vincular-cit", data=data, headers=HEADERS, follow_redirects=False)
        second = client.post("/preparar/vincular-cit", data=data, headers=HEADERS, follow_redirects=False)
        assert first.status_code == second.status_code == 303
        assert first.headers["location"] == second.headers["location"]
        linked = client.get(first.headers["location"])
        assert linked.context["cit_email_mode"]
        assert linked.context["cit_values"]["recipient"] == ""
        notice = store.get_notice(linked.context["notice_id"])
        assert notice["historical"] and notice["text"] == evidence
        assert not store.auto_candidates(frozenset({"CV_Barista"}), 10)
        assert sent == []


def test_edited_cv_requires_fresh_review_and_uncertain_send_survives_restart(tmp_path, monkeypatch):
    import asyncio

    from tests.test_preparar_smtp32 import _extract_attachment, _idle_dispatch, _make_profile_manager, service

    store, tracking_db, cv_store, _, _ = _make_env(tmp_path, monkeypatch)
    manager, ref = _make_profile_manager(cv_store)
    notice_id = _seed_notice(store)
    target_id = _target_id_for(store, tracking_db, notice_id)
    attempts = []

    async def compile_pdf(*args, render_data, **kwargs):
        return f"%PDF-1.7\n% revision {render_data['version']}\n".encode()

    def uncertain(config, recipient, payload):
        attempts.append(_extract_attachment(payload)[1])
        return "incierto", "Desconexión simulada"

    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", compile_pdf)
    monkeypatch.setattr(cit_web, "dispatch_forever", _idle_dispatch)
    monkeypatch.setattr(application, "enviar_smtp", uncertain)
    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=_empty_catalog(tmp_path),
    )
    action = f"/avisos/{notice_id}"
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 54321)) as client:
        prep = client.get("/preparar", params={"target_id": target_id, "profile": ref})
        fields = _fields(_forms(prep.text, action + "/preparar")[0])

        def review():
            result = client.post(action + "/preparar", data=fields, headers=HEADERS, follow_redirects=False)
            assert result.status_code == 303
            url = result.headers["location"]
            return url, {"csrf": fields["csrf"], "token": url.rsplit("/", 1)[1]}

        old_url, old_confirmation = review()
        old_pdf = client.get(old_url + "/cv").content
        manager.rename_profile(ref[3:], "CV sintético actualizado", expected_version=manager.snapshot()["version"])
        assert client.get(old_url + "/cv").status_code == 409
        assert client.post(action + "/confirmar", data=old_confirmation, headers=HEADERS).status_code == 409
        new_url, confirmation = review()
        new_pdf = client.get(new_url + "/cv").content
        assert new_pdf.startswith(b"%PDF-") and new_pdf != old_pdf
        assert attempts == []
        monkeypatch.setenv("SMTP_PASS", "")
        assert client.post(action + "/confirmar", data=confirmation, headers=HEADERS).status_code == 409
        monkeypatch.setenv("SMTP_PASS", "synthetic-pass")
        first = client.post(action + "/confirmar", data=confirmation, headers=HEADERS, follow_redirects=False)
        assert first.status_code == 303
        assert client.post(action + "/confirmar", data=confirmation, headers=HEADERS).status_code == 409

    assert asyncio.run(service.dispatch_once(store, frozenset()))
    reopened_store = type(store)(store.path)
    reopened_store.init()
    assert not asyncio.run(service.dispatch_once(reopened_store, frozenset()))
    assert reopened_store.get_notice(notice_id)["status"] == "incierto"
    assert attempts == [new_pdf]


def test_multiple_cit_origins_require_explicit_selection(tmp_path, monkeypatch):
    store, tracking_db, cv_store, _, sent = _make_env(tmp_path, monkeypatch)
    first = _seed_notice(store, post_id="origen-uno")
    second = _seed_notice(store, post_id="origen-dos")
    foreign = _seed_notice(store, post_id="origen-ajeno")
    target_id = "vac-con-dos-origenes"

    def opportunity(identifier, **kwargs):
        if identifier != target_id:
            return {}
        return {"origins": [
            {"notice_id": origin, "source": "CIT", "role": "Barista"}
            for origin in (first, second)
        ]}

    monkeypatch.setattr(cit_web, "_preparar_opportunity", opportunity)
    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=_empty_catalog(tmp_path),
    )
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 54321)) as client:
        ambiguous = client.get("/preparar", params={"target_id": target_id})
        assert ambiguous.context["notice_id"] is None
        assert [identifier for identifier, _ in ambiguous.context["smtp_notice_choices"]] == [first, second]
        assert not ambiguous.context["cit_email_mode"]
        selected = client.get("/preparar", params={"target_id": target_id, "notice_id": second})
        assert selected.context["notice_id"] == second and selected.context["cit_email_mode"]
        rejected = client.post(
            f"/avisos/{foreign}/preparar", headers=HEADERS,
            data={"csrf": selected.context["csrf"], "target_id": target_id},
        )
        assert rejected.status_code == 409
        assert sent == []
