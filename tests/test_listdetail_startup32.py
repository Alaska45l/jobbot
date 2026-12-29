"""Synthetic tests for habitual Mis CV startup and list/detail navigation (JobBot 3.2)."""

from __future__ import annotations

from html.parser import HTMLParser
import json
from pathlib import Path
import sqlite3
import stat
import sys
import types
from urllib.parse import parse_qs, urlencode, urlsplit

from fastapi.testclient import TestClient
import pytest

from jobbot.cit import service, web as cit_web
from jobbot.cit.extract import Notice
from jobbot.cit.source import Post
from jobbot.cit.store import Store
from jobbot.cv.manager import ProfileManager
from jobbot.db import tracking
from jobbot.search import search

ORIGIN = "http://127.0.0.1:8766"
HEADERS = {"Origin": ORIGIN}


class _DOMCollector(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.links: list[dict] = []
        self.forms: list[dict] = []
        self._cur_form: dict | None = None
        self._cur_link: dict | None = None
        self._link_text: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr = {k: (v if v is not None else "") for k, v in attrs}
        if tag == "a":
            self._cur_link = attr
            self._link_text = []
        elif tag == "form":
            self._cur_form = {"attrs": attr, "fields": []}
        elif self._cur_form is not None and tag == "input":
            name = attr.get("name", "")
            if not name:
                return
            itype = attr.get("type", "text").lower()
            if itype in ("checkbox", "radio"):
                if "checked" in attr:
                    self._cur_form["fields"].append((name, attr.get("value", "on")))
            else:
                self._cur_form["fields"].append((name, attr.get("value", "")))
        elif self._cur_form is not None and tag == "select":
            self._cur_form["_select"] = attr.get("name", "")
        elif self._cur_form is not None and tag == "option" and "selected" in attr and self._cur_form.get("_select"):
            self._cur_form["fields"].append((self._cur_form["_select"], attr.get("value", "")))
        elif self._cur_form is not None and tag == "textarea":
            self._cur_form["_textarea"] = attr.get("name", "")
            self._cur_form["_textarea_buf"] = []

    def handle_data(self, data: str) -> None:
        if self._cur_link is not None:
            self._link_text.append(data)
        if self._cur_form is not None and self._cur_form.get("_textarea"):
            self._cur_form["_textarea_buf"].append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "a" and self._cur_link is not None:
            self._cur_link["text"] = "".join(self._link_text).strip()
            self.links.append(self._cur_link)
            self._cur_link = None
        elif tag == "select" and self._cur_form is not None:
            self._cur_form.pop("_select", None)
        elif tag == "textarea" and self._cur_form is not None and self._cur_form.get("_textarea"):
            self._cur_form["fields"].append((self._cur_form.pop("_textarea"), "".join(self._cur_form.pop("_textarea_buf"))))
        elif tag == "form" and self._cur_form is not None:
            self.forms.append(self._cur_form)
            self._cur_form = None


def _collect(html: str) -> _DOMCollector:
    parser = _DOMCollector()
    parser.feed(html)
    return parser


def _field_dict(form: dict) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for k, v in form["fields"]:
        out.setdefault(k, []).append(v)
    return out


def _find_link(html: str, contains_text: str, href_prefix: str = "") -> str:
    for link in _collect(html).links:
        href = link.get("href", "")
        if contains_text in link.get("text", "") and (not href_prefix or href.startswith(href_prefix)):
            return href
    raise AssertionError(f"Link not found: text={contains_text!r} prefix={href_prefix!r}")


def _seed_synthetic(tmp_path: Path, monkeypatch):
    cit_db = tmp_path / "cit.sqlite"
    catalog_db = tmp_path / "jobbot.db"
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "")
    monkeypatch.setenv("JOBBOT_CANDIDATE_FILE", "")
    monkeypatch.delenv("ATICMA_FILE", raising=False)
    monkeypatch.delenv("JOBBOT_CV_STORE_PATH", raising=False)
    monkeypatch.delenv("CIT_AUTO_PROFILES", raising=False)

    store = Store(cit_db)
    store.init()
    post = Post(
        source_id="post-ld-1",
        url="https://cit.example.test/posts/1",
        title="Búsqueda Cajera",
        updated=1_700_000_000_000_000,
        published=1_700_000_000_000_000,
        images=(),
        text="Cajera turno tarde en Miramar",
    )
    store.begin_post(post)
    nid = store.save_notice(
        "fp-ld-1",
        Notice(
            text="Se busca cajera para local comercial.\nLocalidad: Mar del Plata\nJornada: Parcial\nEnviar CV a rrhh@example.test",
            role="Cajera",
            employer="Faro Demo",
            email="rrhh@example.test",
            address="Mar del Plata",
            profile="CV_Caja_Reposicion",
            actionable=True,
        ),
        historical=False,
    )
    store.finish_post(post, {nid: ""})

    # Add a second opportunity via catalog/tracking seed on search cache
    tracking.save_profile({"city": "Mar del Plata"}, db_path=catalog_db)
    cache_path = catalog_db.with_name("jobbot-search.sqlite")
    with sqlite3.connect(cache_path) as conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS listings (source TEXT, payload TEXT)"
        )
        conn.execute(
            "INSERT INTO listings VALUES (?, ?)",
            (
                "Web",
                json.dumps({
                    "source": "Web",
                    "role": "Reposición",
                    "employer": "Costa Demo",
                    "location": "Mar del Plata",
                    "shift": "Parcial",
                    "url": "https://web.example.test/reposicion",
                    "evidence": "Reposición de góndolas turno mañana.",
                    "published": "2026-12-27",
                }),
            ),
        )
    return store, cit_db, catalog_db, nid


def _run_service_app(monkeypatch):
    captured = {}
    fake_uvicorn = types.SimpleNamespace(run=lambda app, **kw: captured.update(app=app, kw=kw))
    monkeypatch.setattr(service, "load_dotenv", lambda *a, **k: False)
    monkeypatch.setitem(sys.modules, "uvicorn", fake_uvicorn)
    args = types.SimpleNamespace(
        cit_auto=False,
        dry_run=False,
        cit_sync=False,
        cit_port=8766,
        sin_trabajadores=True,
    )
    service.run_cit(args)
    return captured["app"], captured["kw"]


def test_resolve_cv_store_path_precedence(tmp_path: Path, monkeypatch):
    cit_only = tmp_path / "cit-dir" / "jobbot-cit.db"
    monkeypatch.delenv("JOBBOT_CV_STORE_PATH", raising=False)
    monkeypatch.delenv("JOBBOT_DB_PATH", raising=False)
    assert service.resolve_cv_store_path(cit_only) == cit_only.parent / ".jobbot-cv" / "profiles.json"

    catalog = tmp_path / "inst-a" / "jobbot.db"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    assert service.resolve_cv_store_path(cit_only) == catalog.parent / ".jobbot-cv" / "profiles.json"

    explicit = tmp_path / "custom" / "my-cv.json"
    monkeypatch.setenv("JOBBOT_CV_STORE_PATH", str(explicit))
    assert service.resolve_cv_store_path(cit_only) == explicit

    monkeypatch.setenv("JOBBOT_CV_STORE_PATH", "")
    assert service.resolve_cv_store_path(cit_only) is None


def test_service_run_cit_enables_private_mis_cv_and_respects_modes(tmp_path: Path, monkeypatch):
    inst_dir = tmp_path / "instance"
    inst_dir.mkdir(mode=0o755)
    inst_dir.chmod(0o755)
    monkeypatch.setenv("JOBBOT_DB_PATH", str(inst_dir / "jobbot.db"))
    monkeypatch.setenv("CIT_DB_PATH", str(inst_dir / "jobbot-cit.db"))
    monkeypatch.setenv("JOBBOT_CANDIDATE_FILE", "")
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "")
    monkeypatch.delenv("JOBBOT_CV_STORE_PATH", raising=False)
    monkeypatch.delenv("CIT_AUTO_PROFILES", raising=False)

    # Plant a synthetic legacy candidate file in .jobbot/ to confirm it is NEVER imported or modified.
    legacy_dir = inst_dir / ".jobbot"
    legacy_dir.mkdir(mode=0o700)
    legacy_file = legacy_dir / "candidato.json"
    legacy_bytes = b'{"synthetic_legacy":"do_not_import"}'
    legacy_file.write_bytes(legacy_bytes)
    legacy_file.chmod(0o600)

    # 1) Default habitual startup enables private Mis CV without creating files or chmodding inst_dir.
    app, kw = _run_service_app(monkeypatch)
    assert kw["host"] == "127.0.0.1"
    assert kw["port"] == 8766
    expected_store = inst_dir / ".jobbot-cv" / "profiles.json"
    assert not expected_store.parent.exists()
    assert stat.S_IMODE(inst_dir.stat().st_mode) == 0o755

    with TestClient(app, base_url=ORIGIN) as client:
        page = client.get("/curriculums")
        assert page.status_code == 200
        assert "Contacto compartido" in page.text
        assert "Modo catálogo" not in page.text
        assert "do_not_import" not in page.text

        # Save contact -> creates private dir 0700 and file 0600, parent remains 0755
        form = next(f for f in _collect(page.text).forms if f["attrs"].get("action") == "/curriculums/contacto")
        data = _field_dict(form)
        data.update({"nombre": ["Sofía Demo"], "email": ["sofia@example.test"]})
        resp = client.post("/curriculums/contacto", data=data, headers=HEADERS, follow_redirects=False)
        assert resp.status_code == 303
        assert stat.S_IMODE(inst_dir.stat().st_mode) == 0o755
        assert stat.S_IMODE(expected_store.parent.stat().st_mode) == 0o700
        assert stat.S_IMODE(expected_store.stat().st_mode) == 0o600
        assert legacy_file.read_bytes() == legacy_bytes

    # 2) Restart via service.run_cit() preserves persisted contact
    app_restarted, _ = _run_service_app(monkeypatch)
    with TestClient(app_restarted, base_url=ORIGIN) as client:
        page = client.get("/curriculums")
        assert page.status_code == 200
        assert "Sofía Demo" in page.text

    # 3) Explicit empty JOBBOT_CV_STORE_PATH="" selects catalog mode (no manager)
    monkeypatch.setenv("JOBBOT_CV_STORE_PATH", "")
    app_catalog, _ = _run_service_app(monkeypatch)
    with TestClient(app_catalog, base_url=ORIGIN) as client:
        page = client.get("/curriculums")
        assert page.status_code == 200
        assert "Modo catálogo" in page.text

    # 4) Explicit custom path overrides default location
    custom_store = tmp_path / "custom-cv" / "store.json"
    monkeypatch.setenv("JOBBOT_CV_STORE_PATH", str(custom_store))
    app_custom, _ = _run_service_app(monkeypatch)
    with TestClient(app_custom, base_url=ORIGIN) as client:
        page = client.get("/curriculums")
        assert "Sofía Demo" not in page.text
        assert "Contacto compartido" in page.text
        assert ProfileManager(custom_store).snapshot()["contact"] is None


def test_list_detail_anchors_returns_and_fallback(tmp_path: Path, monkeypatch):
    store, cit_db, catalog_db, nid = _seed_synthetic(tmp_path, monkeypatch)
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False, tracking_db=catalog_db)

    items = search("", city="Mar del Plata", cit_path=cit_db)["items"]
    assert items, "Expected seeded CIT item in Mar del Plata"
    cajera = next(item for item in items if "cajera" in item["role"].lower())
    tid = cajera["target_id"]
    anchor = f"opp-{tid}"

    with TestClient(app, base_url=ORIGIN, follow_redirects=False) as client:
        # 1) Explorar renders split view, anchors and a full-detail link.
        buscar_url = "/buscar?q=cajera&city=Mar+del+Plata&sort=score"
        buscar = client.get(buscar_url)
        assert buscar.status_code == 200
        html = buscar.text
        assert 'data-split-root' in html
        assert 'data-detail-pane' in html
        assert f'id="{anchor}"' in html
        assert 'id="missing-anchor-note"' in html
        assert 'class="coast"' not in html
        assert "#ff783e" in html and "#83d6b0" in html
        assert "Ver oportunidad" in html
        assert '<span class="tag Vigente">' not in html

        # Links from card carry return_to with filters and #opp-<tid>
        prep_href = _find_link(html, "Preparar postulación", "/preparar")
        ficha_href = _find_link(html, "Vista completa", "/oportunidades/detalle")
        for href in (prep_href, ficha_href):
            rt = parse_qs(urlsplit(href).query)["return_to"][0]
            rt_parts = urlsplit(rt)
            assert rt_parts.path == "/buscar"
            assert parse_qs(rt_parts.query)["q"] == ["cajera"]
            assert parse_qs(rt_parts.query)["sort"] == ["score"]
            assert rt_parts.fragment == anchor

        # Clean hrefs preserved (backward compat) with data-return-to carrying filters + #opp-<tid>
        det_link = next(l for l in _collect(html).links if l.get("href") == f"/seguimiento/detalle?target_id={tid}")
        det_rt = urlsplit(det_link["data-return-to"])
        assert det_rt.path == "/buscar"
        assert parse_qs(det_rt.query)["q"] == ["cajera"]
        assert det_rt.fragment == anchor
        det_href = f"/seguimiento/detalle?" + urlencode({"target_id": tid, "return_to": det_link["data-return-to"]})

        # Gestionar aviso keeps clean href="/avisos/<id>" (backward compat) + data-return-to
        cit_link = next(l for l in _collect(html).links if l.get("href") == f"/avisos/{nid}")
        cit_rt = urlsplit(cit_link["data-return-to"])
        assert cit_rt.path == "/buscar"
        assert parse_qs(cit_rt.query)["q"] == ["cajera"]
        assert cit_rt.fragment == anchor
        cit_href = f"/avisos/{nid}?" + urlencode({"return_to": cit_link["data-return-to"]})

        # Same-origin Referer fallback works even without explicit ?return_to= (no JS)
        referer_notice = client.get(f"/avisos/{nid}", headers={"Referer": f"{ORIGIN}{buscar_url}"})
        assert referer_notice.status_code == 200
        assert "← Volver a Explorar" in referer_notice.text
        assert parse_qs(urlsplit(_find_link(referer_notice.text, "Volver a Explorar", "/buscar")).query)["q"] == ["cajera"]

        # 2) Standalone mobile detail page (/oportunidades/detalle) preserves return_to & saves in place
        ficha = client.get(ficha_href)
        assert ficha.status_code == 200
        assert "← Volver a Explorar" in ficha.text
        assert 'class="coast"' not in ficha.text
        assert f'#{anchor}' in _find_link(ficha.text, "Volver a Explorar", "/buscar")
        ficha_form = next(f for f in _collect(ficha.text).forms if f["attrs"].get("action") == "/seguimiento")
        ficha_data = _field_dict(ficha_form)
        ficha_data["notes"] = ["Nota desde ficha móvil"]
        saved_ficha = client.post("/seguimiento", data=ficha_data, headers=HEADERS)
        assert saved_ficha.status_code == 303
        assert saved_ficha.headers["location"].startswith("/oportunidades/detalle?")
        assert "ok=1" in saved_ficha.headers["location"]
        ficha_after = client.get(saved_ficha.headers["location"])
        assert ficha_after.status_code == 200
        assert "Cambios guardados." in ficha_after.text
        assert "Nota desde ficha móvil" in ficha_after.text
        assert f'#{anchor}' in _find_link(ficha_after.text, "Volver a Explorar", "/buscar")

        # 3) /preparar renders ← Volver a Explorar and keeps return_to across channel tabs & tracking save
        prep = client.get(prep_href)
        assert prep.status_code == 200
        assert "← Volver a Explorar" in prep.text
        assert f'#{anchor}' in _find_link(prep.text, "Volver a Explorar", "/buscar")
        wa_link = _find_link(prep.text, "WhatsApp", "/preparar")
        assert parse_qs(urlsplit(wa_link).query)["return_to"][0].endswith(f"#{anchor}")
        hist_link = _find_link(prep.text, "Ver historial", "/seguimiento/detalle")
        assert parse_qs(urlsplit(hist_link).query)["return_to"][0].endswith(f"#{anchor}")
        cit_from_prep = _find_link(prep.text, "Abrir gestión CIT", f"/avisos/{nid}")
        assert parse_qs(urlsplit(cit_from_prep).query)["return_to"][0].endswith(f"#{anchor}")

        # 4) /seguimiento/detalle renders ← Volver a Explorar and keeps return_to on save
        det = client.get(det_href)
        assert det.status_code == 200
        assert "← Volver a Explorar" in det.text
        assert f'#{anchor}' in _find_link(det.text, "Volver a Explorar", "/buscar")

        # 5) /avisos/<id> renders ← Volver a Explorar and propagates return_to in action & picker forms
        notice_page = client.get(cit_href)
        assert notice_page.status_code == 200
        assert "← Volver a Explorar" in notice_page.text
        assert f'#{anchor}' in _find_link(notice_page.text, "Volver a Explorar", "/buscar")
        discard_form = next(f for f in _collect(notice_page.text).forms if f["attrs"].get("action") == f"/avisos/{nid}/descartar")
        assert _field_dict(discard_form)["return_to"][0].endswith(f"#{anchor}")

        # 6) From /inicio: split pane active without reminders, no grid-2, links return to /inicio#opp-...
        inicio = client.get("/inicio")
        assert inicio.status_code == 200
        assert 'class="grid-2"' not in inicio.text
        assert 'data-split-root' in inicio.text
        inicio_prep = _find_link(inicio.text, "Preparar postulación", "/preparar")
        assert parse_qs(urlsplit(inicio_prep).query)["return_to"][0] == f"/inicio#{anchor}"
        prep_from_inicio = client.get(inicio_prep)
        assert "← Volver a Inicio" in prep_from_inicio.text
        assert f"/inicio#{anchor}" in prep_from_inicio.text

        # 7) From /guardadas?filtro=guardada: quick toggle preserves filtro + #anchor; detail links return
        guardadas = client.get("/guardadas?filtro=guardada")
        assert guardadas.status_code == 200
        assert f'id="{anchor}"' in guardadas.text
        g_prep = _find_link(guardadas.text, "Preparar CV", "/preparar")
        assert parse_qs(urlsplit(g_prep).query)["return_to"][0] == f"/guardadas?filtro=guardada#{anchor}"
        g_toggle = next(f for f in _collect(guardadas.text).forms if f["attrs"].get("action") == "/seguimiento")
        toggled = client.post("/seguimiento", data=_field_dict(g_toggle), headers=HEADERS)
        assert toggled.status_code == 303
        loc = urlsplit(toggled.headers["location"])
        assert loc.path == "/guardadas"
        assert parse_qs(loc.query)["filtro"] == ["guardada"]
        assert parse_qs(loc.query)["ok"] == ["1"]
        assert loc.fragment == anchor

        # 8) A disappeared opportunity returns a 404 with a safe back link.
        gone_return = urlencode({"target_id": "vac-desaparecida", "return_to": "/buscar?q=cajera#opp-vac-desaparecida"})
        gone = client.get(f"/oportunidades/detalle?{gone_return}")
        assert gone.status_code == 404
        assert "Oportunidad no encontrada" in gone.text
        assert 'class="coast"' not in gone.text
        back_gone = _find_link(gone.text, "Volver a Explorar", "/buscar")
        assert urlsplit(back_gone).fragment == ""
        assert parse_qs(urlsplit(back_gone).query)["q"] == ["cajera"]

        # 9) Unsafe external return_to values are rejected and fall back safely
        for bad in ("https://evil.example/x", "//evil.example/x", "javascript:alert(1)", "/buscar#bad<script>"):
            q = urlencode({"target_id": tid, "return_to": bad})
            p = client.get(f"/preparar?{q}")
            assert p.status_code == 200
            assert "evil.example" not in p.text
            assert "javascript:" not in p.text
            assert _find_link(p.text, "Volver a Explorar", "/buscar") == "/buscar"

            d = client.get(f"/seguimiento/detalle?{q}")
            assert d.status_code == 200
            assert "evil.example" not in d.text
            assert _find_link(d.text, "Volver a Postulaciones", "/seguimiento") == "/seguimiento"

        # Zero CIT outbox or send attempts
        with sqlite3.connect(store.path) as conn:
            assert conn.execute("SELECT COUNT(*) FROM cit_outbox").fetchone()[0] == 0
            assert conn.execute("SELECT COUNT(*) FROM cit_attempts").fetchone()[0] == 0
