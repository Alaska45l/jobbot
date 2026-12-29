"""Synthetic end-to-end tests for /preparar -> CIT preview -> confirm -> mocked SMTP."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from email import message_from_bytes
from hashlib import sha256
from html import unescape
from html.parser import HTMLParser
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import types
from urllib.parse import parse_qs, urlsplit

import pytest

fastapi = pytest.importorskip("fastapi")
pytest.importorskip("httpx")
from fastapi.testclient import TestClient

from jobbot.cit import application, service, web as cit_web
from jobbot.cit.extract import Notice
from jobbot.cit.store import Conflict, Draft, Store, now_us
from jobbot.cv import profiles as cv_profiles
from jobbot.cv.local_catalog import LocalCatalog
from jobbot.cv.manager import ProfileManager
from jobbot.db import tracking
from jobbot.matching import cit_target_key
from jobbot.search import listing

PORT = 8768
ORIGIN = f"http://127.0.0.1:{PORT}"
HEADERS = {"Origin": ORIGIN}
SENDER = "candidato.demo@example.com"
RECIPIENT = "rrhh.demo@example.com"
EDITED_RECIPIENT = "seleccion.demo@example.com"


class _FormCollector(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.forms: list[dict] = []
        self._form: dict | None = None
        self._textarea: str | None = None

    def handle_starttag(self, tag: str, attrs) -> None:
        data = dict(attrs)
        if tag == "form":
            self._form = {"attrs": data, "fields": [], "disabled_submit": False}
        elif self._form is not None and tag == "input":
            if "name" in data:
                self._form["fields"].append((data["name"], data.get("value", "")))
        elif self._form is not None and tag == "textarea":
            self._textarea = data.get("name")
            if self._textarea:
                self._form["fields"].append((self._textarea, ""))
        elif self._form is not None and tag == "button":
            if data.get("type", "submit") == "submit" and "disabled" in data:
                self._form["disabled_submit"] = True

    def handle_data(self, data: str) -> None:
        if self._form is not None and self._textarea:
            for idx in range(len(self._form["fields"]) - 1, -1, -1):
                if self._form["fields"][idx][0] == self._textarea:
                    name, prev = self._form["fields"][idx]
                    self._form["fields"][idx] = (name, prev + data)
                    break

    def handle_endtag(self, tag: str) -> None:
        if tag == "textarea":
            self._textarea = None
        elif tag == "form" and self._form is not None:
            self.forms.append(self._form)
            self._form = None


def _forms(html: str, action: str) -> list[dict]:
    parser = _FormCollector()
    parser.feed(html)
    return [f for f in parser.forms if f["attrs"].get("action") == action]


def _fields(form: dict) -> dict[str, str]:
    return {k: v for k, v in form["fields"]}


def _seed_notice(
    store: Store,
    *,
    post_id: str = "p1",
    url: str = "https://cit.example.invalid/p1",
    text: str = f"Buscamos Barista\nEmpresa: Café Sintético\nEnviar CV a {RECIPIENT}\nAsunto: BAR-01",
    role: str = "Barista",
    employer: str = "Café Sintético",
    profile: str = "CV_Barista",
    email: str = RECIPIENT,
    email_hint: str = "",
    subject: str = "BAR-01",
    actionable: int = 1,
    physical_only: int = 0,
    phone_only: int = 0,
    whatsapp: int = 0,
    phone: str = "",
    reason: str = "",
) -> int:
    now = now_us()
    fp = sha256(f"{post_id}:{text}".encode()).hexdigest()
    with store.connect() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO cit_posts(id,url,published,updated,ready) VALUES(?,?,?,?,1)",
            (post_id, url, now, now),
        )
        cur = conn.execute(
            """INSERT INTO cit_notices(
                fingerprint,text,role,employer,profile,email,phone,whatsapp,address,
                subject,evidence,reason,actionable,physical_only,phone_only,
                section_override,discarded,email_hint,historical,discovered
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL,0,?,0,?)""",
            (
                fp, text, role, employer, profile, email, phone, whatsapp, "",
                subject, "", reason, actionable, physical_only, phone_only,
                email_hint, now,
            ),
        )
        nid = int(cur.lastrowid)
        conn.execute(
            "INSERT INTO cit_post_notices(post_id,notice_id,image_url) VALUES(?,?,?)",
            (post_id, nid, ""),
        )
    return nid


def _make_env(tmp_path: Path, monkeypatch, *, configured: set[str] | None = None):
    tmp_path.mkdir(parents=True, exist_ok=True)
    cit_db = tmp_path / "cit.sqlite"
    tracking_db = tmp_path / "tracking.sqlite"
    search_cache = tmp_path / "search-cache.json"
    cv_store = tmp_path / "cv-private" / "profiles.json"
    search_cache.write_text("[]", encoding="utf-8")

    store = Store(cit_db)
    store.init()

    xdg_state = tmp_path / "xdg-state"
    xdg_state.mkdir(parents=True, exist_ok=True)
    os.chmod(xdg_state, 0o700)
    monkeypatch.setenv("XDG_STATE_HOME", str(xdg_state))
    monkeypatch.delenv("CIT_AUTO_PROFILES", raising=False)
    monkeypatch.delenv("JOBBOT_CANDIDATE_FILE", raising=False)
    monkeypatch.setattr(service, "load_dotenv", lambda *_args, **_kwargs: False)

    monkeypatch.setenv("JOBBOT_DB_PATH", str(tracking_db))
    monkeypatch.setenv("JOBBOT_SEARCH_CACHE", str(search_cache))
    monkeypatch.setenv("JOBBOT_CV_STORE_PATH", str(cv_store))
    monkeypatch.setenv("SMTP_HOST", "smtp.example.invalid")
    monkeypatch.setenv("SMTP_PORT", "587")
    monkeypatch.setenv("SMTP_USER", SENDER)
    monkeypatch.setenv("SMTP_PASS", "synthetic-pass")
    monkeypatch.setenv("SENDER_NAME", "Persona Demo")
    monkeypatch.setattr(
        cit_web, "paths", lambda: (tmp_path / "catalogo.sqlite", tracking_db, search_cache),
    )

    allowed = configured if configured is not None else {"CV_Barista", "CV_Atencion_Cliente"}
    is_conf = lambda code: code in allowed
    monkeypatch.setattr(application, "perfil_configurado", is_conf)
    monkeypatch.setattr(cit_web, "perfil_configurado", is_conf)
    monkeypatch.setattr(cv_profiles, "perfil_configurado", is_conf)
    monkeypatch.setattr(cv_profiles, "CANDIDATE_CONFIGURED", bool(allowed))

    excluded: set[str] = set()
    monkeypatch.setattr(cit_web, "esta_excluido", lambda addr: addr.casefold() in excluded)
    monkeypatch.setattr(service, "esta_excluido", lambda addr: addr.casefold() in excluded)

    sent: list[dict] = []

    def fake_smtp(config, destinatario, payload):
        sent.append({"host": config.host, "user": config.user, "to": destinatario, "payload": payload})
        return "aceptado", "Simulado OK"

    monkeypatch.setattr(application, "enviar_smtp", fake_smtp)
    monkeypatch.setattr("jobbot.outreach.transport.enviar_smtp", fake_smtp)
    return store, tracking_db, cv_store, excluded, sent


def _empty_catalog(tmp_path: Path) -> LocalCatalog:
    root = tmp_path / "empty-checkout"
    root.mkdir(parents=True, exist_ok=True)
    inv_dir = tmp_path / "empty-inv"
    inv_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(inv_dir, 0o700)
    return LocalCatalog(root, inv_dir / "catalog.json")


def _target_id_for(store: Store, tracking_db: Path, notice_id: int) -> str:
    from jobbot.cit.search_web import call_search

    snap = call_search(
        params={"city": "", "source": ""},
        hide_expired=False,
        cit_path=store.path,
        discarded=False,
        tracking_db=tracking_db,
    )
    for item in snap["items"]:
        ids = {o["notice_id"] for o in item["origins"] if o["source"] == "CIT" and o.get("notice_id") is not None}
        if ids == {notice_id}:
            return item["target_id"]
    raise AssertionError(f"No unambiguous target_id for notice {notice_id}")


def _extract_attachment(payload: bytes) -> tuple[str, bytes, str, str, str]:
    msg = message_from_bytes(payload)
    body = ""
    att_name = ""
    att_bytes = b""
    for part in msg.walk():
        disp = part.get_content_disposition()
        if disp == "attachment":
            att_name = part.get_filename() or ""
            att_bytes = part.get_payload(decode=True) or b""
        elif part.get_content_type() == "text/plain" and not disp:
            body = part.get_payload(decode=True).decode("utf-8")
    return att_name, att_bytes, msg["To"], msg["Subject"], body


def _make_profile_manager(cv_store: Path) -> tuple[ProfileManager, str]:
    pm = ProfileManager(cv_store)
    snap = pm.snapshot()
    saved = pm.set_shared_contact(
        {"nombre": "Persona Demo", "ubicacion": "Mar del Plata", "email": SENDER, "telefono": "2235550100"},
        expected_version=snap["version"],
    )
    created = pm.create_profile(
        "CV Soporte Prueba",
        {
            "code": "CV_Soporte_IT",
            "title": "Soporte Técnico",
            "summary": "Perfil sintético de soporte.",
            "skills": ["Linux", "Redes"],
        },
        expected_version=saved["version"],
    )
    return pm, f"pm-{created['id']}"


async def _idle_dispatch(*_args):
    """Keep the app's worker live while the test drives dispatch_once explicitly."""
    await asyncio.Event().wait()


def test_preparar_whatsapp_reviews_edited_message_without_dispatch(tmp_path, monkeypatch):
    store, tracking_db, cv_store, _excluded, sent = _make_env(tmp_path, monkeypatch)
    notice_id = _seed_notice(
        store, text="Buscamos Barista\nEnviar CV por WhatsApp al +54 9 223 555 0100",
        phone="+5492235550100", whatsapp=1, phone_only=1, actionable=0, email="",
    )
    target_id = _target_id_for(store, tracking_db, notice_id)
    pdf = _minimal_pdf(1)

    async def fake_compile(*_args, **_kwargs):
        return pdf

    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", fake_compile)
    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False, tracking_db=tracking_db,
        cv_store_path=cv_store, cv_local_catalog=_empty_catalog(tmp_path),
    )
    endpoint = "/preparar/whatsapp"
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        no_source = client.get("/preparar", params={"channel": "WhatsApp"})
        assert _fields(_forms(no_source.text, endpoint)[0])["recipient"] == ""
        prep = client.get("/preparar", params={
            "channel": "WhatsApp", "target_id": target_id,
            "notice_id": notice_id, "profile": "CV_Barista",
        })
        assert "https://wa.me/" not in prep.text
        assert '<option value="CV_Barista" selected' in prep.text
        download_url = unescape(re.search(r'href="(/curriculums/CV_Barista/pdf[^"]*descargar=true)"', prep.text)[1])
        download = client.get(download_url)
        assert download.content == pdf
        assert download.headers["content-disposition"].startswith("attachment;")

        values = _fields(_forms(prep.text, endpoint)[0])
        assert values["recipient"] == "+5492235550100"
        edited = "¡Hola! Café & té + 50% #1?\r\n<CV> 🙂"
        values.update(recipient="+12025550100", body=edited)
        review = client.post(endpoint, data=values, headers=HEADERS)
        assert review.status_code == 200
        assert "no-store" in review.headers["cache-control"]
        assert "location" not in review.headers
        link = unescape(re.search(r'href="(https://wa\.me/[^"]+)"', review.text)[1])
        parsed = urlsplit(link)
        assert parsed.path == "/12025550100"
        assert parse_qs(parsed.query) == {"text": [edited.replace("\r\n", "\n")]}
        assert "%0A" in link and "%2B" in link and "%26" in link
        assert "&lt;CV&gt;" in review.text
        assert review.text.index("Adjuntá el CV en WhatsApp") < review.text.index("Abrir chat ↗")

        for bad_values in (
            {"recipient": ""}, {"recipient": "https://example.invalid/"},
            {"recipient": "+120255５０１００"}, {"recipient": "+0000000000"},
            {"recipient": "+1234567890123456"}, {"body": " \n "},
            {"body": "Texto\x00inválido"}, {"body": "a" * 2001},
        ):
            invalid = client.post(endpoint, data=values | bad_values, headers=HEADERS)
            assert invalid.status_code == 422
            assert "https://wa.me/" not in invalid.text
        assert client.post(endpoint, data=values, headers={"Origin": "https://example.invalid"}).status_code == 403
        assert client.post(endpoint, data=values | {"csrf": "incorrecto"}, headers=HEADERS).status_code == 403

    assert sent == []
    assert tracking.list_tracking(db_path=tracking_db) == []
    with store.connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM cit_outbox").fetchone()[0] == 0


def test_preparar_builtin_full_flow_with_mocked_smtp(tmp_path, monkeypatch):
    store, tracking_db, cv_store, _excluded, sent = _make_env(tmp_path, monkeypatch)
    nid = _seed_notice(store)
    tid = _target_id_for(store, tracking_db, nid)
    pdf_bytes = b"%PDF-1.7\n%builtin-barista-bytes\n"

    async def fake_compile(*_args, **kwargs):
        assert kwargs.get("perfil_cv") == "CV_Barista"
        return pdf_bytes

    monkeypatch.setattr(application, "compilar_cv_dinamico", fake_compile)
    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", fake_compile)

    monkeypatch.setattr(cit_web, "dispatch_forever", _idle_dispatch)
    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=_empty_catalog(tmp_path),
    )
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        prep = client.get(
            "/preparar",
            params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": "CV_Barista"},
        )
        assert prep.status_code == 200
        assert "nunca envía correos" in prep.text.lower()
        forms = _forms(prep.text, f"/avisos/{nid}/preparar")
        assert len(forms) == 1
        assert not forms[0]["disabled_submit"]
        data = _fields(forms[0])
        assert data["profile"] == "CV_Barista"
        assert data["cv_ref"] == ""
        assert data["recipient"] == RECIPIENT

        # Edit recipient, subject, body, filename
        data.update(
            recipient=EDITED_RECIPIENT,
            subject="Asunto editado desde Preparar",
            body="Mensaje editado sintético.\nGracias.",
            filename="CV_Barista_Editado.pdf",
        )
        # Missing Origin rejected (CSRF/same-origin guard)
        assert client.post(f"/avisos/{nid}/preparar", data=data).status_code == 403
        # Valid submit creates tokenized preview
        resp = client.post(f"/avisos/{nid}/preparar", data=data, headers=HEADERS, follow_redirects=False)
        assert resp.status_code == 303
        preview_url = resp.headers["location"]
        assert preview_url.startswith(f"/avisos/{nid}/previa/")
        token = preview_url.rsplit("/", 1)[-1]

        preview = client.get(preview_url)
        assert preview.status_code == 200
        assert EDITED_RECIPIENT in preview.text
        assert "Asunto editado desde Preparar" in preview.text
        assert "Mensaje editado sintético." in preview.text
        assert "CV_Barista_Editado.pdf" in preview.text
        assert f'src="{preview_url}/cv"' in preview.text
        assert "data-pdf-viewer" in preview.text
        assert "frame-src 'self'" in preview.headers["content-security-policy"]

        preview_pdf = client.get(f"{preview_url}/cv")
        assert preview_pdf.status_code == 200
        assert preview_pdf.content == pdf_bytes
        assert "frame-ancestors 'self'" in preview_pdf.headers["content-security-policy"]
        preview_dl = client.get(f"{preview_url}/cv?descargar=true")
        assert preview_dl.status_code == 200
        assert preview_dl.headers["content-disposition"] == 'attachment; filename="CV_Barista_Editado.pdf"'
        assert "frame-ancestors 'none'" in preview_dl.headers["content-security-policy"]

        # Zero attempts before confirm
        assert not sent
        with store.connect() as conn:
            assert conn.execute("SELECT COUNT(*) FROM cit_attempts").fetchone()[0] == 0

        confirm_form = _fields(_forms(preview.text, f"/avisos/{nid}/confirmar")[0])
        assert confirm_form["token"] == token
        first = client.post(f"/avisos/{nid}/confirmar", data=confirm_form, headers=HEADERS, follow_redirects=False)
        assert first.status_code == 303
        second = client.post(f"/avisos/{nid}/confirmar", data=confirm_form, headers=HEADERS, follow_redirects=False)
        assert second.status_code == 409

        # Still zero SMTP calls until dispatch
        assert not sent

    assert asyncio.run(service.dispatch_once(store, frozenset())) is True
    assert asyncio.run(service.dispatch_once(store, frozenset())) is False
    assert len(sent) == 1
    att_name, att_bytes, to_hdr, subj_hdr, body_txt = _extract_attachment(sent[0]["payload"])
    assert sent[0]["to"] == EDITED_RECIPIENT
    assert to_hdr == EDITED_RECIPIENT
    assert subj_hdr == "Asunto editado desde Preparar"
    assert "Mensaje editado sintético." in body_txt
    assert att_name == "CV_Barista_Editado.pdf"
    assert att_bytes == pdf_bytes
    with store.connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM cit_attempts").fetchone()[0] == 1
        assert conn.execute("SELECT status FROM cit_outbox WHERE notice_id=?", (nid,)).fetchone()[0] == "aceptado"


def test_preparar_managed_cv_separates_cit_identity_and_preserves_pdf(tmp_path, monkeypatch):
    store, tracking_db, cv_store, _excluded, sent = _make_env(tmp_path, monkeypatch)
    _pm, pm_ref = _make_profile_manager(cv_store)
    nid = _seed_notice(store)
    tid = _target_id_for(store, tracking_db, nid)
    managed_pdf = b"%PDF-1.7\n%managed-soporte-exact-bytes\n"

    async def fake_compile(*_args, **kwargs):
        assert kwargs.get("render_data") is not None, "Must compile managed CV, never substitute built-in profile"
        assert kwargs["render_data"]["name"] == "CV Soporte Prueba"
        return managed_pdf

    monkeypatch.setattr(application, "compilar_cv_dinamico", fake_compile)
    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", fake_compile)

    monkeypatch.setattr(cit_web, "dispatch_forever", _idle_dispatch)
    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=_empty_catalog(tmp_path),
    )
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        prep = client.get(
            "/preparar",
            params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": pm_ref},
        )
        assert prep.status_code == 200
        form = _forms(prep.text, f"/avisos/{nid}/preparar")[0]
        assert not form["disabled_submit"]
        data = _fields(form)
        assert data["profile"] == "CV_Barista"
        assert data["cv_ref"] == pm_ref
        data.update(recipient=EDITED_RECIPIENT, subject="Postulación con CV propio", body="Cuerpo propio.", filename="CV_Propio.pdf")
        resp = client.post(f"/avisos/{nid}/preparar", data=data, headers=HEADERS, follow_redirects=False)
        assert resp.status_code == 303
        preview_url = resp.headers["location"]

        preview = client.get(preview_url)
        assert "CV Soporte Prueba" in preview.text
        assert client.get(f"{preview_url}/cv").content == managed_pdf

        # Reopening /avisos/{id} preserves cv_ref so editing never substitutes PDF
        notice_page = client.get(f"/avisos/{nid}")
        nform = _fields(_forms(notice_page.text, f"/avisos/{nid}/preparar")[0])
        assert nform["cv_ref"] == pm_ref
        nform["body"] = "Cuerpo revisado en CIT."
        resp2 = client.post(f"/avisos/{nid}/preparar", data=nform, headers=HEADERS, follow_redirects=False)
        assert resp2.status_code == 303
        preview2_url = resp2.headers["location"]
        assert client.get(f"{preview2_url}/cv").content == managed_pdf

        # Reopening /preparar without ?profile= preserves the saved draft's cv_ref
        prep_again = client.get("/preparar", params={"target_id": tid, "notice_id": str(nid), "channel": "Correo"})
        assert f'value="{pm_ref}" selected' in prep_again.text
        assert "Cuerpo revisado en CIT." in prep_again.text

        # Confirm once, second rejected
        cform = _fields(_forms(client.get(preview2_url).text, f"/avisos/{nid}/confirmar")[0])
        assert client.post(f"/avisos/{nid}/confirmar", data=cform, headers=HEADERS, follow_redirects=False).status_code == 303
        assert client.post(f"/avisos/{nid}/confirmar", data=cform, headers=HEADERS, follow_redirects=False).status_code == 409

    assert asyncio.run(service.dispatch_once(store, frozenset())) is True
    assert len(sent) == 1
    att_name, att_bytes, to_hdr, _subj, body_txt = _extract_attachment(sent[0]["payload"])
    assert to_hdr == EDITED_RECIPIENT
    assert att_name == "CV_Propio.pdf"
    assert att_bytes == managed_pdf
    assert "Cuerpo revisado en CIT." in body_txt


def test_preparar_local_paired_and_original_pdfs_without_typst(tmp_path, monkeypatch):
    store, tracking_db, cv_store, _excluded, sent = _make_env(tmp_path, monkeypatch)
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    (checkout / "cv_demo.typ").write_text("// typ demo", encoding="utf-8")
    paired_pdf = b"%PDF-1.7\n%local-paired-exact-bytes\n"
    (checkout / "cv_demo.pdf").write_bytes(paired_pdf)

    orig_dir = tmp_path / "originals"
    orig_dir.mkdir()
    orig_file = orig_dir / "CV_Original_Demo.pdf"
    orig_pdf = b"%PDF-1.7\n%standalone-original-exact-bytes\n"
    orig_file.write_bytes(orig_pdf)

    inv_dir = tmp_path / "state" / "jobbot" / "cv-catalog"
    inv_dir.mkdir(parents=True)
    os.chmod(inv_dir, 0o700)
    catalog = LocalCatalog(checkout, inv_dir / "catalog.json")
    catalog.refresh()
    catalog.register_originals([orig_file])
    opts = catalog.options()
    paired_ref = next(ref for ref, item in opts.items() if not item.get("standalone"))
    orig_ref = next(ref for ref, item in opts.items() if item.get("standalone"))

    async def forbid_compile(*_args, **_kwargs):
        raise AssertionError("Typst must never be called for local PDFs")

    monkeypatch.setattr(application, "compilar_cv_dinamico", forbid_compile)
    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", forbid_compile)

    nid_pair = _seed_notice(store, post_id="p-pair", text=f"Buscamos Barista\nEnviar CV a {RECIPIENT}\nAsunto: PAIR-1")
    tid_pair = _target_id_for(store, tracking_db, nid_pair)
    nid_orig = _seed_notice(store, post_id="p-orig", text=f"Buscamos Barista\nEnviar CV a {RECIPIENT}\nAsunto: ORIG-2", subject="ORIG-2")
    tid_orig = _target_id_for(store, tracking_db, nid_orig)

    monkeypatch.setattr(cit_web, "dispatch_forever", _idle_dispatch)
    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=catalog,
    )

    # Non-loopback client cannot view or attach standalone original PDF
    with TestClient(app, base_url=ORIGIN) as remote_client:
        prep_remote = remote_client.get(
            "/preparar",
            params={"target_id": tid_orig, "notice_id": str(nid_orig), "channel": "Correo", "profile": orig_ref},
        )
        assert "<iframe" not in prep_remote.text
        assert "data-pdf-restricted" in prep_remote.text
        assert "127.0.0.1" in prep_remote.text
        assert "Para adjuntar este PDF original abrí T.E.R.O desde <code>127.0.0.1</code>." in prep_remote.text
        remote_form = _forms(prep_remote.text, f"/avisos/{nid_orig}/preparar")[0]
        assert remote_form["disabled_submit"]
        remote_data = _fields(remote_form)
        remote_data.update(recipient=RECIPIENT, subject="X", body="Y", filename="CV.pdf")
        assert remote_client.post(f"/avisos/{nid_orig}/preparar", data=remote_data, headers=HEADERS).status_code == 403

    # Loopback client succeeds for both paired local PDF and standalone original PDF
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as local_client:
        for nid, tid, ref, expected_bytes, is_orig in (
            (nid_pair, tid_pair, paired_ref, paired_pdf, False),
            (nid_orig, tid_orig, orig_ref, orig_pdf, True),
        ):
            prep = local_client.get(
                "/preparar",
                params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": ref},
            )
            assert prep.status_code == 200
            assert "data-pdf-viewer" in prep.text
            assert f'class="pdf-frame" src="/curriculums/{ref}/pdf' in prep.text
            assert "Original" in prep.text
            if is_orig:
                assert f'/curriculums/{ref}/pdf?vista=' in prep.text
                assert 'descargar=true' in prep.text
            else:
                assert f'/curriculums/{ref}/pdf' in prep.text
            assert local_client.get(f"/curriculums/{ref}/pdf").content == expected_bytes
            form = _forms(prep.text, f"/avisos/{nid}/preparar")[0]
            assert not form["disabled_submit"]
            data = _fields(form)
            assert data["cv_ref"] == ref
            assert data["profile"] == "CV_Barista"
            data.update(recipient=RECIPIENT, subject=f"Asunto {nid}", body=f"Cuerpo {nid}", filename=f"CV_{nid}.pdf")
            resp = local_client.post(f"/avisos/{nid}/preparar", data=data, headers=HEADERS, follow_redirects=False)
            assert resp.status_code == 303
            preview_url = resp.headers["location"]
            preview_page = local_client.get(preview_url)
            assert "data-pdf-viewer" in preview_page.text
            assert f'src="{preview_url}/cv"' in preview_page.text
            assert "Original" in preview_page.text
            assert f"notice_id={nid}" in preview_page.text and f"profile={ref}" in preview_page.text
            assert local_client.get(f"{preview_url}/cv").content == expected_bytes
            cform = _fields(_forms(preview_page.text, f"/avisos/{nid}/confirmar")[0])
            assert local_client.post(f"/avisos/{nid}/confirmar", data=cform, headers=HEADERS, follow_redirects=False).status_code == 303
            assert local_client.post(f"/avisos/{nid}/confirmar", data=cform, headers=HEADERS, follow_redirects=False).status_code == 409

    # Delete source PDF after confirmation to prove reviewed bytes are preserved until transport.
    orig_file.unlink()
    monkeypatch.setattr(service, "SEND_INTERVAL", 0)
    assert asyncio.run(service.dispatch_once(store, frozenset())) is True
    assert asyncio.run(service.dispatch_once(store, frozenset())) is True
    assert len(sent) == 2
    delivered = { _extract_attachment(item["payload"])[0]: _extract_attachment(item["payload"])[1] for item in sent }
    assert delivered == {
        f"CV_{nid_pair}.pdf": paired_pdf,
        f"CV_{nid_orig}.pdf": orig_pdf,
    }


def test_preparar_security_guards_and_incompatible_flows(tmp_path, monkeypatch):
    store, tracking_db, cv_store, excluded, sent = _make_env(tmp_path, monkeypatch)
    pm, pm_ref = _make_profile_manager(cv_store)
    snap = pm.snapshot()
    pm.archive_profile(pm_ref[3:], expected_version=snap["version"])

    # Oversized local PDF (> 5 MB)
    checkout = tmp_path / "checkout2"
    checkout.mkdir()
    (checkout / "big.typ").write_text("// typ", encoding="utf-8")
    (checkout / "big.pdf").write_bytes(b"%PDF-1.7\n" + b"0" * (5 * 1024 * 1024 + 100))
    inv_dir = tmp_path / "state2" / "jobbot" / "cv-catalog"
    inv_dir.mkdir(parents=True)
    os.chmod(inv_dir, 0o700)
    catalog = LocalCatalog(checkout, inv_dir / "catalog.json")
    catalog.refresh()
    big_ref = next(iter(catalog.options()))

    async def fake_compile(*_args, **_kwargs):
        return b"%PDF-1.7\n%ok\n"

    monkeypatch.setattr(application, "compilar_cv_dinamico", fake_compile)
    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", fake_compile)

    nid1 = _seed_notice(store, post_id="p-sec-1")
    tid1 = _target_id_for(store, tracking_db, nid1)
    nid_other = _seed_notice(store, post_id="p-sec-2", text=f"Buscamos Barista\nEmpresa: Otro Local\nEnviar CV a {RECIPIENT}", employer="Otro Local")
    nid_hint = _seed_notice(
        store, post_id="p-hint", text="Buscamos Barista\nEnviar CV a rrhhQ example.com",
        email="", email_hint="rrhh@example.com", actionable=0,
    )
    nid_wa = _seed_notice(
        store, post_id="p-wa", text="Buscamos Barista\nWhatsApp +54 9 223 555 0100",
        email="", phone="+5492235550100", whatsapp=1, phone_only=1, actionable=0,
    )

    monkeypatch.setattr(cit_web, "dispatch_forever", _idle_dispatch)
    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=catalog,
    )
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        # 1) Mismatched target_id -> stays local on GET, 409 on POST
        mismatch = client.get("/preparar", params={"target_id": tid1, "notice_id": str(nid_other), "channel": "Correo"})
        assert not _forms(mismatch.text, f"/avisos/{nid_other}/preparar")
        assert "vínculo único" in mismatch.text.lower()
        csrf = re.search(r'name="csrf" value="([^"]+)"', mismatch.text)[1]
        assert client.post(
            f"/avisos/{nid_other}/preparar",
            data={"csrf": csrf, "profile": "CV_Barista", "target_id": tid1, "recipient": RECIPIENT, "subject": "S", "body": "B", "filename": "CV.pdf"},
            headers=HEADERS,
        ).status_code == 409

        # 2) Spontaneous company target_id -> stays local
        emp_prep = client.get("/preparar", params={"target_id": "emp-demo", "notice_id": str(nid1), "channel": "Correo"})
        assert not _forms(emp_prep.text, f"/avisos/{nid1}/preparar")

        # 3) Non-email channel tab -> stays local draft copy flow
        for ch in ("WhatsApp", "Teléfono", "Presencial", "Formulario"):
            ch_prep = client.get("/preparar", params={"target_id": tid1, "notice_id": str(nid1), "channel": ch})
            assert not _forms(ch_prep.text, f"/avisos/{nid1}/preparar")
            assert "Solo preparación local" in ch_prep.text

        # 4) Non-avisos section (phone_only) -> stays local
        wa_prep = client.get("/preparar", params={"notice_id": str(nid_wa), "channel": "Correo"})
        assert not _forms(wa_prep.text, f"/avisos/{nid_wa}/preparar")

        # 5) Uncertain email_hint -> recipient input NOT prefilled
        hint_prep = client.get("/preparar", params={"notice_id": str(nid_hint), "channel": "Correo"})
        hint_form = _fields(_forms(hint_prep.text, f"/avisos/{nid_hint}/preparar")[0])
        assert hint_form["recipient"] == ""

        # 6) Client-supplied path / mismatched built-in / archived / oversized -> 422, no substitution
        for bad_ref in ("/etc/passwd", "../../secret.pdf", "CV_Soporte_IT", pm_ref, big_ref):
            res = client.post(
                f"/avisos/{nid1}/preparar",
                data={
                    "csrf": csrf, "profile": "CV_Barista", "cv_ref": bad_ref,
                    "recipient": RECIPIENT, "subject": "S", "body": "B", "filename": "CV.pdf",
                },
                headers=HEADERS,
            )
            assert res.status_code == 422, f"Expected 422 for cv_ref={bad_ref!r}"
        with store.connect() as conn:
            assert conn.execute("SELECT COUNT(*) FROM cit_outbox").fetchone()[0] == 0

        # 7) Archived CV disabled in GET /preparar
        arch_prep = client.get("/preparar", params={"target_id": tid1, "notice_id": str(nid1), "channel": "Correo", "profile": pm_ref})
        assert _forms(arch_prep.text, f"/avisos/{nid1}/preparar")[0]["disabled_submit"]

        # 8) Excluded recipient blocked at confirm
        excluded.add(RECIPIENT.casefold())
        ok_prep = client.post(
            f"/avisos/{nid1}/preparar",
            data={"csrf": csrf, "profile": "CV_Barista", "recipient": RECIPIENT, "subject": "S", "body": "B", "filename": "CV.pdf"},
            headers=HEADERS, follow_redirects=False,
        )
        assert ok_prep.status_code == 303
        token = ok_prep.headers["location"].rsplit("/", 1)[-1]
        assert client.post(f"/avisos/{nid1}/confirmar", data={"csrf": csrf, "token": token}, headers=HEADERS).status_code == 409

    # 9) Automatic channel rejects custom cv_ref
    with pytest.raises(Conflict):
        store.save_draft(
            nid_other,
            Draft(RECIPIENT, f"Demo <{SENDER}>", "CV_Barista", "S", "B", "CV.pdf", b"%PDF-1.7", "<m@example.com>", "k", pm_ref),
            automatic=True,
        )
    assert not sent


def test_preparar_unconfigured_profile_keeps_policy_gate(tmp_path, monkeypatch):
    store, tracking_db, cv_store, _excluded, _sent = _make_env(tmp_path, monkeypatch, configured=set())
    _pm, pm_ref = _make_profile_manager(cv_store)
    nid = _seed_notice(store)
    tid = _target_id_for(store, tracking_db, nid)

    async def fake_compile(*_args, **_kwargs):
        return b"%PDF-1.7\n%pm\n"

    monkeypatch.setattr(application, "compilar_cv_dinamico", fake_compile)
    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", fake_compile)

    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=_empty_catalog(tmp_path),
    )
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        prep = client.get("/preparar", params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": pm_ref})
        assert prep.status_code == 200
        assert "previsualizar y confirmar el envío por smtp" in prep.text.lower()
        data = _fields(_forms(prep.text, f"/avisos/{nid}/preparar")[0])
        data.update(recipient=RECIPIENT, subject="S", body="B", filename="CV.pdf")
        res = client.post(f"/avisos/{nid}/preparar", data=data, headers=HEADERS)
        assert res.status_code == 422


def test_store_init_migrates_legacy_cit_outbox_without_cv_ref(tmp_path):
    db_path = tmp_path / "legacy-cit.sqlite"
    with sqlite3.connect(db_path) as conn:
        conn.executescript("""
            CREATE TABLE cit_notices (
                id INTEGER PRIMARY KEY, fingerprint TEXT UNIQUE, text TEXT, role TEXT,
                employer TEXT, profile TEXT, email TEXT, phone TEXT, whatsapp INTEGER,
                address TEXT, subject TEXT, evidence TEXT, reason TEXT, actionable INTEGER,
                historical INTEGER, discovered INTEGER
            );
            CREATE TABLE cit_outbox (
                notice_id INTEGER PRIMARY KEY, token TEXT UNIQUE, status TEXT, mode TEXT,
                created INTEGER, next_attempt INTEGER, dedupe_key TEXT, recipient TEXT,
                sender TEXT, profile TEXT, subject TEXT, body TEXT, filename TEXT,
                pdf BLOB, message_id TEXT UNIQUE, detail TEXT DEFAULT '', attempts INTEGER DEFAULT 0
            );
        """)
    store = Store(db_path)
    store.init()
    with store.connect() as conn:
        cols = {row["name"] for row in conn.execute("PRAGMA table_info(cit_outbox)")}
        assert "cv_ref" in cols


def test_launcher_cli_and_lifespan_manual_only_dispatch_no_auto(tmp_path, monkeypatch):
    from jobbot import cli

    # 1) CLI validation for --despacho-manual
    parser = cli.build_parser()
    args = parser.parse_args(["--cit-serve", "--sin-trabajadores", "--despacho-manual", "--cit-port", "8766"])
    cli.validate_args(parser, args)
    assert args.sin_trabajadores and args.despacho_manual

    for invalid in (
        ["--cit-serve", "--despacho-manual"],
        ["--cit-sync", "--sin-trabajadores", "--despacho-manual"],
        ["--cit-serve", "--sin-trabajadores", "--despacho-manual", "--cit-auto"],
    ):
        with pytest.raises(SystemExit) as exc:
            parsed = parser.parse_args(invalid)
            cli.validate_args(parser, parsed)
        assert exc.value.code == 2

    # 2) service.run_cit wiring: plain --sin-trabajadores vs --despacho-manual
    captured: list[dict] = []

    def fake_create_app(store_arg, profiles_arg, *, port, start_workers=True, manual_dispatch=False, cv_store_path=None):
        captured.append(
            {
                "store_path": store_arg.path,
                "profiles": profiles_arg,
                "port": port,
                "start_workers": start_workers,
                "manual_dispatch": manual_dispatch,
                "cv_store_path": cv_store_path,
            }
        )
        return "app"

    monkeypatch.setattr(service, "load_dotenv", lambda *_a, **_kw: False)
    monkeypatch.setitem(sys.modules, "uvicorn", types.SimpleNamespace(run=lambda *a, **kw: None))
    monkeypatch.setitem(sys.modules, "jobbot.cit.web", types.SimpleNamespace(create_app=fake_create_app))
    cit_db = tmp_path / "run-cit.sqlite"
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.delenv("CIT_AUTO_PROFILES", raising=False)
    monkeypatch.setenv("JOBBOT_CV_STORE_PATH", str(tmp_path / "run-cit-cv" / "profiles.json"))

    plain_args = types.SimpleNamespace(
        cit_auto=False, dry_run=False, cit_sync=False, cit_port=8766,
        sin_trabajadores=True, despacho_manual=False,
    )
    service.run_cit(plain_args)
    assert captured[-1]["start_workers"] is False
    assert captured[-1]["manual_dispatch"] is False
    assert captured[-1]["profiles"] == frozenset()

    service.run_cit(args)
    assert captured[-1]["start_workers"] is False
    assert captured[-1]["manual_dispatch"] is True
    assert captured[-1]["profiles"] == frozenset()

    for bad_args in (
        types.SimpleNamespace(
            cit_auto=False, dry_run=False, cit_sync=False, cit_port=8766,
            sin_trabajadores=False, despacho_manual=True,
        ),
        types.SimpleNamespace(
            cit_auto=True, dry_run=False, cit_sync=False, cit_port=8766,
            sin_trabajadores=True, despacho_manual=True,
        ),
    ):
        with pytest.raises(ValueError):
            service.run_cit(bad_args)

    # 3) iniciar-buscador.sh passes --despacho-manual
    launcher_dir = tmp_path / "launcher"
    (launcher_dir / ".venv" / "bin").mkdir(parents=True)
    launcher = launcher_dir / "iniciar-buscador.sh"
    shutil.copy2(Path(__file__).resolve().parents[1] / "iniciar-buscador.sh", launcher)
    stub = launcher_dir / ".venv" / "bin" / "python"
    stub.write_text(
        '#!/bin/sh\n'
        'if [ "${1:-}" = "-c" ]; then\n'
        '    case "${2:-}" in\n'
        f'        *dotenv_values*) exec "{sys.executable}" "$@" ;;\n'
        '        *) exit 0 ;;\n'
        '    esac\n'
        'fi\n'
        'printf "ARGS=%s\\n" "$*"\n',
        encoding="utf-8",
    )
    stub.chmod(0o755)
    clean_env = {"PATH": os.environ["PATH"], "HOME": str(tmp_path)}
    out = subprocess.check_output(["sh", str(launcher)], env=clean_env, text=True)
    assert "ARGS=-m jobbot --cit-serve --sin-trabajadores --despacho-manual --cit-port 8766\n" in out

    # 4) Real lifespan dispatch_forever without calling dispatch_once in test
    store, tracking_db, cv_store, _excluded, sent = _make_env(tmp_path / "life", monkeypatch)
    auto_nid = _seed_notice(
        store, post_id="p-auto",
        text=f"Buscamos Barista\nEmpresa: Auto Demo\nEnviar CV a {RECIPIENT}\nAsunto: AUTO-1",
        employer="Auto Demo", subject="AUTO-1",
    )
    manual_nid = _seed_notice(
        store, post_id="p-manual",
        text=f"Buscamos Barista\nEmpresa: Manual Demo\nEnviar CV a {RECIPIENT}\nAsunto: MAN-1",
        employer="Manual Demo", subject="MAN-1",
    )
    manual_tid = _target_id_for(store, tracking_db, manual_nid)
    store.save_draft(
        auto_nid,
        Draft(
            RECIPIENT, f"Persona Demo <{SENDER}>", "CV_Barista",
            "Auto pendiente", "No debe enviarse", "CV_Auto.pdf",
            b"%PDF-1.7\n%auto-should-stay-pending\n", "<auto@example.com>", "auto-key",
        ),
        automatic=True,
    )
    manual_pdf = b"%PDF-1.7\n%manual-lifespan-exact-bytes\n"

    async def fake_compile(*_args, **_kwargs):
        return manual_pdf

    monkeypatch.setattr(application, "compilar_cv_dinamico", fake_compile)
    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", fake_compile)

    async def forbid_collector(*_args, **_kwargs):
        raise AssertionError("collect_forever must never start in manual_dispatch mode")

    monkeypatch.setattr(cit_web, "collect_forever", forbid_collector)

    real_sleep = asyncio.sleep
    cycle_event = asyncio.Event()
    cycles = 0

    async def run_lifespan_case():
        nonlocal cycles
        httpx = pytest.importorskip("httpx")
        orig_dispatch_forever = service.dispatch_forever

        async def fast_dispatch_forever(s, profs, ready):
            assert profs == frozenset()
            assert not ready.is_set()
            return await orig_dispatch_forever(s, profs, ready)

        async def fast_sleep(_delay):
            nonlocal cycles
            cycles += 1
            cycle_event.set()
            await real_sleep(0.01)

        monkeypatch.setattr(cit_web, "dispatch_forever", fast_dispatch_forever)
        monkeypatch.setattr(service.asyncio, "sleep", fast_sleep)

        app = cit_web.create_app(
            store, frozenset({"CV_Barista"}), port=PORT,
            start_workers=False, manual_dispatch=True,
            tracking_db=tracking_db, cv_store_path=cv_store,
            cv_local_catalog=_empty_catalog(tmp_path / "life"),
        )
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=ORIGIN) as client:
                # Before confirm: even across cycles, auto stays pending and 0 SMTP calls happen
                await asyncio.wait_for(cycle_event.wait(), timeout=2)
                cycle_event.clear()
                assert not sent

                prep = await client.get(
                    "/preparar",
                    params={"target_id": manual_tid, "notice_id": str(manual_nid), "channel": "Correo", "profile": "CV_Barista"},
                )
                assert prep.status_code == 200
                data = _fields(_forms(prep.text, f"/avisos/{manual_nid}/preparar")[0])
                data.update(recipient=EDITED_RECIPIENT, subject="Lifespan manual", body="Enviado por worker manual.", filename="CV_Life.pdf")
                resp = await client.post(f"/avisos/{manual_nid}/preparar", data=data, headers=HEADERS, follow_redirects=False)
                assert resp.status_code == 303
                preview = await client.get(resp.headers["location"])
                cform = _fields(_forms(preview.text, f"/avisos/{manual_nid}/confirmar")[0])
                assert (await client.post(f"/avisos/{manual_nid}/confirmar", data=cform, headers=HEADERS, follow_redirects=False)).status_code == 303
                assert (await client.post(f"/avisos/{manual_nid}/confirmar", data=cform, headers=HEADERS, follow_redirects=False)).status_code == 409

            # Wait for 2 dispatch cycles so worker claims manual AND proves it still skips auto
            start_cycles = cycles
            while cycles < start_cycles + 2:
                cycle_event.clear()
                await asyncio.wait_for(cycle_event.wait(), timeout=2)

    asyncio.run(run_lifespan_case())
    assert len(sent) == 1
    att_name, att_bytes, to_hdr, subj_hdr, body_txt = _extract_attachment(sent[0]["payload"])
    assert to_hdr == EDITED_RECIPIENT
    assert subj_hdr == "Lifespan manual"
    assert "Enviado por worker manual." in body_txt
    assert att_name == "CV_Life.pdf"
    assert att_bytes == manual_pdf
    with store.connect() as conn:
        assert conn.execute("SELECT status FROM cit_outbox WHERE notice_id=?", (manual_nid,)).fetchone()[0] == "aceptado"
        assert conn.execute("SELECT status FROM cit_outbox WHERE notice_id=?", (auto_nid,)).fetchone()[0] == "pendiente"
        assert conn.execute("SELECT COUNT(*) FROM cit_attempts WHERE notice_id=?", (manual_nid,)).fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM cit_attempts WHERE notice_id=?", (auto_nid,)).fetchone()[0] == 0

    # 5) Plain start_workers=False, manual_dispatch=False never dispatches even pending manual rows
    store2, tracking_db2, cv_store2, _excluded2, sent2 = _make_env(tmp_path / "nowork", monkeypatch)
    nid2 = _seed_notice(store2, post_id="p-nowork")
    store2.save_draft(
        nid2,
        Draft(RECIPIENT, f"Persona Demo <{SENDER}>", "CV_Barista", "No worker", "Queda pendiente", "CV.pdf", b"%PDF-1.7\n%nw\n", "<nw@example.com>", "nw-key"),
    )
    tok2 = store2.preview(nid2)["token"]
    store2.confirm(nid2, tok2)

    async def forbid_dispatch(*_args, **_kwargs):
        raise AssertionError("dispatch_forever must never start when manual_dispatch=False")

    monkeypatch.setattr(cit_web, "dispatch_forever", forbid_dispatch)

    async def run_no_workers():
        app2 = cit_web.create_app(
            store2, frozenset(), port=PORT,
            start_workers=False, manual_dispatch=False,
            tracking_db=tracking_db2, cv_store_path=cv_store2,
            cv_local_catalog=_empty_catalog(tmp_path / "nowork"),
        )
        async with app2.router.lifespan_context(app2):
            await real_sleep(0.02)

    asyncio.run(run_no_workers())
    assert not sent2
    with store2.connect() as conn:
        assert conn.execute("SELECT status FROM cit_outbox WHERE notice_id=?", (nid2,)).fetchone()[0] == "pendiente"
        assert conn.execute("SELECT COUNT(*) FROM cit_attempts").fetchone()[0] == 0


def test_preparar_blocks_missing_explicit_or_saved_managed_cv(tmp_path, monkeypatch):
    store, tracking_db, cv_store, _excluded, _sent = _make_env(tmp_path, monkeypatch)
    _pm, _pm_ref = _make_profile_manager(cv_store)
    nid = _seed_notice(store)
    tid = _target_id_for(store, tracking_db, nid)

    async def fake_compile(*_args, **_kwargs):
        return b"%PDF-1.7\n%demo\n"

    monkeypatch.setattr(application, "compilar_cv_dinamico", fake_compile)
    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", fake_compile)

    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False,
        tracking_db=tracking_db, cv_store_path=cv_store,
        cv_local_catalog=_empty_catalog(tmp_path),
    )
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        # 1) Explicit missing pm-* ref blocks preview submit in CIT email mode
        explicit = client.get(
            "/preparar",
            params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": "pm-inexistente"},
        )
        assert explicit.status_code == 200
        assert "ya no está disponible" in explicit.text.lower()
        assert _forms(explicit.text, f"/avisos/{nid}/preparar")[0]["disabled_submit"]

        # 2) Saved draft referencing missing pm-* ref also blocks preview submit
        store.save_draft(
            nid,
            Draft(
                RECIPIENT, f"Persona Demo <{SENDER}>", "CV_Barista",
                "Guardado", "Cuerpo", "CV.pdf", b"%PDF-1.7\n%old\n", "<old@example.com>", "old-k", "pm-borrado",
            ),
        )
        saved_page = client.get(
            "/preparar",
            params={"target_id": tid, "notice_id": str(nid), "channel": "Correo"},
        )
        assert saved_page.status_code == 200
        assert "ya no está disponible" in saved_page.text.lower()
        assert _forms(saved_page.text, f"/avisos/{nid}/preparar")[0]["disabled_submit"]

        # 3) Local-only mode (no notice_id) preserves fallback behavior cleanly
        local_only = client.get("/preparar", params={"profile": "pm-inexistente"})
        assert local_only.status_code == 200
        assert "se muestra el cv predeterminado" in local_only.text.lower()


def _minimal_pdf(pages: int) -> bytes:
    """Build a valid minimal PDF with the requested page count (for pdfinfo tests)."""
    objs: list[bytes] = []
    kids = " ".join(f"{3 + i} 0 R" for i in range(pages))
    objs.append(b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n")
    objs.append(f"2 0 obj\n<< /Type /Pages /Kids [{kids}] /Count {pages} >>\nendobj\n".encode("ascii"))
    for i in range(pages):
        objs.append(
            f"{3 + i} 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] >>\nendobj\n".encode("ascii")
        )
    buf = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for obj in objs:
        offsets.append(len(buf))
        buf.extend(obj)
    xref = len(buf)
    buf.extend(f"xref\n0 {len(offsets)}\n".encode("ascii"))
    buf.extend(b"0000000000 65535 f \n")
    for off in offsets[1:]:
        buf.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    buf.extend(f"trailer\n<< /Size {len(offsets)} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode("ascii"))
    return bytes(buf)


def test_pdf_viewer_shows_readable_name_and_page_count_across_three_views(tmp_path, monkeypatch):
    from jobbot.cv.importer import pdf_page_count

    two_page_pdf = _minimal_pdf(2)
    invalid_pdf = b"%PDF-1.7\n%not-a-valid-pdf\n"
    assert pdf_page_count(two_page_pdf) == 2
    assert pdf_page_count(invalid_pdf) is None

    store, tracking_db, cv_store, _excluded, _sent = _make_env(tmp_path, monkeypatch)
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    orig_dir = tmp_path / "originals"
    orig_dir.mkdir()
    valid_file = orig_dir / "CV_Dos_Paginas.pdf"
    valid_file.write_bytes(two_page_pdf)
    bad_file = orig_dir / "CV_Sin_Conteo.pdf"
    bad_file.write_bytes(invalid_pdf)

    inv_dir = tmp_path / "state" / "jobbot" / "cv-catalog"
    inv_dir.mkdir(parents=True)
    os.chmod(inv_dir, 0o700)
    catalog = LocalCatalog(checkout, inv_dir / "catalog.json")
    catalog.register_originals([valid_file, bad_file])
    opts = catalog.options()
    refs = list(opts.keys())
    valid_ref, bad_ref = refs[0], refs[1]
    valid_name = opts[valid_ref]["name"]

    nid = _seed_notice(store, post_id="p-meta", text=f"Buscamos Barista\nEnviar CV a {RECIPIENT}\nAsunto: META-1")
    tid = _target_id_for(store, tracking_db, nid)

    monkeypatch.setattr(cit_web, "dispatch_forever", _idle_dispatch)
    real_local_pdf = catalog.pdf
    real_page_count = cit_web.pdf_page_count

    def _assert_off_loop(fn):
        def wrapped(*args, **kwargs):
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                pass
            else:
                raise AssertionError(f"{fn.__name__} must run outside the event loop")
            return fn(*args, **kwargs)
        return wrapped

    monkeypatch.setattr(catalog, "pdf", _assert_off_loop(real_local_pdf))
    monkeypatch.setattr(cit_web, "pdf_page_count", _assert_off_loop(real_page_count))
    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=catalog,
    )

    # Non-loopback stays blocked for originals and never leaks name/page count/iframe
    with TestClient(app, base_url=ORIGIN) as remote_client:
        assert remote_client.get(f"/curriculums/{valid_ref}/pdf").status_code == 403
        for path, params in (
            ("/curriculums", {"preview": valid_ref}),
            ("/preparar", {"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": valid_ref}),
        ):
            res = remote_client.get(path, params=params)
            assert res.status_code == 200
            assert "data-pdf-restricted" in res.text
            assert "<iframe" not in res.text
            assert "data-pdf-pages" not in res.text

    # Loopback shows readable name and real page count in Mis CV, Preparar and SMTP review
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as local_client:
        mis_cv = local_client.get("/curriculums", params={"preview": valid_ref})
        assert mis_cv.status_code == 200
        assert f'data-pdf-name>{valid_name}</span>' in mis_cv.text
        assert 'data-pdf-pages="2">2 páginas</span>' in mis_cv.text

        prep = local_client.get(
            "/preparar",
            params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": valid_ref},
        )
        assert prep.status_code == 200
        assert f'data-pdf-name>{valid_name}</span>' in prep.text
        assert 'data-pdf-pages="2">2 páginas</span>' in prep.text
        assert local_client.get(f"/curriculums/{valid_ref}/pdf").content == two_page_pdf

        form = _fields(_forms(prep.text, f"/avisos/{nid}/preparar")[0])
        form.update(recipient=RECIPIENT, subject="Asunto META", body="Cuerpo META", filename="CV_Meta.pdf")
        post = local_client.post(f"/avisos/{nid}/preparar", data=form, headers=HEADERS, follow_redirects=False)
        assert post.status_code == 303
        preview_url = post.headers["location"]

        review = local_client.get(preview_url)
        assert review.status_code == 200
        assert f'data-pdf-name>{valid_name}</span>' in review.text
        assert 'data-pdf-pages="2">2 páginas</span>' in review.text
        assert local_client.get(f"{preview_url}/cv").content == two_page_pdf

        # Undeterminable PDF never invents a page count
        bad_cv = local_client.get("/curriculums", params={"preview": bad_ref})
        assert bad_cv.status_code == 200
        assert 'data-pdf-pages="unknown"' in bad_cv.text
        assert "Páginas: —" in bad_cv.text
        bad_prep = local_client.get(
            "/preparar",
            params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": bad_ref},
        )
        assert bad_prep.status_code == 200
        assert 'data-pdf-pages="unknown"' in bad_prep.text
        assert "Páginas: —" in bad_prep.text

        # Managed CV draft in SMTP review counts draft["pdf"] bytes directly
        _pm, pm_ref = _make_profile_manager(cv_store)

        async def compile_two_pages(*_args, **_kwargs):
            return two_page_pdf

        monkeypatch.setattr(application, "compilar_cv_dinamico", compile_two_pages)
        monkeypatch.setattr(cit_web, "compilar_cv_dinamico", compile_two_pages)
        m_prep = local_client.get(
            "/preparar",
            params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": pm_ref},
        )
        assert m_prep.status_code == 200
        m_form = _fields(_forms(m_prep.text, f"/avisos/{nid}/preparar")[0])
        m_form.update(recipient=RECIPIENT, subject="Asunto MANAGED", body="Cuerpo MANAGED", filename="CV_Managed.pdf")
        m_post = local_client.post(f"/avisos/{nid}/preparar", data=m_form, headers=HEADERS, follow_redirects=False)
        assert m_post.status_code == 303
        m_review = local_client.get(m_post.headers["location"])
        assert m_review.status_code == 200
        assert 'data-pdf-pages="2">2 páginas</span>' in m_review.text
        assert local_client.get(f"{m_post.headers['location']}/cv").content == two_page_pdf


def test_typst_dynamic_preview_single_compile_pages_and_smtp_profile_version(tmp_path, monkeypatch):
    import html as _html
    import subprocess
    from jobbot.cv.builder import CVCompilationError

    # Produce real 2-page and 1-page PDFs with Typst so pdfinfo validates genuine output.
    typ2_src = tmp_path / "two_pages.typ"
    typ2_out = tmp_path / "two_pages.pdf"
    typ2_src.write_text("= CV Sintetico Pagina 1\n#pagebreak()\n= CV Sintetico Pagina 2\n", encoding="utf-8")
    subprocess.run(["typst", "compile", str(typ2_src), str(typ2_out)], check=True)
    two_page_pdf = typ2_out.read_bytes()

    typ1_src = tmp_path / "one_page.typ"
    typ1_out = tmp_path / "one_page.pdf"
    typ1_src.write_text("= CV Sintetico Unica Pagina\n", encoding="utf-8")
    subprocess.run(["typst", "compile", str(typ1_src), str(typ1_out)], check=True)
    one_page_pdf = typ1_out.read_bytes()
    assert one_page_pdf != two_page_pdf

    store, tracking_db, cv_store, _excluded, _sent = _make_env(tmp_path, monkeypatch)
    pm, pm_ref = _make_profile_manager(cv_store)
    pm_id = pm_ref[3:]

    # Decouple profile version from store_version: create an unrelated profile and rename it,
    # then rename our target profile once so profile.version == 2 while store_version > 2.
    other = pm.create_profile(
        "Otro perfil", {"code": "CV_Barista", "title": "Otro"},
        expected_version=pm.snapshot()["version"],
    )
    pm.rename_profile(other["id"], "Otro perfil v2", expected_version=pm.snapshot()["version"])
    pm.rename_profile(pm_id, "Barista Editado", expected_version=pm.snapshot()["version"])
    target_rec = pm.get_profile(pm_id)
    store_ver = pm.snapshot()["version"]
    assert target_rec["version"] == 2
    assert store_ver > target_rec["version"]

    nid = _seed_notice(store, post_id="p-typst", text=f"Buscamos Barista\nEnviar CV a {RECIPIENT}\nAsunto: TYP-1")
    tid = _target_id_for(store, tracking_db, nid)

    calls = 0
    current_pdf = two_page_pdf
    clock = [1000.0]
    monkeypatch.setattr(cit_web.time, "monotonic", lambda: clock[0])

    async def tracked_compile(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        return current_pdf

    real_page_count = cit_web.pdf_page_count

    def off_loop_page_count(data: bytes):
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise AssertionError("pdf_page_count must run outside the event loop")
        return real_page_count(data)

    monkeypatch.setattr(cit_web, "pdf_page_count", off_loop_page_count)
    monkeypatch.setattr(application, "compilar_cv_dinamico", tracked_compile)
    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", tracked_compile)
    monkeypatch.setattr(cit_web, "dispatch_forever", _idle_dispatch)

    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=_empty_catalog(tmp_path),
    )

    def _iframe_src(text: str) -> str:
        m = re.search(r'<iframe[^>]+class="pdf-frame"[^>]+src="([^"]+)"', text)
        assert m, "Expected pdf-frame iframe src"
        return _html.unescape(m.group(1))

    # Non-loopback must not compile or expose private managed CV metadata
    with TestClient(app, base_url=ORIGIN) as remote_client:
        for path, params in (
            ("/curriculums", {"preview": pm_ref}),
            ("/preparar", {"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": pm_ref}),
        ):
            r = remote_client.get(path, params=params)
            assert r.status_code == 200
            assert "data-pdf-restricted" in r.text
            assert "<iframe" not in r.text
            assert "data-pdf-pages" not in r.text
        assert calls == 0

    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        # 1) Mis CV (managed): single compile, exact page count, iframe + download reuse exact bytes
        calls = 0
        mis_cv = client.get("/curriculums", params={"preview": pm_ref})
        assert mis_cv.status_code == 200
        assert calls == 1
        assert "data-pdf-name>Barista Editado</span>" in mis_cv.text
        assert 'data-pdf-pages="2">2 páginas</span>' in mis_cv.text
        assert ">v2</span>" in mis_cv.text
        src_cv = _iframe_src(mis_cv.text)
        assert "?vista=" in src_cv
        assert client.get(src_cv).content == two_page_pdf
        assert client.get(src_cv + "&descargar=true").content == two_page_pdf
        assert calls == 1

        # 2) Preparar (managed): single compile, exact page count, iframe reuses exact bytes
        calls = 0
        prep = client.get(
            "/preparar",
            params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": pm_ref},
        )
        assert prep.status_code == 200
        assert calls == 1
        assert "data-pdf-name>Barista Editado</span>" in prep.text
        assert 'data-pdf-pages="2">2 páginas</span>' in prep.text
        assert ">v2</span>" in prep.text
        src_prep = _iframe_src(prep.text)
        assert "vista=" in src_prep
        assert client.get(src_prep).content == two_page_pdf
        assert calls == 1

        # 3) Demo / catalog profile in Mis CV and Preparar: single compile each + page count
        calls = 0
        demo_cv = client.get("/curriculums", params={"preview": "CV_Barista"})
        assert demo_cv.status_code == 200
        assert calls == 1
        assert 'data-pdf-pages="2">2 páginas</span>' in demo_cv.text
        src_demo_cv = _iframe_src(demo_cv.text)
        assert client.get(src_demo_cv).content == two_page_pdf
        assert calls == 1

        calls = 0
        demo_prep = client.get("/preparar", params={"profile": "CV_Barista"})
        assert demo_prep.status_code == 200
        assert calls == 1
        assert 'data-pdf-pages="2">2 páginas</span>' in demo_prep.text
        src_demo_prep = _iframe_src(demo_prep.text)
        assert client.get(src_demo_prep).content == two_page_pdf
        assert calls == 1

        # 4) SMTP review shows real profile version (v2), NOT store_version
        form = _fields(_forms(prep.text, f"/avisos/{nid}/preparar")[0])
        form.update(recipient=RECIPIENT, subject="Asunto TYP", body="Cuerpo TYP", filename="CV_Typst.pdf")
        post = client.post(f"/avisos/{nid}/preparar", data=form, headers=HEADERS, follow_redirects=False)
        assert post.status_code == 303
        preview_url = post.headers["location"]
        return_path = "/buscar?q=barista#opp-prueba"
        review = client.get(preview_url, params={"return_to": return_path})
        assert review.status_code == 200
        assert parse_qs(urlsplit(review.context["edit_url"]).query)["return_to"] == [return_path]
        assert 'data-pdf-pages="2">2 páginas</span>' in review.text
        assert ">v2</span>" in review.text
        assert f">v{store_ver}</span>" not in review.text
        assert client.get(f"{preview_url}/cv").content == two_page_pdf

        # 5) Edit profile so output changes from 2 pages to 1 page:
        #    old vista MUST reject with 409 (never substitute 1-page PDF under 2-page bar);
        #    direct URL without vista compiles current 1-page PDF;
        #    reopening Preparar produces a fresh vista showing 1 página.
        current_pdf = one_page_pdf
        pm.rename_profile(pm_id, "Barista Editado v3", expected_version=pm.snapshot()["version"])
        stale_review = client.get(preview_url, params={"return_to": return_path})
        assert stale_review.status_code == 409
        assert parse_qs(urlsplit(stale_review.context["notice_url"]).query)["return_to"] == [return_path]
        assert "Vista previa no disponible" in stale_review.text
        assert "Volver al aviso" in stale_review.text
        assert "Confirmar envío" not in stale_review.text
        assert client.get(f"{preview_url}/cv").status_code == 409
        stale_edit = client.get(src_prep)
        assert stale_edit.status_code == 409
        assert "venció o el CV cambió" in stale_edit.text
        assert one_page_pdf not in stale_edit.content

        calls = 0
        direct = client.get(f"/curriculums/{pm_ref}/pdf")
        assert direct.status_code == 200
        assert direct.content == one_page_pdf
        assert calls == 1

        calls = 0
        fresh_prep = client.get(
            "/preparar",
            params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": pm_ref},
        )
        assert fresh_prep.status_code == 200
        assert calls == 1
        assert 'data-pdf-pages="1">1 página</span>' in fresh_prep.text
        assert ">v3</span>" in fresh_prep.text
        src_fresh = _iframe_src(fresh_prep.text)
        assert client.get(src_fresh).content == one_page_pdf
        assert calls == 1

        # 6) TTL expiration without sleeping: old vista returns 409; reopening recovers without restart
        clock[0] += 61.0
        expired = client.get(src_fresh)
        assert expired.status_code == 409
        assert "venció o el CV cambió" in expired.text
        assert client.get(f"/curriculums/{pm_ref}/pdf").content == one_page_pdf
        recovered = client.get("/curriculums", params={"preview": pm_ref})
        assert recovered.status_code == 200
        assert 'data-pdf-pages="1">1 página</span>' in recovered.text
        src_recovered = _iframe_src(recovered.text)
        assert client.get(src_recovered).content == one_page_pdf

        # 7) Cache eviction (>8 entries): evicted vista returns 409 (no substitution)
        for idx in range(9):
            client.get("/preparar", params={"profile": "CV_Barista", "employer": f"Empresa {idx}"})
        evicted = client.get(src_recovered)
        assert evicted.status_code == 409
        assert "venció o el CV cambió" in evicted.text

        # 8) Oversized PDF (>10 MiB cache limit) does NOT publish a page count tied to unretained bytes
        current_pdf = two_page_pdf + b" " * (10 * 1024 * 1024)
        oversized = client.get("/curriculums", params={"preview": pm_ref})
        assert oversized.status_code == 200
        assert "vista=" not in _iframe_src(oversized.text)
        assert 'data-pdf-pages="unknown"' in oversized.text
        assert "Páginas: —" in oversized.text

        # 9) Real compilation error keeps unknown page count without inventing a value
        async def fail_compile(*_args, **_kwargs):
            raise CVCompilationError("Fallo simulado de Typst")

        monkeypatch.setattr(cit_web, "compilar_cv_dinamico", fail_compile)
        err_cv = client.get("/curriculums", params={"preview": pm_ref})
        assert err_cv.status_code == 200
        assert 'data-pdf-pages="unknown"' in err_cv.text
        assert "Páginas: —" in err_cv.text
        err_prep = client.get(
            "/preparar",
            params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": pm_ref},
        )
        assert err_prep.status_code == 200
        assert 'data-pdf-pages="unknown"' in err_prep.text
        assert "Páginas: —" in err_prep.text


def test_local_linked_pdf_preview_rejects_replacement_and_expiry(tmp_path, monkeypatch):
    import html as _html

    two_page_pdf = _minimal_pdf(2)
    one_page_pdf = _minimal_pdf(1)
    assert two_page_pdf != one_page_pdf

    store, tracking_db, cv_store, _excluded, _sent = _make_env(tmp_path, monkeypatch)
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    (checkout / "cv_pair.typ").write_text("// typ sintético", encoding="utf-8")
    paired_file = checkout / "cv_pair.pdf"
    paired_file.write_bytes(two_page_pdf)

    orig_dir = tmp_path / "originals"
    orig_dir.mkdir()
    orig_file = orig_dir / "CV_Original_Remplazo.pdf"
    orig_file.write_bytes(two_page_pdf)

    inv_dir = tmp_path / "state" / "jobbot" / "cv-catalog"
    inv_dir.mkdir(parents=True)
    os.chmod(inv_dir, 0o700)
    catalog = LocalCatalog(checkout, inv_dir / "catalog.json")
    catalog.refresh()
    catalog.register_originals([orig_file])
    opts = catalog.options()
    paired_ref = next(ref for ref, item in opts.items() if not item.get("standalone"))
    orig_ref = next(ref for ref, item in opts.items() if item.get("standalone"))

    nid = _seed_notice(store, post_id="p-loc-swap", text=f"Buscamos Barista\nEnviar CV a {RECIPIENT}\nAsunto: SWAP-1")
    tid = _target_id_for(store, tracking_db, nid)

    clock = [2000.0]
    monkeypatch.setattr(cit_web.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(cit_web, "dispatch_forever", _idle_dispatch)

    real_local_pdf = catalog.pdf
    real_page_count = cit_web.pdf_page_count

    def _assert_off_loop(fn):
        def wrapped(*args, **kwargs):
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                pass
            else:
                raise AssertionError(f"{fn.__name__} must run outside the event loop")
            return fn(*args, **kwargs)
        return wrapped

    monkeypatch.setattr(catalog, "pdf", _assert_off_loop(real_local_pdf))
    monkeypatch.setattr(cit_web, "pdf_page_count", _assert_off_loop(real_page_count))

    app = cit_web.create_app(
        store, frozenset(), port=PORT, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=catalog,
    )

    def _iframe_src(text: str) -> str:
        m = re.search(r'<iframe[^>]+class="pdf-frame"[^>]+src="([^"]+)"', text)
        assert m, "Expected pdf-frame iframe src"
        return _html.unescape(m.group(1))

    for ref, target_file in ((orig_ref, orig_file), (paired_ref, paired_file)):
        target_file.write_bytes(two_page_pdf)
        with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as local_client:
            # 1) Mis CV & Preparar bind vista token to the 2-page PDF digest
            mis_cv = local_client.get("/curriculums", params={"preview": ref})
            assert mis_cv.status_code == 200
            assert 'data-pdf-pages="2">2 páginas</span>' in mis_cv.text
            src_cv = _iframe_src(mis_cv.text)
            assert "vista=" in src_cv
            assert local_client.get(src_cv).content == two_page_pdf
            assert local_client.get(src_cv + "&descargar=true").content == two_page_pdf

            prep = local_client.get(
                "/preparar",
                params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": ref},
            )
            assert prep.status_code == 200
            assert 'data-pdf-pages="2">2 páginas</span>' in prep.text
            src_prep = _iframe_src(prep.text)
            assert "vista=" in src_prep
            assert local_client.get(src_prep).content == two_page_pdf
            assert local_client.get(src_prep + "&descargar=true").content == two_page_pdf

            # Non-loopback remains blocked even with a valid vista token
            with TestClient(app, base_url=ORIGIN) as remote_client:
                assert remote_client.get(src_cv).status_code == 403
                assert remote_client.get(src_prep).status_code == 403
                assert remote_client.get(f"/curriculums/{ref}/pdf").status_code == 403
                blocked_cv = remote_client.get("/curriculums", params={"preview": ref})
                assert "data-pdf-restricted" in blocked_cv.text and "<iframe" not in blocked_cv.text
                blocked_prep = remote_client.get(
                    "/preparar",
                    params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": ref},
                )
                assert "data-pdf-restricted" in blocked_prep.text and "<iframe" not in blocked_prep.text

            # 2) Replace file on disk (2 pages -> 1 page):
            #    old vista URLs (inline & download) MUST return 409, never serve 1-page replacement.
            target_file.write_bytes(one_page_pdf)
            for stale_url in (src_cv, src_cv + "&descargar=true", src_prep, src_prep + "&descargar=true"):
                resp = local_client.get(stale_url)
                assert resp.status_code == 409
                assert "venció o el CV cambió" in resp.text
                assert one_page_pdf not in resp.content

            # Direct access without vista serves the current 1-page PDF
            direct = local_client.get(f"/curriculums/{ref}/pdf")
            assert direct.status_code == 200
            assert direct.content == one_page_pdf

            # Reloading Mis CV and Preparar refreshes vista and reports 1 página
            mis_cv_new = local_client.get("/curriculums", params={"preview": ref})
            assert mis_cv_new.status_code == 200
            assert 'data-pdf-pages="1">1 página</span>' in mis_cv_new.text
            src_cv_new = _iframe_src(mis_cv_new.text)
            assert local_client.get(src_cv_new).content == one_page_pdf

            prep_new = local_client.get(
                "/preparar",
                params={"target_id": tid, "notice_id": str(nid), "channel": "Correo", "profile": ref},
            )
            assert prep_new.status_code == 200
            assert 'data-pdf-pages="1">1 página</span>' in prep_new.text
            src_prep_new = _iframe_src(prep_new.text)
            assert local_client.get(src_prep_new).content == one_page_pdf

            # 3) TTL expiration (no real sleep): old vista rejects with 409; direct URL still works
            clock[0] += 61.0
            for exp_url in (src_cv_new, src_cv_new + "&descargar=true", src_prep_new, src_prep_new + "&descargar=true"):
                resp = local_client.get(exp_url)
                assert resp.status_code == 409
                assert "venció o el CV cambió" in resp.text
            assert local_client.get(f"/curriculums/{ref}/pdf").content == one_page_pdf

            # Reload recovers cleanly without restart
            recovered = local_client.get("/curriculums", params={"preview": ref})
            assert 'data-pdf-pages="1">1 página</span>' in recovered.text
            src_rec = _iframe_src(recovered.text)
            assert local_client.get(src_rec).content == one_page_pdf

            # 4) Withdrawal / deletion keeps 404 "ausente" message on both vista and direct URL
            target_file.unlink()
            for missing_url in (src_rec, f"/curriculums/{ref}/pdf"):
                resp = local_client.get(missing_url)
                assert resp.status_code == 404
                assert "ausente" in resp.text.lower()
