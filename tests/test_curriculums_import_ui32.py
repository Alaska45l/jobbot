"""Synthetic end-to-end tests for Mis CV PDF/DOCX import UI integration (JobBot 3.2)."""

from __future__ import annotations

from html.parser import HTMLParser
import logging
from pathlib import Path
import shutil
import sqlite3
import subprocess

from fastapi.testclient import TestClient
import pytest

from jobbot.cit import web as cit_web
from jobbot.cit.store import Store
from jobbot.cv import importer
from jobbot.cv.local_catalog import LocalCatalog
from jobbot.cv.manager import ProfileManager
from tests.test_curriculums32 import ORIGIN, _field_dict, _forms, _post_form, _setup_env
from tests.test_cvimporter32 import docx, paragraph, pdf


class _TextareaParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self._active: str | None = None
        self._parts: list[str] = []
        self.textareas: dict[str, str] = {}

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "textarea":
            attr = {k: (v or "") for k, v in attrs}
            self._active = attr.get("id") or attr.get("name") or ""
            self._parts = []

    def handle_data(self, data: str) -> None:
        if self._active is not None:
            self._parts.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "textarea" and self._active is not None:
            self.textareas[self._active] = "".join(self._parts)
            self._active = None
            self._parts = []


def _get_textarea(html: str, key: str) -> str:
    parser = _TextareaParser()
    parser.feed(html)
    return parser.textareas[key]


def _upload(client: TestClient, csrf: str, filename: str, data: bytes, mime: str, *, origin: str = ORIGIN):
    return client.post(
        "/curriculums/importar",
        data={"csrf": csrf},
        files={"archivo": (filename, data, mime)},
        headers={"Origin": origin},
        follow_redirects=False,
    )


def _setup_with_local_and_shared(tmp_path: Path, monkeypatch):
    app_tuple = _setup_env(tmp_path, monkeypatch, with_cv_store=True)
    _, store, catalog_db, cv_store = app_tuple
    root = tmp_path / "checkout"
    root.mkdir()
    orig_pdf = b"%PDF-1.7\noriginal-linked-synthetic"
    (root / "linked.typ").write_text("synthetic typst")
    (root / "linked.pdf").write_bytes(orig_pdf)
    local_catalog = LocalCatalog(root, tmp_path / "inv" / "catalog.json")
    local_catalog.refresh()
    local_ref = next(iter(local_catalog.options()))

    pm = ProfileManager(cv_store)
    pm.set_shared_contact(
        {
            "nombre": "Contacto Compartido Demo",
            "ubicacion": "Mar del Plata",
            "email": "compartido@example.test",
            "telefono": "+54 223 111-1111",
            "portfolio": "compartido.example.test",
            "github": "",
        },
        expected_version=0,
    )
    pm.set_local_default(local_ref, expected_version=1)

    app = cit_web.create_app(
        store,
        frozenset(),
        port=8766,
        start_workers=False,
        tracking_db=catalog_db,
        cv_store_path=cv_store,
        cv_local_catalog=local_catalog,
    )
    return app, store, catalog_db, cv_store, local_catalog, local_ref, orig_pdf


def test_import_security_limits_csrf_origin_and_errors(tmp_path: Path, monkeypatch):
    app, store, _catalog_db, cv_store, _local_catalog, local_ref, _orig_pdf = _setup_with_local_and_shared(
        tmp_path, monkeypatch
    )

    def forbid_import(*_args, **_kwargs):
        raise AssertionError("import_cv must not run when request violates pre-processing limits")

    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        page = client.get("/curriculums")
        assert page.status_code == 200
        assert 'id="importar-cv"' in page.text
        assert 'id="catalogo-local"' in page.text
        import_form = _forms(page.text, "/curriculums/importar")[0]
        csrf = _field_dict(import_form)["csrf"][0]

        # Cross-origin rejected with 403
        bad_origin = _upload(client, csrf, "cv.docx", b"PK\x03\x04", "application/octet-stream", origin="https://evil.example")
        assert bad_origin.status_code == 403

        # Wrong CSRF token rejected with 403
        bad_csrf = _upload(client, "wrong-token", "cv.docx", b"PK\x03\x04", "application/octet-stream")
        assert bad_csrf.status_code == 403

        # Wrong Content-Type rejected with 415 and CSP nonce
        bad_ct = client.post(
            "/curriculums/importar",
            data={"csrf": csrf},
            headers={"Origin": ORIGIN},
        )
        assert bad_ct.status_code == 415
        assert "script-src 'nonce-" in bad_ct.headers["content-security-policy"]

        # Oversized Content-Length and oversized DOCX (>5 MiB) rejected BEFORE import_cv runs
        with monkeypatch.context() as mp:
            mp.setattr(cit_web, "import_cv", forbid_import)
            oversized_header = client.post(
                "/curriculums/importar",
                content=b"",
                headers={
                    "Origin": ORIGIN,
                    "Content-Type": "multipart/form-data; boundary=----TestBoundary",
                    "Content-Length": str(importer.MAX_PDF_BYTES + 1024 * 1024),
                },
            )
            assert oversized_header.status_code == 413
            assert "script-src 'nonce-" in oversized_header.headers["content-security-policy"]

            big_docx = _upload(
                client,
                csrf,
                "grande.docx",
                b"PK\x03\x04" + (b"x" * importer.MAX_DOCX_BYTES),
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            )
            assert big_docx.status_code == 413
            assert "5 MiB" in big_docx.text
            assert "script-src 'nonce-" in big_docx.headers["content-security-policy"]

            # Unsupported extension rejected before import_cv
            unsupported = _upload(client, csrf, "cv.odt", b"contenido", "application/vnd.oasis.opendocument.text")
            assert unsupported.status_code == 422
            assert "PDF" in unsupported.text and "DOCX" in unsupported.text

            # Mismatched extension and MIME rejected before import_cv
            mismatch = _upload(client, csrf, "cv.pdf", b"%PDF-1.4", "application/vnd.openxmlformats-officedocument.wordprocessingml.document")
            assert mismatch.status_code == 422

        # Filename never echoed; protected/empty document errors are static Spanish with nonce
        protected_docx = _upload(
            client,
            csrf,
            "secreto-nombre-personal.docx",
            b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1",
            "application/octet-stream",
        )
        assert protected_docx.status_code == 422
        assert "protegido" in protected_docx.text
        assert "secreto-nombre-personal" not in protected_docx.text
        assert "script-src 'nonce-" in protected_docx.headers["content-security-policy"]

        # Store remains unchanged
        snap = ProfileManager(cv_store).snapshot()
        assert snap["version"] == 2
        assert snap["default_id"] == local_ref
        assert snap["profiles"] == []

        # Zero CIT outbox or attempts
        with sqlite3.connect(store.path) as conn:
            assert conn.execute("SELECT COUNT(*) FROM cit_outbox").fetchone()[0] == 0
            assert conn.execute("SELECT COUNT(*) FROM cit_attempts").fetchone()[0] == 0


def test_import_docx_draft_escape_cancel_confirm_independent_and_prepare(tmp_path: Path, monkeypatch, caplog):
    if shutil.which("typst") is None:
        pytest.skip("typst CLI not available")
    app, store, _catalog_db, cv_store, local_catalog, local_ref, orig_pdf = _setup_with_local_and_shared(
        tmp_path, monkeypatch
    )
    caplog.set_level(logging.DEBUG)

    secret_name = "Nombre Privado Importado"
    secret_email = "independiente@example.test"
    upload_docx = docx(
        paragraph(f"Nombre: {secret_name}")
        + paragraph("Puesto: Analista QA")
        + paragraph(secret_email)
        + paragraph("GitHub: https://github.com/ejemplo-qa")
        + paragraph("Resumen: &lt;script&gt;alert(1)&lt;/script&gt; Perfil sintético.")
        + paragraph("Habilidades")
        + paragraph("pytest; SQL")
    )

    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        page = client.get("/curriculums")
        csrf = _field_dict(_forms(page.text, "/curriculums/importar")[0])["csrf"][0]

        # 1) Upload DOCX -> returns 200 draft WITHOUT persisting, logging or leaking in URL
        draft_resp = _upload(client, csrf, "archivo-sintetico.docx", upload_docx, "application/octet-stream")
        assert draft_resp.status_code == 200
        assert draft_resp.url.path == "/curriculums/importar"
        assert draft_resp.url.query == b""
        assert "script-src 'nonce-" in draft_resp.headers["content-security-policy"]
        assert "Borrador extraído de DOCX" in draft_resp.text
        assert "Revisá todas las sugerencias" in draft_resp.text
        assert "<script>alert(1)</script>" not in draft_resp.text
        assert "&lt;script&gt;alert(1)&lt;/script&gt;" in draft_resp.text
        assert "archivo-sintetico" not in draft_resp.text
        assert "Cancelar importación" in draft_resp.text
        assert secret_email not in caplog.text
        assert secret_name not in caplog.text

        raw_text = _get_textarea(draft_resp.text, "import-raw-text")
        assert secret_name in raw_text
        assert "<script>alert(1)</script>" in raw_text

        # Store still untouched after extraction
        pm = ProfileManager(cv_store)
        assert pm.snapshot()["profiles"] == []
        assert pm.snapshot()["contact"]["email"] == "compartido@example.test"
        assert pm.snapshot()["default_id"] == local_ref

        # 2) Cancel keeps everything untouched
        assert client.get("/curriculums").status_code == 200
        assert pm.snapshot()["profiles"] == []

        # 3) Review form requires explicit confirm_import and independent_contact
        draft_form = _field_dict(_forms(draft_resp.text, "/curriculums/crear")[0])
        assert draft_form["from_import"] == ["1"]
        assert draft_form["independent_contact"] == ["1"]
        assert draft_form["contact_nombre"] == [secret_name]
        assert draft_form["contact_email"] == [secret_email]
        # Scheme stripped to match bare link convention in profiles.py/builder.py
        assert draft_form["contact_github"] == ["github.com/ejemplo-qa"]
        assert draft_form["show_github"] == ["1"]

        # Without confirm_import -> 422, nothing saved, keeps from_import guard
        missing_confirm = dict(draft_form)
        missing_confirm["name"] = ["CV Importado Demo"]
        missing_confirm["summary"] = ["Perfil sintético revisado."]
        missing_confirm.pop("confirm_import", None)
        rej_confirm = _post_form(client, "/curriculums/crear", missing_confirm)
        assert rej_confirm.status_code == 422
        assert "Confirmá explícitamente" in rej_confirm.text
        assert 'name="from_import" value="1"' in rej_confirm.text
        assert pm.snapshot()["profiles"] == []

        # Unchecking independent_contact -> 422, shared contact untouched
        missing_indep = dict(missing_confirm)
        missing_indep["confirm_import"] = ["1"]
        missing_indep.pop("independent_contact", None)
        rej_indep = _post_form(client, "/curriculums/crear", missing_indep)
        assert rej_indep.status_code == 422
        assert "contacto independiente" in rej_indep.text.lower()
        assert pm.snapshot()["profiles"] == []

        # 4) Explicit confirmation saves new profile with independent contact
        confirmed = dict(missing_confirm)
        confirmed["confirm_import"] = ["1"]
        saved_resp = _post_form(client, "/curriculums/crear", confirmed)
        assert saved_resp.status_code == 303
        assert saved_resp.headers["location"] == "/curriculums?ok=creado"

        snap = pm.snapshot()
        assert snap["contact"]["email"] == "compartido@example.test"
        assert snap["default_id"] == local_ref
        assert len(snap["profiles"]) == 1
        rec = snap["profiles"][0]
        assert rec["name"] == "CV Importado Demo"
        assert rec["contact"]["email"] == secret_email
        assert rec["contact"]["github"] == "github.com/ejemplo-qa"
        pm_ref = f"pm-{rec['id']}"

        # 5) Local linked PDF remains default in /preparar without calling Typst
        with monkeypatch.context() as mp:
            async def forbid_compile(*_args, **_kwargs):
                raise AssertionError("linked PDF default must not compile")

            mp.setattr(cit_web, "compilar_cv_dinamico", forbid_compile)
            prep_default = client.get("/preparar")
            assert prep_default.status_code == 200
            assert f'value="{local_ref}" selected' in prep_default.text
            assert client.get(f"/curriculums/{local_ref}/pdf").content == orig_pdf

        # 6) Imported independent profile compiles real PDF via Typst and works in /preparar
        prep_imported = client.get(f"/preparar?profile={pm_ref}")
        assert prep_imported.status_code == 200
        assert f'value="{pm_ref}" selected' in prep_imported.text
        assert f'src="/curriculums/{pm_ref}/pdf?' in prep_imported.text

        pdf_resp = client.get(f"/curriculums/{pm_ref}/pdf")
        assert pdf_resp.status_code == 200
        assert pdf_resp.content.startswith(b"%PDF-")
        if shutil.which("pdftotext"):
            text = subprocess.check_output(["pdftotext", "-", "-"], input=pdf_resp.content).decode()
            assert secret_name in text
            assert secret_email in text
            assert "github.com/ejemplo-qa" in text
            assert "compartido@example.test" not in text
            assert "DEMOSTRACIÓN" not in text

        # Local catalog unchanged
        assert list(local_catalog.options()) == [local_ref]
        with sqlite3.connect(store.path) as conn:
            assert conn.execute("SELECT COUNT(*) FROM cit_outbox").fetchone()[0] == 0
            assert conn.execute("SELECT COUNT(*) FROM cit_attempts").fetchone()[0] == 0


def test_import_pdf_draft_flow_and_column_warning(tmp_path: Path, monkeypatch):
    if shutil.which("pdfinfo") is None or shutil.which("pdftotext") is None or shutil.which("prlimit") is None:
        pytest.skip("Poppler/prlimit not available")
    app, _store, _catalog_db, cv_store, _local_catalog, local_ref, _orig_pdf = _setup_with_local_and_shared(
        tmp_path, monkeypatch
    )
    upload_pdf = pdf(["Nombre: Persona PDF", "pdf-demo@example.test", "Puesto: Operaciones"])

    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        page = client.get("/curriculums")
        csrf = _field_dict(_forms(page.text, "/curriculums/importar")[0])["csrf"][0]
        resp = _upload(client, csrf, "cv-texto.pdf", upload_pdf, "application/pdf")
        assert resp.status_code == 200
        assert "Borrador extraído de PDF" in resp.text
        assert "columnas" in resp.text
        form = _field_dict(_forms(resp.text, "/curriculums/crear")[0])
        assert form["contact_nombre"] == ["Persona PDF"]
        assert form["contact_email"] == ["pdf-demo@example.test"]
        assert form["title"] == ["Operaciones"]
        form["name"] = ["CV PDF Importado"]
        form["confirm_import"] = ["1"]
        assert _post_form(client, "/curriculums/crear", form).status_code == 303

        snap = ProfileManager(cv_store).snapshot()
        assert snap["default_id"] == local_ref
        assert snap["contact"]["email"] == "compartido@example.test"
        assert snap["profiles"][0]["contact"]["email"] == "pdf-demo@example.test"
