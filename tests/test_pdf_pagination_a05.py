"""Regresiones A05: paginación PDF ante advertencia benigna de Poppler y errores genuinos."""

from __future__ import annotations

import asyncio
from pathlib import Path
import re
import subprocess

from fastapi.testclient import TestClient
import pytest

from jobbot.cit import store as cit_store
from jobbot.cit import web as cit_web
from jobbot.cv import importer
from jobbot.cv.local_catalog import LocalCatalog
from jobbot.cv.manager import ProfileManager


def _extract_csrf(html_text: str) -> str:
    match = re.search(r'name="csrf"\s+value="([^"]+)"', html_text)
    assert match, "No se encontró el token CSRF"
    return match.group(1)


def _fake_poppler_run(stdout: bytes, stderr: bytes, returncode: int):
    def fake_run(cmd, *, stdin, stdout_unused=None, stderr_unused=None, **kwargs):
        out_file = kwargs["stdout"]
        err_file = kwargs["stderr"]
        out_file.write(stdout)
        err_file.write(stderr)
        return subprocess.CompletedProcess(cmd, returncode=returncode)

    return fake_run


def test_pdf_page_count_allows_exact_benign_poppler_warning(monkeypatch):
    """Reproduce la advertencia exacta de Typst 0.14.2 + Poppler 25.03.0."""
    benign = b"Syntax Error: Suspects object is wrong type (boolean)\n"
    info = b"Title: CV\nEncrypted: no\nPages: 2\n"
    monkeypatch.setattr(importer.subprocess, "run", _fake_poppler_run(info, benign, 0))
    assert importer.pdf_page_count(b"%PDF-1.7\nminimal") == 2


def test_pdf_preview_page_allows_exact_benign_poppler_warning(monkeypatch):
    benign = b"Syntax Error: Suspects object is wrong type (boolean)\n"
    fake_png = b"\x89PNG\r\n\x1a\n" + b"synthetic-page-2"
    monkeypatch.setattr(importer.subprocess, "run", _fake_poppler_run(fake_png, benign, 0))
    assert importer.pdf_preview_page(b"%PDF-1.7\nminimal", 2) == fake_png


@pytest.mark.parametrize(
    "stderr,returncode,stdout",
    [
        (b"Syntax Error: Couldn't read xref table\n", 0, b"Encrypted: no\nPages: 2\n"),
        (
            b"Syntax Error: Suspects object is wrong type (boolean)\nSyntax Error: Bad stream\n",
            0,
            b"Encrypted: no\nPages: 2\n",
        ),
        (b"Syntax Error: Suspects object is wrong type (boolean)\n", 1, b"Encrypted: no\nPages: 2\n"),
        (b"Command Line Error: Incorrect password\n", 1, b""),
        (b"", 0, b"Encrypted: yes\nPages: 2\n"),
        (b"", 0, b"Encrypted: no\n"),
    ],
)
def test_pdf_page_count_still_rejects_genuine_errors_and_encrypted(monkeypatch, stderr, returncode, stdout):
    monkeypatch.setattr(importer.subprocess, "run", _fake_poppler_run(stdout, stderr, returncode))
    assert importer.pdf_page_count(b"%PDF-1.7\nminimal") is None


def test_import_cv_stays_strict_on_any_syntax_error(monkeypatch):
    """La validación de documentos importados no relaja la regla ante Syntax Error."""
    benign = b"Syntax Error: Suspects object is wrong type (boolean)\n"
    info = b"Encrypted: no\nPages: 1\n"
    monkeypatch.setattr(importer.subprocess, "run", _fake_poppler_run(info, benign, 0))
    with pytest.raises(importer.CVImportError, match="inválido"):
        importer.import_cv(b"%PDF-1.7\nminimal", kind="pdf")


def test_live_preview_navigates_page_2_with_benign_warning_and_1_2_1(tmp_path: Path, monkeypatch):
    """Valida 1 -> 2 -> 1 páginas y navegación real a /pagina/2 aun con el warning benigno."""
    real_run = importer.subprocess.run

    def run_with_benign_warning(cmd, **kwargs):
        result = real_run(cmd, **kwargs)
        if result.returncode == 0 and (
            "pdfinfo" in str(cmd[-2:]) or "pdftoppm" in str(cmd)
        ):
            kwargs["stderr"].write(b"Syntax Error: Suspects object is wrong type (boolean)\n")
        return result

    monkeypatch.setattr(importer.subprocess, "run", run_with_benign_warning)

    db = tmp_path / "cit.db"
    tracking_db = tmp_path / "tracking.db"
    cv_store = tmp_path / "cv" / "profiles.json"
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    catalog = LocalCatalog(checkout, tmp_path / "inv" / "catalog.json")
    catalog.refresh()

    mgr = ProfileManager(cv_store)
    mgr.set_shared_contact(
        {
            "nombre": "Persona Sintética A05",
            "ubicacion": "Mar del Plata",
            "email": "a05@example.test",
            "telefono": "+54 223 000-0000",
            "portfolio": "",
            "github": "",
        },
        expected_version=0,
    )
    created = mgr.create_profile(
        "CV A05",
        {"code": "CV_Barista", "title": "Recepcionista", "summary": "Resumen breve."},
        expected_version=1,
    )
    pid = created["id"]

    store = cit_store.Store(db)
    port = 8765
    app = cit_web.create_app(
        store, frozenset(), port=port, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=catalog,
    )
    origin = f"http://127.0.0.1:{port}"
    with TestClient(app, base_url=origin, client=("127.0.0.1", 50000)) as client:
        page = client.get(f"/curriculums?editar={pid}")
        csrf = _extract_csrf(page.text)

        def post_preview(summary: str, seq: int) -> dict:
            r = client.post(
                "/curriculums/preview",
                data={
                    "csrf": csrf,
                    "preview_seq": str(seq),
                    "profile_id": pid,
                    "name": "CV A05",
                    "code": "CV_Barista",
                    "title": "Recepcionista",
                    "summary": summary,
                    "sections_order": "experience,education,projects,skills,idiomas",
                    "sections": ["experience", "education"],
                },
                headers={"origin": origin},
            )
            assert r.status_code == 200
            return r.json()

        p1 = post_preview("Resumen breve.", 1)
        assert p1["ok"] is True and p1["pages"] == 1
        assert client.get(f"{p1['url']}/pagina/1").headers["content-type"] == "image/png"
        assert client.get(f"{p1['url']}/pagina/2").status_code == 404

        p2 = post_preview("Experiencia sintética.\n" * 55, 2)
        assert p2["ok"] is True and p2["pages"] == 2
        img1 = client.get(f"{p2['url']}/pagina/1")
        img2 = client.get(f"{p2['url']}/pagina/2")
        assert img1.status_code == 200 and img1.content.startswith(b"\x89PNG\r\n\x1a\n")
        assert img2.status_code == 200 and img2.content.startswith(b"\x89PNG\r\n\x1a\n")
        assert img1.content != img2.content

        p3 = post_preview("Resumen corto otra vez.", 3)
        assert p3["ok"] is True and p3["pages"] == 1
        assert client.get(f"{p3['url']}/pagina/2").status_code == 404

        # El control de secuencia invalida respuestas viejas antes de cargar la imagen.
        assert "loadedImageSeq" in page.text
        assert 'setStatus("Cargando página…", "loading"' in page.text
        assert 'setStatus("Actualizando…", "pending"' in page.text
        assert "payload.seq !== seq" in page.text


def test_real_damaged_pdf_returns_none_page_count():
    assert importer.pdf_page_count(b"%PDF-1.7\n1 0 obj\n<< /corrupt >>\n") is None


def test_saved_view_shows_unknown_pages_notice_when_count_unavailable(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(cit_web, "pdf_page_count", lambda _data: None)
    db = tmp_path / "cit.db"
    tracking_db = tmp_path / "tracking.db"
    cv_store = tmp_path / "cv" / "profiles.json"
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    catalog = LocalCatalog(checkout, tmp_path / "inv" / "catalog.json")
    catalog.refresh()

    mgr = ProfileManager(cv_store)
    mgr.set_shared_contact(
        {
            "nombre": "Persona Sintética A05",
            "ubicacion": "Mar del Plata",
            "email": "a05@example.test",
            "telefono": "+54 223 000-0000",
            "portfolio": "",
            "github": "",
        },
        expected_version=0,
    )
    created = mgr.create_profile(
        "CV A05 Guardado",
        {"code": "CV_Barista", "title": "Recepcionista", "summary": "Resumen."},
        expected_version=1,
    )
    ref = f"pm-{created['id']}"
    store = cit_store.Store(db)
    port = 8766
    app = cit_web.create_app(
        store, frozenset(), port=port, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=catalog,
    )
    with TestClient(app, base_url=f"http://127.0.0.1:{port}", client=("127.0.0.1", 50001)) as client:
        resp = client.get("/curriculums", params={"preview": ref})
        assert resp.status_code == 200
        assert 'data-pdf-pages="unknown"' in resp.text
        assert "No se pudo confirmar la cantidad de páginas" in resp.text
        assert "Abrir PDF ↗" in resp.text
