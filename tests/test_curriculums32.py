"""Synthetic end-to-end tests for Mis CV web integration (JobBot 3.2)."""

from __future__ import annotations

import asyncio
from html.parser import HTMLParser
import os
from pathlib import Path
import shutil
import sqlite3
import stat
from urllib.parse import urlencode

from fastapi.testclient import TestClient
import pytest

from jobbot.cit import web as cit_web
from jobbot.cit.application import MANUAL_PROFILE
from jobbot.cit.store import Store
from jobbot.cv import builder, manager
from jobbot.cv.manager import ProfileManager
from jobbot.db import tracking

ORIGIN = "http://127.0.0.1:8766"


class _FormParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.forms: list[dict] = []
        self._current: dict | None = None
        self._select_name: str | None = None
        self._select_option_value: str | None = None
        self._select_option_selected = False
        self._textarea_name: str | None = None
        self._textarea_parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr = {k: (v if v is not None else "") for k, v in attrs}
        if tag == "form":
            self._current = {
                "action": attr.get("action", ""),
                "method": attr.get("method", "get").lower(),
                "fields": [],
            }
        elif self._current is not None:
            if tag == "input":
                itype = attr.get("type", "text").lower()
                name = attr.get("name", "")
                if not name:
                    return
                if itype in ("checkbox", "radio"):
                    if "checked" in attr:
                        self._current["fields"].append((name, attr.get("value", "on")))
                else:
                    self._current["fields"].append((name, attr.get("value", "")))
            elif tag == "select":
                self._select_name = attr.get("name") or None
            elif tag == "option" and self._select_name:
                self._select_option_value = attr.get("value", "")
                self._select_option_selected = "selected" in attr
            elif tag == "textarea":
                self._textarea_name = attr.get("name") or None
                self._textarea_parts = []

    def handle_data(self, data: str) -> None:
        if self._textarea_name is not None:
            self._textarea_parts.append(data)
        if self._select_name and self._select_option_selected and self._select_option_value is not None:
            # Record value once on endtag; handle_data keeps parser happy.
            pass

    def handle_endtag(self, tag: str) -> None:
        if tag == "option" and self._select_name:
            if self._select_option_selected and self._current is not None:
                self._current["fields"].append((self._select_name, self._select_option_value or ""))
            self._select_option_value = None
            self._select_option_selected = False
        elif tag == "select":
            self._select_name = None
        elif tag == "textarea" and self._textarea_name is not None and self._current is not None:
            self._current["fields"].append((self._textarea_name, "".join(self._textarea_parts)))
            self._textarea_name = None
            self._textarea_parts = []
        elif tag == "form" and self._current is not None:
            self.forms.append(self._current)
            self._current = None


def _forms(html: str, action: str | None = None) -> list[dict]:
    parser = _FormParser()
    parser.feed(html)
    if action is None:
        return parser.forms
    return [f for f in parser.forms if f["action"] == action]


def _field_dict(form: dict) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for k, v in form["fields"]:
        out.setdefault(k, []).append(v)
    return out


def _post_form(client: TestClient, action: str, data: dict | list[tuple[str, str]]):
    return client.post(
        action,
        data=data,
        headers={"Origin": ORIGIN},
        follow_redirects=False,
    )


def _setup_env(tmp_path: Path, monkeypatch, *, with_cv_store: bool = True):
    cit_db = tmp_path / "cit.sqlite"
    catalog_db = tmp_path / "jobbot.sqlite"
    cv_store = tmp_path / "private-cv" / "profiles.json"
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.delenv("JOBBOT_CV_STORE_PATH", raising=False)
    monkeypatch.delenv("JOBBOT_CANDIDATE_FILE", raising=False)
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "")
    store = Store(cit_db)
    store.init()
    app = cit_web.create_app(
        store,
        frozenset(),
        port=8766,
        start_workers=False,
        tracking_db=catalog_db,
        cv_store_path=cv_store if with_cv_store else None,
    )
    return app, store, catalog_db, cv_store


def test_mis_cv_full_lifecycle_forms_restart_and_selection(tmp_path: Path, monkeypatch):
    app, store, catalog_db, cv_store = _setup_env(tmp_path, monkeypatch, with_cv_store=True)

    # Stub Typst compilation to keep this test fast while verifying exact render_data passed.
    seen_renders: list[dict] = []

    async def fake_compile(empresa, keywords, perfil_cv="CV_IT_QA", puesto_objetivo="", _parrafo="", *, priorizar_requisitos=False, render_data=None):
        seen_renders.append({
            "empresa": empresa,
            "perfil_cv": perfil_cv,
            "puesto_objetivo": puesto_objetivo,
            "render_data": render_data,
        })
        return b"%PDF-1.7-managed-synthetic"

    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", fake_compile)

    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        page = client.get("/curriculums")
        assert page.status_code == 200
        assert "Contacto compartido" in page.text
        assert not cv_store.exists()

        # 1) Save shared contact via real rendered form
        contact_form = _forms(page.text, "/curriculums/contacto")[0]
        contact_data = _field_dict(contact_form)
        contact_data.update({
            "nombre": ["Lucía Sintética"],
            "email": ["lucia@example.test"],
            "ubicacion": ["Mar del Plata, Argentina"],
            "telefono": ["+54 9 223 555-0101"],
            "portfolio": ["lucia.example.test"],
            "github": ["github.com/lucia-demo"],
        })
        resp = _post_form(client, "/curriculums/contacto", contact_data)
        assert resp.status_code == 303
        assert resp.headers["location"] == "/curriculums?ok=contacto"
        assert stat.S_IMODE(cv_store.parent.stat().st_mode) == 0o700
        assert stat.S_IMODE(cv_store.stat().st_mode) == 0o600

        # 2) Create managed CV via real rendered form
        page = client.get("/curriculums")
        assert "Lucía Sintética" in page.text
        create_form = _forms(page.text, "/curriculums/crear")[0]
        create_data = _field_dict(create_form)
        create_data.update({
            "name": ["CV Comercio MdP"],
            "code": ["CV_Caja_Reposicion"],
            "title": ["Cajera y repositora"],
            "accent": ["#234B72"],
            "summary": ["Perfil sintético orientado a atención y caja."],
            "experience_text": [
                "Almacén Costa | 2024-2025 | Mar del Plata\n"
                "- Atención al público\n"
                "- Control de stock y caja"
            ],
            "education_text": ["Secundario completo | 2020"],
            "projects_text": [
                "Inventario Local | 2025 | Planillas\n"
                "URL: https://inventario.example.test\n"
                "- Seguimiento diario"
            ],
            "skills_text": ["Caja\nReposición\nPOS"],
            "idiomas": ["Español nativo"],
            "emphasis_text": ["atención, caja"],
            "show_portfolio": ["1"],
            "food_handling": ["1"],
        })
        resp = _post_form(client, "/curriculums/crear", create_data)
        assert resp.status_code == 303
        assert resp.headers["location"] == "/curriculums?ok=creado"

        pm = ProfileManager(cv_store)
        created_id = pm.list_profiles()[0]["id"]
        created_ref = f"pm-{created_id}"

        # 3) Duplicate, edit, set default
        page = client.get("/curriculums")
        assert "CV Comercio MdP" in page.text
        dup_form = _forms(page.text, "/curriculums/duplicar")[0]
        resp = _post_form(client, "/curriculums/duplicar", _field_dict(dup_form))
        assert resp.status_code == 303
        assert resp.headers["location"] == "/curriculums?ok=duplicado"
        all_active = pm.list_profiles()
        assert len(all_active) == 2
        copy_id = next(r["id"] for r in all_active if r["id"] != created_id)

        # Edit the copy via rendered edit form
        edit_page = client.get(f"/curriculums?editar={copy_id}")
        assert edit_page.status_code == 200
        edit_form = _forms(edit_page.text, "/curriculums/editar")[0]
        edit_data = _field_dict(edit_form)
        assert edit_data["profile_id"] == [copy_id]
        assert "Almacén Costa | 2024-2025 | Mar del Plata" in edit_data["experience_text"][0]
        assert "URL: https://inventario.example.test" in edit_data["projects_text"][0]
        edit_data["name"] = ["CV Atención Editado"]
        edit_data["title"] = ["Atención al cliente"]
        edit_data["summary"] = ["Resumen actualizado."]
        resp = _post_form(client, "/curriculums/editar", edit_data)
        assert resp.status_code == 303
        assert resp.headers["location"] == "/curriculums?ok=editado"
        edited_rec = pm.get_profile(copy_id)
        assert edited_rec["name"] == "CV Atención Editado"
        assert edited_rec["profile"]["title"] == "Atención al cliente"
        assert edited_rec["profile"]["projects"][0]["url"] == "https://inventario.example.test"
        assert edited_rec["version"] == 2

        # Set default to the first CV
        page = client.get("/curriculums")
        default_forms = _forms(page.text, "/curriculums/predeterminado")
        first_default_form = next(f for f in default_forms if _field_dict(f)["profile_id"] == [created_id])
        resp = _post_form(client, "/curriculums/predeterminado", _field_dict(first_default_form))
        assert resp.status_code == 303
        assert resp.headers["location"] == "/curriculums?ok=predeterminado"
        assert pm.default_profile()["id"] == created_id

        # 4) Preview PDF inline & download using get_render_data()
        preview_page = client.get(f"/curriculums?preview={created_ref}")
        assert preview_page.status_code == 200
        assert f'src="/curriculums/{created_ref}/pdf?vista=' in preview_page.text
        assert "frame-src 'self'" in preview_page.headers["content-security-policy"]

        pdf_resp = client.get(f"/curriculums/{created_ref}/pdf?puesto=Cajera&empresa=Faro")
        assert pdf_resp.status_code == 200
        assert pdf_resp.headers["content-type"] == "application/pdf"
        assert "frame-ancestors 'self'" in pdf_resp.headers["content-security-policy"]
        assert pdf_resp.headers["content-disposition"].startswith("inline;")
        assert pdf_resp.content == b"%PDF-1.7-managed-synthetic"
        assert seen_renders[-1]["render_data"]["id"] == created_id
        assert seen_renders[-1]["render_data"]["contact"]["nombre"] == "Lucía Sintética"
        assert seen_renders[-1]["render_data"]["profile"].title == "Cajera y repositora"

        pdf_dl = client.get(f"/curriculums/{created_ref}/pdf?descargar=true")
        assert pdf_dl.status_code == 200
        assert pdf_dl.headers["content-disposition"].startswith("attachment;")
        assert "frame-ancestors 'none'" in pdf_dl.headers["content-security-policy"]

        # 5) Selection in /preparar: default -> explicit override -> saved tracking
        prep_default = client.get("/preparar?target_id=vac-demo-1&role=Cajera&employer=Faro%20Demo")
        assert prep_default.status_code == 200
        assert f'value="{created_ref}" selected' in prep_default.text
        assert f'src="/curriculums/{created_ref}/pdf?' in prep_default.text
        assert "Lucía Sintética" in prep_default.text
        assert "CV Comercio MdP" in prep_default.text

        # Explicit profile overrides default
        prep_explicit = client.get("/preparar?target_id=vac-demo-1&role=Barista&employer=Cafe&profile=CV_Barista")
        assert prep_explicit.status_code == 200
        assert 'value="CV_Barista" selected' in prep_explicit.text
        assert 'src="/curriculums/CV_Barista/pdf?' in prep_explicit.text

        # Save tracking using the default CV via /preparar form
        prep_track_form = _forms(prep_default.text, "/seguimiento")[0]
        prep_track_data = _field_dict(prep_track_form)
        assert prep_track_data["cv"] == [created_ref]
        resp = _post_form(client, "/seguimiento", prep_track_data)
        assert resp.status_code == 303

        # Alta manual in /seguimiento preselects default CV
        seg_page = client.get("/seguimiento")
        assert seg_page.status_code == 200
        assert f'value="{created_ref}" selected' in seg_page.text
        assert "CV Comercio MdP" in seg_page.text

        # Saved record with different CV (CV_Barista) overrides default in /preparar
        tracking.save_tracking(
            "vac-barista",
            {"operation_id": "op-barista", "kind": "vinculada", "employer": "Café Sur", "role": "Barista", "state": "guardada", "cv": "CV_Barista"},
            db_path=catalog_db,
        )
        prep_saved = client.get("/preparar?target_id=vac-barista")
        assert prep_saved.status_code == 200
        assert 'value="CV_Barista" selected' in prep_saved.text

        # Legacy alias and empty CV preserved in /seguimiento/detalle
        tracking.save_tracking(
            "vac-legacy",
            {"operation_id": "op-legacy", "kind": "vinculada", "employer": "Tech Demo", "role": "QA", "state": "guardada", "cv": "CV_Tech"},
            db_path=catalog_db,
        )
        tracking.save_tracking(
            "vac-empty-cv",
            {"operation_id": "op-empty", "kind": "vinculada", "employer": "Sin CV", "role": "Auxiliar", "state": "guardada", "cv": ""},
            db_path=catalog_db,
        )
        legacy_det = client.get("/seguimiento/detalle?target_id=vac-legacy")
        assert legacy_det.status_code == 200
        assert 'value="CV_Tech" selected' in legacy_det.text
        legacy_form = _forms(legacy_det.text, "/seguimiento")[0]
        legacy_data = _field_dict(legacy_form)
        legacy_data["notes"] = ["Nota preservando alias."]
        assert _post_form(client, "/seguimiento", legacy_data).status_code == 303
        legacy_rec = next(r for r in tracking.list_tracking(db_path=catalog_db) if r["target_id"] == "vac-legacy")
        assert legacy_rec["cv"] == "CV_Tech"
        assert legacy_rec["notes"] == "Nota preservando alias."

        # Record with empty CV stays empty (not overwritten by default)
        empty_det = client.get("/seguimiento/detalle?target_id=vac-empty-cv")
        assert empty_det.status_code == 200
        assert f'value="{created_ref}" selected' not in empty_det.text
        empty_form = _field_dict(_forms(empty_det.text, "/seguimiento")[0])
        assert empty_form.get("cv", [""]) == [""]

        # Legacy alias in /preparar resolves preview cleanly
        prep_legacy = client.get("/preparar?target_id=vac-legacy")
        assert prep_legacy.status_code == 200
        assert 'value="CV_IT_QA" selected' in prep_legacy.text

        # 6) Archive the default CV -> clears default, keeps history editable, blocks /pdf & new selection
        page = client.get("/curriculums")
        archive_forms = _forms(page.text, "/curriculums/archivar")
        arch_default_form = next(f for f in archive_forms if _field_dict(f)["profile_id"] == [created_id])
        resp = _post_form(client, "/curriculums/archivar", _field_dict(arch_default_form))
        assert resp.status_code == 303
        assert resp.headers["location"] == "/curriculums?ok=archivado"
        assert pm.default_profile() is None
        assert client.get(f"/curriculums/{created_ref}/pdf").status_code == 409

        # Existing record referencing archived CV stays editable without erasing cv
        det_archived = client.get("/seguimiento/detalle?target_id=vac-demo-1")
        assert det_archived.status_code == 200
        assert f"{created_ref}" in det_archived.text
        assert "(archivado)" in det_archived.text
        det_form = _forms(det_archived.text, "/seguimiento")[0]
        det_data = _field_dict(det_form)
        det_data["notes"] = ["Sigue en historial"]
        resp = _post_form(client, "/seguimiento", det_data)
        assert resp.status_code == 303
        saved_after = next(r for r in tracking.list_tracking(db_path=catalog_db) if r["target_id"] == "vac-demo-1")
        assert saved_after["cv"] == created_ref
        assert len(tracking.history("vac-demo-1", db_path=catalog_db)) == 2

        # /preparar shows archived warning instead of broken iframe
        prep_arch = client.get("/preparar?target_id=vac-demo-1")
        assert prep_arch.status_code == 200
        assert "archivado" in prep_arch.text.lower()
        assert "<iframe" not in prep_arch.text

        # New tracking record CANNOT select an archived CV
        seg_page = client.get("/seguimiento")
        new_form = _field_dict(_forms(seg_page.text, "/seguimiento")[0])
        new_form.update({"employer": ["Empresa Nueva"], "kind": ["espontanea"], "cv": [created_ref]})
        resp = _post_form(client, "/seguimiento", new_form)
        assert resp.status_code == 422
        assert "archivado" in resp.text.lower()

        # 7) Restore archived CV via HTML form
        page = client.get("/curriculums")
        restore_form = _forms(page.text, "/curriculums/restaurar")[0]
        assert _field_dict(restore_form)["profile_id"] == [created_id]
        resp = _post_form(client, "/curriculums/restaurar", _field_dict(restore_form))
        assert resp.status_code == 303
        assert resp.headers["location"] == "/curriculums?ok=restaurado"
        assert pm.get_profile(created_id)["archived"] is False

        # Restore does not silently restore default; set default again
        page = client.get("/curriculums")
        default_forms = _forms(page.text, "/curriculums/predeterminado")
        first_default_form = next(f for f in default_forms if _field_dict(f)["profile_id"] == [created_id])
        assert _post_form(client, "/curriculums/predeterminado", _field_dict(first_default_form)).status_code == 303

        # Zero CIT outbox or send attempts
        with sqlite3.connect(store.path) as conn:
            assert conn.execute("SELECT COUNT(*) FROM cit_outbox").fetchone()[0] == 0
            assert conn.execute("SELECT COUNT(*) FROM cit_attempts").fetchone()[0] == 0

    # 8) Simulate full server restart with fresh app + store + env var
    monkeypatch.setenv("JOBBOT_CV_STORE_PATH", str(cv_store))
    restarted_store = Store(store.path)
    restarted_app = cit_web.create_app(
        restarted_store,
        frozenset(),
        port=8766,
        start_workers=False,
        tracking_db=catalog_db,
    )
    with TestClient(restarted_app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        page = client.get("/curriculums")
        assert page.status_code == 200
        assert "Lucía Sintética" in page.text
        assert "CV Comercio MdP" in page.text
        assert "CV Atención Editado" in page.text
        assert "Predeterminado" in page.text
        prep = client.get("/preparar?role=Reposición&employer=Nuevo")
        assert prep.status_code == 200
        assert f'value="{created_ref}" selected' in prep.text
        pdf_after = client.get(f"/curriculums/{created_ref}/pdf")
        assert pdf_after.status_code == 200
        assert pdf_after.content == b"%PDF-1.7-managed-synthetic"


def test_mis_cv_conflicts_validation_and_permissions(tmp_path: Path, monkeypatch):
    app, _store, _catalog_db, cv_store = _setup_env(tmp_path, monkeypatch, with_cv_store=True)

    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        page = client.get("/curriculums")
        contact_form = _field_dict(_forms(page.text, "/curriculums/contacto")[0])

        # Invalid email -> 422 preserves input and sets CSP nonce properly
        bad = dict(contact_form, nombre=["Ana Demo"], email=["correo-invalido"])
        resp = _post_form(client, "/curriculums/contacto", bad)
        assert resp.status_code == 422
        assert "Ana Demo" in resp.text
        assert "script-src 'nonce-" in resp.headers["content-security-policy"]

        # Valid save bumps version to 1
        good = dict(contact_form, nombre=["Ana Demo"], email=["ana@example.test"])
        assert _post_form(client, "/curriculums/contacto", good).status_code == 303

        # Stale version 0 -> 409 conflict preserving draft
        stale = dict(contact_form, nombre=["Ana Stale"], email=["stale@example.test"])
        resp = _post_form(client, "/curriculums/contacto", stale)
        assert resp.status_code == 409
        assert "Conflicto de edición" in resp.text
        assert "Ana Stale" in resp.text

        # Invalid origin -> 403
        cross = client.post("/curriculums/contacto", data=good, headers={"Origin": "https://evil.example"})
        assert cross.status_code == 403

        # Public permissions on store file -> graceful error banner (no 500)
        cv_store.chmod(0o644)
        broken = client.get("/curriculums")
        assert broken.status_code == 200
        assert "No se pudo leer el almacenamiento privado de CV" in broken.text


def test_compatibility_without_cv_manager(tmp_path: Path, monkeypatch):
    app, _store, _catalog_db, cv_store = _setup_env(tmp_path, monkeypatch, with_cv_store=False)

    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        page = client.get("/curriculums")
        assert page.status_code == 200
        assert "Modo catálogo" in page.text
        assert "CV_Caja_Reposicion" in page.text
        assert not cv_store.exists()

        prep = client.get("/preparar?role=Caja&employer=Demo")
        assert prep.status_code == 200
        assert f'value="{MANUAL_PROFILE}" selected' in prep.text

        # Unknown managed ref returns 404 when no manager is configured
        assert client.get("/curriculums/pm-inexistente/pdf").status_code == 404

        # Saving tracking with a managed ref fails cleanly with 422
        seg = client.get("/seguimiento")
        seg_form = _field_dict(_forms(seg.text, "/seguimiento")[0])
        seg_form.update({"employer": ["Demo"], "kind": ["espontanea"], "cv": ["pm-inexistente"]})
        resp = _post_form(client, "/seguimiento", seg_form)
        assert resp.status_code == 422
        assert "inválido" in resp.text.lower()


def test_in_memory_validation_and_real_typst_pdf_from_render_data(tmp_path: Path, monkeypatch):
    if shutil.which("typst") is None:
        pytest.skip("typst CLI not available")

    store_path = tmp_path / "private" / "profiles.json"
    pm = ProfileManager(store_path)
    pm.set_shared_contact(
        {
            "nombre": "Valeria Sintética",
            "ubicacion": "Mar del Plata",
            "email": "valeria@example.test",
            "telefono": "223-555-9999",
            "portfolio": "valeria.example.test",
            "github": "",
        },
        expected_version=0,
    )
    created = pm.create_profile(
        "CV Real Typst",
        {
            "code": "CV_IT_QA",
            "title": "QA Tester Junior",
            "summary": "Pruebas funcionales y automatizadas sintéticas.",
            "accent": "#234B72",
            "experience": [{
                "name": "Lab Sintético",
                "period": "2025",
                "detail": "Remoto",
                "points": ["Ejecución de casos de prueba", "Reporte de incidencias"],
            }],
            "education": [{"name": "Tecnicatura Demo", "period": "2024"}],
            "skills": ["Playwright", "pytest", "SQL"],
            "idiomas": "Español",
            "projects": [],
            "sections": ["experience", "education", "skills", "idiomas"],
            "show_portfolio": True,
            "show_github": False,
            "show_photo": False,
            "food_handling": False,
            "emphasis": ["pytest"],
        },
        expected_version=1,
    )

    # Confirm get_render_data does not create any TemporaryDirectory on /tmp
    def forbid_tempdir(*_args, **_kwargs):
        raise AssertionError("TemporaryDirectory should not be used for in-memory validation")

    with monkeypatch.context() as mp:
        mp.setattr(manager.tempfile, "TemporaryDirectory", forbid_tempdir)
        render_data = pm.get_render_data(created["id"])

    pdf_bytes = asyncio.run(
        builder.compilar_cv_dinamico(
            "Empresa Demo",
            ["pytest"],
            puesto_objetivo="QA Tester Junior",
            priorizar_requisitos=True,
            render_data=render_data,
        )
    )
    assert pdf_bytes.startswith(b"%PDF-")
    assert len(pdf_bytes) > 1000

    # Verify content if pdftotext is installed (no demo watermark, real contact/title present).
    if shutil.which("pdftotext"):
        pdf_path = tmp_path / "rendered.pdf"
        pdf_path.write_bytes(pdf_bytes)
        import subprocess
        out = subprocess.check_output(["pdftotext", str(pdf_path), "-"], text=True)
        assert "Valeria Sintética" in out
        assert "QA Tester Junior" in out
        assert "DEMOSTRACIÓN" not in out
        assert "valeria@example.test" in out
        assert "valeria.example.test" in out


def test_local_typst_pdf_catalog_selection_and_import(tmp_path, monkeypatch):
    import json

    from jobbot.cv.local_catalog import LocalCatalog

    root = tmp_path / "checkout"
    (root / "sources").mkdir(parents=True)
    (root / "pdfs").mkdir()
    (root / "sources" / "private-label.typ").write_text("synthetic Typst")
    original = b"%PDF-1.7\nexisting synthetic document"
    stored_pdf = root / "pdfs" / "private-label.pdf"
    stored_pdf.write_bytes(original)
    (root / "sources" / "missing-pdf.typ").write_text("synthetic source")
    (tmp_path / "outside.pdf").write_bytes(original)
    (root / "sources" / "external.typ").write_text("synthetic source")
    (root / "sources" / "external.pdf").symlink_to(tmp_path / "outside.pdf")
    catalog = LocalCatalog(root, tmp_path / "inventory" / "catalog.json")

    # Opening either original during the scan is a regression.
    with monkeypatch.context() as mp:
        from jobbot.cv import local_catalog

        real_open = os.open

        def metadata_only(path, *args, **kwargs):
            assert not os.fspath(path).endswith((".typ", ".pdf"))
            return real_open(path, *args, **kwargs)

        mp.setattr(local_catalog.os, "open", metadata_only)
        counts = catalog.refresh()
        refs = list(catalog.options())
        assert catalog.refresh() == counts
        assert list(catalog.options()) == refs

    assert counts == dict(pairs=1, absent=1, inaccessible=1, ambiguous=0, inaccessible_directories=0)
    manifest = json.loads(catalog.inventory.read_bytes())
    assert stat.S_IMODE(catalog.inventory.stat().st_mode) == 0o600
    assert stat.S_IMODE(catalog.inventory.parent.stat().st_mode) == 0o700
    missing = next(ref for ref, pair in manifest["pairs"].items() if pair["typ"].endswith("missing-pdf.typ"))
    assert manifest["pairs"][missing]["pdf"] == "sources/missing-pdf.pdf"
    assert manifest["status"][missing] == {"typ": "available", "pdf": "absent"}
    ref = next(ref for ref, item in catalog.options().items() if item["available"])

    _, store, tracking_db, profile_store = _setup_env(tmp_path, monkeypatch)

    def app():
        return cit_web.create_app(
            Store(store.path), frozenset(), port=8766, start_workers=False,
            tracking_db=tracking_db, cv_store_path=profile_store, cv_local_catalog=catalog,
        )

    async def forbid_compile(*args, **kwargs):
        raise AssertionError("an existing PDF must never be compiled")

    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", forbid_compile)
    with TestClient(app(), base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        page = client.get("/curriculums")
        assert "PDF ausente" in page.text and "PDF inaccesible" in page.text
        assert "private-label" not in page.text
        assert str(root) not in page.text
        assert not profile_store.exists()
        select = _forms(page.text, "/curriculums/local-predeterminado")[0]
        assert _field_dict(select)["profile_id"] == [ref]
        assert _post_form(client, select["action"], _field_dict(select)).status_code == 303
        link = _forms(page.text, "/curriculums/vincular")[0]
        fields = {key: values[0] for key, values in _field_dict(link).items()}
        rejected = _post_form(client, link["action"], {**fields, "typ": "sources/external.typ", "pdf": "../outside.pdf"})
        assert rejected.status_code == 422
        assert "outside.pdf" not in rejected.text and "external.typ" not in rejected.text
        assert "script-src 'nonce-" in rejected.headers["content-security-policy"]
        (root / "sources" / "generic.typ").write_text("synthetic independent source")
        (root / "pdfs" / "other.pdf").write_bytes(b"%PDF-1.7\nother synthetic document")
        linked = _post_form(client, link["action"], {
            **fields, "typ": "sources/generic.typ", "pdf": "pdfs/other.pdf",
        })
        assert linked.status_code == 303
        assert "generic" not in linked.headers["location"]

    with TestClient(app(), base_url=ORIGIN, client=("127.0.0.1", 12345)) as restarted:
        prepared = restarted.get("/preparar", params={
            "target_id": "vac-local-sintetica", "role": "Puesto sintético", "employer": "Empresa sintética",
        })
        assert f'value="{ref}" selected' in prepared.text
        assert f"/curriculums/{ref}/pdf?" in prepared.text
        result = restarted.get(f"/curriculums/{ref}/pdf")
        assert result.content == original
        assert result.headers["content-disposition"] == 'inline; filename="cv-local.pdf"'
        assert "frame-ancestors 'self'" in result.headers["content-security-policy"]
        track = _forms(prepared.text, "/seguimiento")[0]
        assert _field_dict(track)["cv"] == [ref]
        assert _post_form(restarted, track["action"], _field_dict(track)).status_code == 303
        assert tracking.history("vac-local-sintetica", db_path=tracking_db)
        stored_pdf.rename(root / "pdfs" / "renamed.pdf")
        prepared = restarted.get("/preparar")
        assert f'value="{ref}" selected' in prepared.text
        assert "El PDF de este CV local está ausente" in prepared.text
        assert "<iframe" not in prepared.text
        assert restarted.get(f"/curriculums/{ref}/pdf").status_code == 404
        saved = restarted.get("/preparar", params={"target_id": "vac-local-sintetica"})
        assert f'value="{ref}" selected' in saved.text

        async def allow_catalog_only(*_args, **kwargs):
            assert kwargs.get("perfil_cv") == "CV_IT_QA"
            return b"%PDF-1.7\n%catalog-demo\n"

        with monkeypatch.context() as mp:
            mp.setattr(cit_web, "compilar_cv_dinamico", allow_catalog_only)
            assert restarted.get("/preparar", params={"profile": "CV_IT_QA"}).status_code == 200
        with sqlite3.connect(store.path) as db:
            for table in ("cit_outbox", "cit_attempts"):
                assert db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0

    assert (root / "sources" / "private-label.typ").read_text() == "synthetic Typst"
    assert (root / "pdfs" / "renamed.pdf").read_bytes() == original


def test_initial_catalog_and_csrf_refresh_keep_the_selected_pdf(tmp_path, monkeypatch):
    import json

    from jobbot.cv.local_catalog import LocalCatalog

    _, store, tracking_db, profile_store = _setup_env(tmp_path, monkeypatch)
    root = tmp_path / "checkout"
    root.mkdir()
    pdf = b"%PDF-1.7 synthetic existing"
    (root / "separate-source.typ").write_text("synthetic source")
    (root / "saved-document.pdf").write_bytes(pdf)
    catalog = LocalCatalog(root, tmp_path / "inventory" / "catalog.json")
    app = cit_web.create_app(
        store, frozenset(), port=8766, start_workers=False, tracking_db=tracking_db,
        cv_store_path=profile_store, cv_local_catalog=catalog,
    )
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        assert not catalog.inventory.exists()
        assert "CV local" in client.get("/preparar").text
        page = client.get("/curriculums")
        select = _forms(page.text, "/curriculums/local-predeterminado")[0]
        selection = _field_dict(select)
        ref = selection["profile_id"][0]
        assert _post_form(client, select["action"], selection).status_code == 303
        rejected = _post_form(client, select["action"], {**selection, "profile_id": "local-" + "0" * 24})
        assert rejected.status_code == 409
        assert "script-src 'nonce-" in rejected.headers["content-security-policy"]
        page = client.get("/curriculums")
        refresh = _forms(page.text, "/curriculums/actualizar-catalogo")[0]
        assert _post_form(client, refresh["action"], {"csrf": "invalid"}).status_code == 403
        link = _forms(page.text, "/curriculums/vincular")[0]
        assert _post_form(client, link["action"], {
            **_field_dict(link), "typ": "separate-source.typ", "pdf": "saved-document.pdf",
        }).status_code == 303
        (root / "late.typ").write_text("synthetic source")
        (root / "late.pdf").write_bytes(pdf)
        assert len(catalog.options()) == 1
        assert _post_form(client, refresh["action"], _field_dict(refresh)).status_code == 303
        assert sorted(json.loads(catalog.inventory.read_bytes())["pairs"].values(), key=lambda pair: pair["pdf"]) == [
            {"typ": "late.typ", "pdf": "late.pdf"},
            {"typ": "separate-source.typ", "pdf": "saved-document.pdf"},
        ]
        assert f'value="{ref}" selected' in client.get("/preparar").text
        assert client.get(f"/curriculums/{ref}/pdf").content == pdf
        page = client.get("/curriculums")
        assert "late.pdf" not in page.text and "separate-source.typ" not in page.text
        with monkeypatch.context() as patch:
            def unavailable():
                raise OSError("private test path")

            patch.setattr(catalog, "refresh", unavailable)
            error = _post_form(client, refresh["action"], _field_dict(refresh))
        assert error.status_code == 503
        assert "private test path" not in error.text
        assert "script-src 'nonce-" in error.headers["content-security-policy"]


def test_standalone_originals_are_enrolled_locally_and_opened_on_demand(tmp_path, monkeypatch):
    import json

    from jobbot.cv.local_catalog import LocalCatalog

    root = tmp_path / "checkout"
    (root / "preview").mkdir(parents=True)
    (root / ".git").mkdir()
    monkeypatch.setattr(cit_web, "__file__", str(root / "src/jobbot/cit/web.py"))
    (root / "preview" / "CV_excluded.pdf").write_bytes(b"%PDF-excluded")
    (root / "ordinary.typ").write_text("synthetic Typst")
    (root / "ordinary.pdf").write_bytes(b"%PDF-ordinary")
    source = tmp_path / "originals" / "preview"
    source.mkdir(parents=True)
    paths = [source / f"CV_do_not_disclose_{i}.pdf" for i in range(2)]
    originals = [b"%PDF-1.7\noriginal A", b"%PDF-1.7\noriginal B"]
    for path, content in zip(paths, originals):
        path.write_bytes(content)
    template = source.parent / "one-shared-template.typ"
    template.write_text("synthetic common template")
    _, store, tracking_db, profile_store = _setup_env(tmp_path, monkeypatch)
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))

    def app():
        return cit_web.create_app(
            Store(store.path), frozenset(), port=8766, start_workers=False,
            tracking_db=tracking_db, cv_store_path=profile_store,
        )

    async def forbid_compile(*args, **kwargs):
        raise AssertionError("An original PDF must never be compiled.")

    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", forbid_compile)
    catalog = LocalCatalog.for_checkout(root)
    run_open = os.open

    allowed_pdfs: set[str] = set()

    def metadata_only(path, *args, **kwargs):
        name = os.fspath(path)
        assert not name.endswith(".typ")
        if name.endswith(".pdf"):
            assert name in allowed_pdfs, f"Unexpected PDF open: {name}"
        return run_open(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", metadata_only)
        assert catalog.register_originals(paths, shared_typ=template) == {
            "pdfs_available": 2, "pdfs_absent": 0, "pdfs_inaccessible": 0,
            "templates_available": 1, "templates_absent": 0, "templates_inaccessible": 0,
        }
        with TestClient(app(), base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
            page = client.get("/curriculums")
            assert page.status_code == 200
            assert "PDF original 1" in page.text and "PDF original 2" in page.text
            assert "CV local 1" in page.text
            for private in ("CV_do_not_disclose", "one-shared-template", str(source)):
                assert private not in page.text
            refs = [ref for ref, item in catalog.options().items() if item.get("standalone")]
            assert "<iframe" not in page.text
            allowed_pdfs.update({paths[0].name})
            preview = client.get("/curriculums", params={"preview": refs[0]})
            allowed_pdfs.clear()
            assert f'src="/curriculums/{refs[0]}/pdf?vista=' in preview.text
            assert catalog.register_originals(paths, shared_typ=template)["pdfs_available"] == 2
            assert [ref for ref, item in catalog.options().items() if item.get("standalone")] == refs
            default = next(
                _field_dict(form) for form in _forms(page.text, "/curriculums/local-predeterminado")
                if _field_dict(form)["profile_id"] == [refs[1]]
            )
            assert _post_form(client, "/curriculums/local-predeterminado", default).status_code == 303
            link = _field_dict(_forms(page.text, "/curriculums/vincular")[0])
            assert _post_form(client, "/curriculums/vincular", {
                **link, "typ": str(template), "pdf": str(paths[0]),
            }).status_code == 422
            assert _post_form(client, "/curriculums/vincular", {
                **link, "typ": "ordinary.typ", "pdf": "preview/CV_excluded.pdf",
            }).status_code == 422
        with TestClient(app(), base_url=ORIGIN, client=("127.0.0.1", 12345)) as restarted:
            allowed_pdfs.update({paths[1].name})
            page = restarted.get("/preparar")
            allowed_pdfs.clear()
            assert f'value="{refs[1]}" selected' in page.text
            assert f'/curriculums/{refs[1]}/pdf?vista=' in page.text
            assert 'descargar=true' in page.text
            assert f'src="/curriculums/{refs[1]}/pdf?vista=' in page.text
            assert "data-pdf-viewer" in page.text
            assert "Original" in page.text
            allowed_pdfs.update({paths[0].name})
            explicit = restarted.get("/preparar", params={"profile": refs[0]})
            allowed_pdfs.clear()
            assert f'value="{refs[0]}" selected' in explicit.text
            # A newly placed PDF does not become authorized when refreshing the UI.
            (source / "CV_late.pdf").write_bytes(b"%PDF-late")
            page = restarted.get("/curriculums")
            refresh = _field_dict(_forms(page.text, "/curriculums/actualizar-catalogo")[0])
            assert _post_form(restarted, "/curriculums/actualizar-catalogo", refresh).status_code == 303
            assert "PDF original 3" not in restarted.get("/curriculums").text
            allowed_pdfs.update({paths[1].name})
            selected_page = restarted.get("/preparar")
            allowed_pdfs.clear()
            assert f'value="{refs[1]}" selected' in selected_page.text

    with TestClient(app(), base_url=ORIGIN) as nonlocal_client:
        assert nonlocal_client.get(f"/curriculums/{refs[0]}/pdf").status_code == 403
        restricted_cv = nonlocal_client.get("/curriculums", params={"preview": refs[0]})
        assert restricted_cv.status_code == 200
        assert "<iframe" not in restricted_cv.text
        assert "data-pdf-restricted" in restricted_cv.text
        restricted_prep = nonlocal_client.get("/preparar", params={"profile": refs[0]})
        assert restricted_prep.status_code == 200
        assert "<iframe" not in restricted_prep.text
        assert "data-pdf-restricted" in restricted_prep.text
    with TestClient(app(), base_url=ORIGIN, client=("127.0.0.1", 12345)) as local_client:
        for ref, content in zip(refs, originals):
            pdf_url = f"/curriculums/{ref}/pdf"
            assert local_client.get(pdf_url, headers={"Sec-Fetch-Site": "same-site"}).status_code == 403
            assert local_client.get(pdf_url, headers={"Origin": "http://127.0.0.1:12345"}).status_code == 403
            response = local_client.get(pdf_url, headers={"Sec-Fetch-Site": "same-origin"})
            assert response.content == content
            assert response.headers["cache-control"] == "no-store"
            assert local_client.get(f"{pdf_url}?descargar=true").headers["content-disposition"].startswith("attachment")
        paths[1].unlink()
        template.unlink()
        assert catalog.refresh()["templates_absent"] == 1
        assert catalog.refresh()["pdfs_absent"] == 1
        assert local_client.get(f"/curriculums/{refs[1]}/pdf").status_code == 404
        assert f'value="{refs[1]}" selected' in local_client.get("/preparar").text
        paths[1].symlink_to(paths[0])
        assert catalog.refresh()["pdfs_inaccessible"] == 1
        assert local_client.get(f"/curriculums/{refs[1]}/pdf").status_code == 422
        paths[1].unlink()
        os.link(paths[0], paths[1])
        assert catalog.refresh()["pdfs_inaccessible"] == 2
        assert local_client.get(f"/curriculums/{refs[0]}/pdf").status_code == 422
        paths[1].unlink()
        displaced = source.rename(source.with_name("displaced"))
        source.symlink_to(displaced, target_is_directory=True)
        assert catalog.refresh()["pdfs_inaccessible"] == 2
        assert local_client.get(f"/curriculums/{refs[0]}/pdf").status_code == 422

    manifest = json.loads(catalog.inventory.read_bytes())
    assert stat.S_IMODE(catalog.inventory.stat().st_mode) == 0o600
    assert stat.S_IMODE(catalog.inventory.parent.stat().st_mode) == 0o700
    assert list(manifest["originals"]) == refs
    assert len(manifest["pairs"]) == 1
    assert manifest["shared_typ_status"] == "absent"


def test_catalog_repairs_legacy_ambiguity_using_siblings_before_global_matches(tmp_path):
    import json

    from jobbot.cv.local_catalog import LocalCatalog

    root = tmp_path / "checkout"
    locations = ("first", "second", "source-only", "pdf-only")
    for directory in locations:
        (root / directory).mkdir(parents=True)
    previous = {}
    expected = {}
    for i, (source, document) in enumerate(zip(locations[:3], (*locations[:2], locations[3]))):
        typ, pdf = f"{source}/cv.typ", f"{document}/cv.pdf"
        (root / typ).write_text("synthetic source")
        (root / pdf).write_bytes(b"%PDF-1.7 synthetic")
        pdf_ref = f"local-{i:024x}"
        previous[f"local-{i + 10:024x}"] = {"typ": typ, "pdf": ""}
        previous[pdf_ref] = {"typ": "", "pdf": pdf}
        expected[pdf_ref] = {"typ": typ, "pdf": pdf}
    catalog = LocalCatalog(root, tmp_path / "inventory" / "catalog.json")
    with catalog._locked():
        catalog._save({"pairs": previous, "inaccessible": []})
    assert set(catalog.options()) == set(expected)
    counts = catalog.refresh()
    assert counts == dict(pairs=3, absent=0, inaccessible=0, ambiguous=0, inaccessible_directories=0)
    assert json.loads(catalog.inventory.read_bytes())["pairs"] == expected
    assert catalog.refresh() == counts
    assert json.loads(catalog.inventory.read_bytes())["pairs"] == expected


@pytest.mark.parametrize("with_catalog", [False, True])
def test_independent_new_profiles_compile_without_mixing_contacts(tmp_path, monkeypatch, with_catalog):
    import subprocess

    from jobbot.cv.local_catalog import LocalCatalog

    if shutil.which("typst") is None:
        pytest.skip("typst CLI not available")
    _, store, tracking_db, profile_store = _setup_env(tmp_path, monkeypatch)
    root = tmp_path / "checkout"
    root.mkdir()
    catalog = LocalCatalog(root, tmp_path / "inventory" / "catalog.json")
    if with_catalog:
        (root / "existing.typ").write_text("synthetic existing source")
        (root / "existing.pdf").write_bytes(b"%PDF-1.7 synthetic existing")
        assert catalog.refresh()["pairs"] == 1

    app = cit_web.create_app(
        store, frozenset(), port=8766, start_workers=False, tracking_db=tracking_db,
        cv_store_path=profile_store, cv_local_catalog=catalog,
    )
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        for name, email in (("Ada Sintética", "ada@example.test"), ("Eva Sintética", "eva@example.test")):
            form = _forms(client.get("/curriculums").text, "/curriculums/crear")[0]
            fields = {key: values for key, values in _field_dict(form).items()}
            result = _post_form(client, form["action"], {
                **fields, "name": name, "title": "Analista QA", "summary": "Resumen sintético.",
                "independent_contact": "1", "contact_nombre": name, "contact_email": email,
            })
            assert result.status_code == 303, result.text[:120]
        profiles_store = ProfileManager(profile_store)
        assert profiles_store.snapshot()["contact"] is None
        for rec in profiles_store.list_profiles():
            ref = f"pm-{rec['id']}"
            assert rec["name"] in client.get("/preparar", params={"profile": ref}).text
            result = client.get(f"/curriculums/{ref}/pdf")
            assert result.content.startswith(b"%PDF-")
            if shutil.which("pdftotext"):
                text = subprocess.check_output(["pdftotext", "-", "-"], input=result.content).decode()
                assert rec["contact"]["email"] in text
                other = "eva@example.test" if rec["name"].startswith("Ada") else "ada@example.test"
                assert other not in text
    if with_catalog:
        assert (root / "existing.typ").read_text() == "synthetic existing source"
        assert (root / "existing.pdf").read_bytes() == b"%PDF-1.7 synthetic existing"
