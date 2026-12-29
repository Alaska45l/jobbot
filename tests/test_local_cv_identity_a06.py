"""Regresiones A06: alias persistente, asociación explícita y copia editable de CV local."""

from __future__ import annotations

import asyncio
from pathlib import Path
import re

from fastapi.testclient import TestClient
import pytest

from jobbot.cit import store as cit_store
from jobbot.cit import web as cit_web
from jobbot.cv.builder import compilar_cv_dinamico
from jobbot.cv.local_catalog import LocalCatalog
from jobbot.cv.manager import ProfileManager
from jobbot.cv.profiles import CVProfile


def _extract_csrf(html_text: str) -> str:
    match = re.search(r'name="csrf"\s+value="([^"]+)"', html_text)
    assert match, "No se encontró token CSRF"
    return match.group(1)


def _make_pdf(text: str) -> bytes:
    render_data = {
        "contact": {
            "nombre": "Ana Demo A06",
            "ubicacion": "Mar del Plata",
            "email": "a06@example.test",
            "telefono": "+54 223 000-0000",
            "portfolio": "",
            "github": "",
        },
        "profile": CVProfile(
            code="CV_Barista",
            title="Barista Demo",
            summary=text,
            accent="#234B72",
            experience=(),
            education=(),
            skills=("Atención",),
            idiomas="Español",
            projects=(),
            sections=("skills",),
            show_portfolio=False,
            show_github=False,
            show_photo=False,
            food_handling=False,
            emphasis=(),
        ),
    }
    return asyncio.run(compilar_cv_dinamico("Café Demo", [], priorizar_requisitos=True, render_data=render_data))


def _setup_a06(tmp_path: Path):
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    cv_dir = checkout / "cvs_local"
    cv_dir.mkdir()
    pdf_bytes = _make_pdf("Experiencia en café de especialidad y caja.")
    typ_path = cv_dir / "original_a06.typ"
    pdf_path = cv_dir / "original_a06.pdf"
    typ_path.write_text("= Original A06\n", encoding="utf-8")
    pdf_path.write_bytes(pdf_bytes)

    inv_path = tmp_path / "inv" / "catalog.json"
    catalog = LocalCatalog(checkout, inv_path)
    catalog.refresh()
    ref = next(iter(catalog.options()))

    db = tmp_path / "cit.db"
    tracking_db = tmp_path / "tracking.db"
    cv_store = tmp_path / "cv" / "profiles.json"
    mgr = ProfileManager(cv_store)
    mgr.set_shared_contact(
        {
            "nombre": "Ana Demo A06",
            "ubicacion": "Mar del Plata",
            "email": "a06@example.test",
            "telefono": "+54 223 000-0000",
            "portfolio": "",
            "github": "",
        },
        expected_version=0,
    )
    managed = mgr.create_profile(
        "Perfil Café A06",
        {"code": "CV_Barista", "title": "Barista", "summary": "Resumen gestionado."},
        expected_version=1,
    )
    archived = mgr.create_profile(
        "Perfil Archivado",
        {"code": "CV_Barista", "title": "Archivado", "summary": "No usar."},
        expected_version=2,
    )
    mgr.archive_profile(archived["id"], expected_version=3)

    return {
        "checkout": checkout,
        "inv_path": inv_path,
        "catalog": catalog,
        "ref": ref,
        "pdf_path": pdf_path,
        "pdf_bytes": pdf_bytes,
        "db": db,
        "tracking_db": tracking_db,
        "cv_store": cv_store,
        "managed_id": managed["id"],
        "archived_id": archived["id"],
    }


def _make_app(env: dict, catalog: LocalCatalog | None = None, port: int = 8770):
    return cit_web.create_app(
        cit_store.Store(env["db"]),
        frozenset(),
        port=port,
        start_workers=False,
        manual_dispatch=True,
        tracking_db=env["tracking_db"],
        cv_store_path=env["cv_store"],
        cv_local_catalog=catalog or env["catalog"],
    )


def test_rename_persists_across_refresh_restart_and_preparar(tmp_path: Path):
    env = _setup_a06(tmp_path)
    port = 8770
    origin = f"http://127.0.0.1:{port}"

    with TestClient(_make_app(env, port=port), base_url=origin, client=("127.0.0.1", 50000)) as client:
        page = client.get("/curriculums")
        assert "CV local 1" in page.text
        csrf = _extract_csrf(page.text)

        r = client.post(
            "/curriculums/local-renombrar",
            data={"csrf": csrf, "profile_id": env["ref"], "alias": "CV Atención al Público 2026"},
            headers={"origin": origin},
            follow_redirects=False,
        )
        assert r.status_code == 303
        assert "ok=local-renombrado" in r.headers["location"]

        # Validación de alias inválido preserva el anterior.
        bad = client.post(
            "/curriculums/local-renombrar",
            data={"csrf": csrf, "profile_id": env["ref"], "alias": "   "},
            headers={"origin": origin},
        )
        assert bad.status_code == 422
        assert "CV Atención al Público 2026" in bad.text

        # Actualizar catálogo conserva alias y referencia estable.
        refreshed = client.post(
            "/curriculums/actualizar-catalogo",
            data={"csrf": csrf},
            headers={"origin": origin},
            follow_redirects=True,
        )
        assert refreshed.status_code == 200
        assert "CV Atención al Público 2026" in refreshed.text
        assert f'data-local-ref="{env["ref"]}"' in refreshed.text

    # Reinicio simulado con nueva instancia de LocalCatalog y FastAPI.
    restarted_catalog = LocalCatalog(env["checkout"], env["inv_path"])
    with TestClient(_make_app(env, catalog=restarted_catalog, port=port), base_url=origin, client=("127.0.0.1", 50000)) as client:
        page = client.get("/curriculums")
        assert "CV Atención al Público 2026" in page.text
        prep = client.get("/preparar", params={"profile": env["ref"]})
        assert prep.status_code == 200
        assert "CV Atención al Público 2026" in prep.text
        assert "Original" in prep.text

    # El archivo PDF original permanece bit a bit idéntico.
    assert env["pdf_path"].read_bytes() == env["pdf_bytes"]
    assert restarted_catalog.pdf(env["ref"], allow_original=True) == env["pdf_bytes"]


def test_associate_profile_is_independent_and_validates_target(tmp_path: Path):
    env = _setup_a06(tmp_path)
    port = 8771
    origin = f"http://127.0.0.1:{port}"
    mgr = ProfileManager(env["cv_store"])
    version_before = mgr.snapshot()["version"]

    with TestClient(_make_app(env, port=port), base_url=origin, client=("127.0.0.1", 50000)) as client:
        page = client.get("/curriculums")
        csrf = _extract_csrf(page.text)

        # Rechaza perfil archivado o inexistente.
        bad_arch = client.post(
            "/curriculums/local-asociar",
            data={"csrf": csrf, "profile_id": env["ref"], "linked_profile_ref": f"pm-{env['archived_id']}"},
            headers={"origin": origin},
        )
        assert bad_arch.status_code == 422

        bad_code = client.post(
            "/curriculums/local-asociar",
            data={"csrf": csrf, "profile_id": env["ref"], "linked_profile_ref": "NO_EXISTE"},
            headers={"origin": origin},
        )
        assert bad_code.status_code == 422

        # Asocia a perfil base del catálogo sin modificar el almacén de perfiles ni el default.
        r1 = client.post(
            "/curriculums/local-asociar",
            data={"csrf": csrf, "profile_id": env["ref"], "linked_profile_ref": "CV_Barista"},
            headers={"origin": origin},
            follow_redirects=True,
        )
        assert r1.status_code == 200
        assert "CV_Barista" in r1.text
        assert mgr.snapshot()["version"] == version_before
        assert mgr.snapshot()["default_id"] is None

        # Renombrar no pierde la asociación.
        client.post(
            "/curriculums/local-renombrar",
            data={"csrf": csrf, "profile_id": env["ref"], "alias": "Original Barista"},
            headers={"origin": origin},
        )
        opts = env["catalog"].options()
        assert opts[env["ref"]]["name"] == "Original Barista"
        assert opts[env["ref"]]["linked_profile_ref"] == "CV_Barista"

        # Asocia a perfil gestionado activo y luego desasocia.
        r2 = client.post(
            "/curriculums/local-asociar",
            data={"csrf": csrf, "profile_id": env["ref"], "linked_profile_ref": f"pm-{env['managed_id']}"},
            headers={"origin": origin},
            follow_redirects=True,
        )
        assert r2.status_code == 200
        assert "Perfil Café A06 (CV guardado)" in r2.text

        r3 = client.post(
            "/curriculums/local-asociar",
            data={"csrf": csrf, "profile_id": env["ref"], "linked_profile_ref": ""},
            headers={"origin": origin},
            follow_redirects=True,
        )
        assert r3.status_code == 200
        assert "Sin perfil asociado" in r3.text

    assert env["pdf_path"].read_bytes() == env["pdf_bytes"]


def test_create_editable_copy_opens_draft_without_modifying_original(tmp_path: Path):
    env = _setup_a06(tmp_path)
    port = 8772
    origin = f"http://127.0.0.1:{port}"
    mgr = ProfileManager(env["cv_store"])
    version_before = mgr.snapshot()["version"]

    with TestClient(_make_app(env, port=port), base_url=origin, client=("127.0.0.1", 50000)) as client:
        page = client.get("/curriculums")
        csrf = _extract_csrf(page.text)
        client.post(
            "/curriculums/local-renombrar",
            data={"csrf": csrf, "profile_id": env["ref"], "alias": "Original Café"},
            headers={"origin": origin},
        )
        client.post(
            "/curriculums/local-asociar",
            data={"csrf": csrf, "profile_id": env["ref"], "linked_profile_ref": "CV_Barista"},
            headers={"origin": origin},
        )

        # Desde fuera de loopback se rechaza con 403.
        with TestClient(_make_app(env, port=port), base_url=origin, client=("10.0.0.5", 50000)) as remote:
            remote_resp = remote.post(
                "/curriculums/local-copiar-editable",
                data={"csrf": csrf, "profile_id": env["ref"]},
                headers={"origin": origin},
            )
            assert remote_resp.status_code == 403

        copy_resp = client.post(
            "/curriculums/local-copiar-editable",
            data={"csrf": csrf, "profile_id": env["ref"]},
            headers={"origin": origin},
        )
        assert copy_resp.status_code == 200
        assert "Original Café (copia)" in copy_resp.text
        assert "el archivo original permanece intacto" in copy_resp.text
        assert 'name="from_import" value="1"' in copy_resp.text
        assert mgr.snapshot()["version"] == version_before

    assert env["pdf_path"].read_bytes() == env["pdf_bytes"]
