"""Regresiones A07: selector de color y foto carnet durante el alta y edición de CV."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path
import re

from fastapi.testclient import TestClient
from PIL import Image

from jobbot.cit import store as cit_store
from jobbot.cit import web as cit_web
from jobbot.cv.local_catalog import LocalCatalog
from jobbot.cv.manager import ProfileManager


def _extract_csrf(html_text: str) -> str:
    match = re.search(r'name="csrf"\s+value="([^"]+)"', html_text)
    assert match, "No se encontró token CSRF"
    return match.group(1)


def _multipart_photo(
    csrf: str,
    photo_bytes: bytes | None,
    *,
    accion: str = "subir",
    draft_photo_token: str = "",
    encuadre: str = "original",
    filename: str = "foto.png",
    content_type: str = "image/png",
) -> tuple[bytes, str]:
    boundary = "----JobBotA07Boundary"
    parts: list[bytes] = []

    def add_field(name: str, value: str) -> None:
        parts.append(
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="{name}"\r\n\r\n'
            f"{value}\r\n".encode("utf-8")
        )

    add_field("csrf", csrf)
    add_field("accion", accion)
    add_field("encuadre", encuadre)
    if draft_photo_token:
        add_field("draft_photo_token", draft_photo_token)
    if photo_bytes is not None:
        parts.append(
            (
                f"--{boundary}\r\n"
                f'Content-Disposition: form-data; name="foto"; filename="{filename}"\r\n'
                f"Content-Type: {content_type}\r\n\r\n"
            ).encode("utf-8")
            + photo_bytes
            + b"\r\n"
        )
    parts.append(f"--{boundary}--\r\n".encode("utf-8"))
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def _make_png(width: int = 80, height: int = 120, color=(35, 75, 114)) -> bytes:
    img = Image.new("RGB", (width, height), color)
    buf = BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def _setup_a07(tmp_path: Path):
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
            "nombre": "Persona Demo A07",
            "ubicacion": "Mar del Plata",
            "email": "a07@example.test",
            "telefono": "+54 223 000-0000",
            "portfolio": "",
            "github": "",
        },
        expected_version=0,
    )
    return db, tracking_db, cv_store, catalog, mgr


def test_creation_ui_has_swatches_picker_and_draft_photo_panel(tmp_path: Path):
    db, tracking_db, cv_store, catalog, _mgr = _setup_a07(tmp_path)
    port = 8780
    origin = f"http://127.0.0.1:{port}"
    app = cit_web.create_app(
        cit_store.Store(db), frozenset(), port=port, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=catalog,
    )
    with TestClient(app, base_url=origin, client=("127.0.0.1", 50000)) as client:
        page = client.get("/curriculums")
        assert page.status_code == 200
        assert 'id="presentacion-cv"' in page.text
        assert "data-accent-swatch=" in page.text
        assert "data-accent-picker" in page.text
        assert "data-accent-hex" in page.text
        assert "data-accent-reset" in page.text
        assert "data-accent-sample" in page.text
        assert "Subir foto carnet" in page.text
        assert "data-draft-photo-framing" in page.text


def test_draft_photo_upload_preview_invalid_preserve_and_save_on_create(tmp_path: Path):
    db, tracking_db, cv_store, catalog, mgr = _setup_a07(tmp_path)
    port = 8781
    origin = f"http://127.0.0.1:{port}"
    app = cit_web.create_app(
        cit_store.Store(db), frozenset(), port=port, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=catalog,
    )
    ver_before = mgr.snapshot()["version"]
    tall_png = _make_png(80, 140, (31, 92, 74))

    with TestClient(app, base_url=origin, client=("127.0.0.1", 50000)) as client:
        page = client.get("/curriculums")
        csrf = _extract_csrf(page.text)

        # Sube foto válida con encuadre vertical 'arriba' durante el alta.
        body, ctype = _multipart_photo(csrf, tall_png, encuadre="arriba")
        up = client.post(
            "/curriculums/borrador-foto",
            content=body,
            headers={"origin": origin, "content-type": ctype},
        )
        assert up.status_code == 200
        meta = up.json()
        assert meta["ok"] is True
        token = meta["token"]
        assert meta["ext"] == "png"

        # Miniatura servida solo en loopback con no-store.
        thumb = client.get(meta["thumb_url"])
        assert thumb.status_code == 200
        assert thumb.headers["content-type"] == "image/png"
        assert "no-store" in thumb.headers["cache-control"]
        with Image.open(BytesIO(thumb.content)) as cropped:
            assert cropped.size == (80, 80)

        with TestClient(app, base_url=origin, client=("10.0.0.5", 50000)) as remote:
            assert remote.get(meta["thumb_url"]).status_code == 403

        # Imagen inválida no elimina la foto válida previa.
        bad_body, bad_ctype = _multipart_photo(csrf, b"no-es-una-imagen", draft_photo_token=token)
        bad_up = client.post(
            "/curriculums/borrador-foto",
            content=bad_body,
            headers={"origin": origin, "content-type": bad_ctype},
        )
        assert bad_up.status_code == 422
        assert bad_up.json()["ok"] is False
        assert client.get(meta["thumb_url"]).status_code == 200

        # Vista previa A4 antes de guardar usa color elegido y foto del borrador.
        prev = client.post(
            "/curriculums/preview",
            data={
                "csrf": csrf,
                "preview_seq": "1",
                "name": "CV Nuevo con Foto",
                "code": "CV_Barista",
                "title": "Barista",
                "accent": "#1F5C4A",
                "show_photo": "1",
                "draft_photo_token": token,
                "summary": "Prueba con foto y acento verde pino.",
                "sections_order": "experience,education,projects,skills,idiomas",
                "sections": ["experience"],
            },
            headers={"origin": origin},
        )
        assert prev.status_code == 200
        assert prev.json()["ok"] is True
        assert prev.json()["pages"] == 1
        preview_pdf = client.get(prev.json()["url"]).content
        assert preview_pdf.startswith(b"%PDF-")

        # Sin guardar todavía: cero archivos de foto en disco y versión intacta.
        assert mgr.snapshot()["version"] == ver_before
        assert not (cv_store.with_name(cv_store.name + ".photos")).exists()

        # Token vencido/inexistente no pierde el texto ni descarta silenciosamente la foto.
        missing_tok = client.post(
            "/curriculums/crear",
            data={
                "csrf": csrf,
                "expected_version": str(ver_before),
                "name": "CV Nuevo con Foto",
                "code": "CV_Barista",
                "title": "Barista",
                "accent": "#1F5C4A",
                "show_photo": "1",
                "draft_photo_token": "token-inexistente",
                "summary": "Conservar este texto.",
                "sections_order": "experience,education,projects,skills,idiomas",
                "sections": ["experience"],
            },
            headers={"origin": origin},
        )
        assert missing_tok.status_code == 422
        assert "Conservar este texto." in missing_tok.text

        # Guardar CV con el token válido persiste color y foto de una sola vez.
        created = client.post(
            "/curriculums/crear",
            data={
                "csrf": csrf,
                "expected_version": str(ver_before),
                "name": "CV Nuevo con Foto",
                "code": "CV_Barista",
                "title": "Barista",
                "accent": "#1F5C4A",
                "show_photo": "1",
                "draft_photo_token": token,
                "summary": "Prueba con foto y acento verde pino.",
                "sections_order": "experience,education,projects,skills,idiomas",
                "sections": ["experience"],
            },
            headers={"origin": origin},
            follow_redirects=False,
        )
        assert created.status_code == 303
        assert "ok=creado" in created.headers["location"]

        profiles = mgr.list_profiles()
        assert len(profiles) == 1
        saved = profiles[0]
        assert saved["profile"]["accent"] == "#1F5C4A"
        assert saved["profile"]["show_photo"] is True
        saved_photo = mgr.get_profile_photo(saved["id"])
        assert saved_photo is not None
        assert saved_photo[0] == thumb.content
        assert saved_photo[1] == "png"

        # El PDF exportado se genera correctamente con foto y acento guardados.
        pdf_resp = client.get(f"/curriculums/pm-{saved['id']}/pdf")
        assert pdf_resp.status_code == 200
        assert pdf_resp.content.startswith(b"%PDF-")

        # El token ya fue consumido.
        assert client.get(meta["thumb_url"]).status_code == 404


def test_cancel_creation_leaves_no_photo_on_disk(tmp_path: Path):
    db, tracking_db, cv_store, catalog, mgr = _setup_a07(tmp_path)
    port = 8782
    origin = f"http://127.0.0.1:{port}"
    app = cit_web.create_app(
        cit_store.Store(db), frozenset(), port=port, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=catalog,
    )
    ver_before = mgr.snapshot()["version"]
    with TestClient(app, base_url=origin, client=("127.0.0.1", 50000)) as client:
        page = client.get("/curriculums")
        csrf = _extract_csrf(page.text)
        body, ctype = _multipart_photo(csrf, _make_png(64, 64))
        up = client.post(
            "/curriculums/borrador-foto",
            content=body,
            headers={"origin": origin, "content-type": ctype},
        )
        assert up.status_code == 200
        token = up.json()["token"]

        # Usuario quita la foto / cancela antes de guardar.
        rm_body, rm_ctype = _multipart_photo(csrf, None, accion="quitar", draft_photo_token=token)
        rm = client.post(
            "/curriculums/borrador-foto",
            content=rm_body,
            headers={"origin": origin, "content-type": rm_ctype},
        )
        assert rm.status_code == 200
        assert rm.json()["removed"] is True
        assert client.get(up.json()["thumb_url"]).status_code == 404

    assert mgr.snapshot()["version"] == ver_before
    assert mgr.list_profiles() == []
    assert not (cv_store.with_name(cv_store.name + ".photos")).exists()


def test_local_copiar_editable_issues_fresh_matching_csp_nonce(tmp_path: Path, monkeypatch):
    import asyncio
    from jobbot.cv.builder import compilar_cv_dinamico
    from jobbot.cv.profiles import CVProfile

    fake_home = tmp_path / "home"
    for var, subdir in (
        ("HOME", fake_home),
        ("XDG_CONFIG_HOME", fake_home / ".config"),
        ("XDG_DATA_HOME", fake_home / ".local" / "share"),
        ("XDG_CACHE_HOME", fake_home / ".cache"),
    ):
        subdir.mkdir(parents=True, exist_ok=True)
        monkeypatch.setenv(var, str(subdir))

    checkout = tmp_path / "checkout"
    cv_dir = checkout / "cvs_local"
    cv_dir.mkdir(parents=True)
    pdf_bytes = asyncio.run(
        compilar_cv_dinamico(
            "Café Demo CSP",
            [],
            priorizar_requisitos=True,
            render_data={
                "contact": {
                    "nombre": "Persona Demo A07",
                    "ubicacion": "Mar del Plata",
                    "email": "a07@example.test",
                    "telefono": "+54 223 000-0000",
                    "portfolio": "",
                    "github": "",
                },
                "profile": CVProfile(
                    code="CV_Barista",
                    title="Barista Demo",
                    summary="Resumen sintético para copia editable con nonce.",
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
            },
        )
    )
    (cv_dir / "original_a07.typ").write_text("= Original A07\n", encoding="utf-8")
    (cv_dir / "original_a07.pdf").write_bytes(pdf_bytes)

    catalog = LocalCatalog(checkout, tmp_path / "inv" / "catalog.json")
    catalog.refresh()
    local_ref = next(iter(catalog.options()))

    db = tmp_path / "cit.db"
    tracking_db = tmp_path / "tracking.db"
    cv_store = tmp_path / "cv" / "profiles.json"
    mgr = ProfileManager(cv_store)
    mgr.set_shared_contact(
        {
            "nombre": "Persona Demo A07",
            "ubicacion": "Mar del Plata",
            "email": "a07@example.test",
            "telefono": "+54 223 000-0000",
            "portfolio": "",
            "github": "",
        },
        expected_version=0,
    )

    port = 8783
    origin = f"http://127.0.0.1:{port}"
    app = cit_web.create_app(
        cit_store.Store(db), frozenset(), port=port, start_workers=False, manual_dispatch=True,
        tracking_db=tracking_db, cv_store_path=cv_store, cv_local_catalog=catalog,
    )

    def _assert_csp_and_scripts(resp):
        assert resp.status_code == 200
        csp = resp.headers["content-security-policy"]
        for expected in (
            "default-src 'none'",
            "img-src 'self'",
            "font-src 'self'",
            "style-src 'unsafe-inline'",
            "form-action 'self'",
            "frame-ancestors 'none'",
            "base-uri 'none'",
            "connect-src 'self'",
        ):
            assert expected in csp
        assert "unsafe-eval" not in csp
        nonces = re.findall(r"script-src 'nonce-([^']+)'", csp)
        assert len(nonces) == 1
        header_nonce = nonces[0]
        assert f"script-src 'nonce-{header_nonce}'" in csp
        assert "script-src 'unsafe-inline'" not in csp
        script_tags = re.findall(r"<script\b[^>]*>", resp.text)
        assert len(script_tags) >= 2  # shell + editor de CV
        for tag in script_tags:
            match = re.search(r'\bnonce="([^"]+)"', tag)
            assert match and match.group(1) == header_nonce, f"Script sin nonce coincidente: {tag}"
        assert "data-accent-swatch=" in resp.text
        assert "Subir foto carnet" in resp.text
        assert "data-draft-photo-framing" in resp.text
        return header_nonce

    with TestClient(app, base_url=origin, client=("127.0.0.1", 50000)) as client:
        page = client.get("/curriculums")
        csrf = _extract_csrf(page.text)

        first = client.post(
            "/curriculums/local-copiar-editable",
            data={"csrf": csrf, "profile_id": local_ref},
            headers={"origin": origin},
        )
        second = client.post(
            "/curriculums/local-copiar-editable",
            data={"csrf": csrf, "profile_id": local_ref},
            headers={"origin": origin},
        )
        n1 = _assert_csp_and_scripts(first)
        n2 = _assert_csp_and_scripts(second)
        assert n1 != n2

        # La CSP no se amplía en rutas hermanas que no devuelven el editor.
        rename = client.post(
            "/curriculums/local-renombrar",
            data={"csrf": csrf, "profile_id": local_ref, "alias": "Original CSP"},
            headers={"origin": origin},
            follow_redirects=False,
        )
        assert "script-src" not in rename.headers["content-security-policy"]
        assert "default-src 'none'" in rename.headers["content-security-policy"]
