"""Synthetic P1-B tests for sectioned CV editor, private photo, live preview and keyword parity."""

from __future__ import annotations

import asyncio
import base64
from html.parser import HTMLParser
import os
from pathlib import Path
import re
import shutil
import stat
import struct
import subprocess
import zlib

from fastapi.testclient import TestClient
import pytest

from jobbot.cit import application, web
from jobbot.cit.store import Store
from jobbot.cv import builder, manager as cv_manager_mod
from jobbot.cv.manager import ManagerError, ProfileManager
from jobbot.cv.profiles import CVProfile, Entry

TYPST_OK = bool(shutil.which("typst"))
PDFTOTEXT_OK = bool(shutil.which("pdftotext"))

# Tiny valid 1x1 PNG (synthetic solid square).
_PNG_1X1 = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)


def _webp_bytes(width: int = 8, height: int = 8, color=(32, 96, 160)) -> bytes:
    """Real valid WebP encoded via Pillow."""
    from io import BytesIO
    from PIL import Image

    buf = BytesIO()
    Image.new("RGB", (width, height), color).save(buf, format="WEBP")
    return buf.getvalue()


def _make_png(width: int = 8, height: int = 8, rgb: bytes = b"\x20\x60\xa0") -> bytes:
    def chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    raw = b"".join(b"\x00" + rgb * width for _ in range(height))
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", zlib.compress(raw)) + chunk(b"IEND", b"")


def _pdf_text(data: bytes) -> str:
    proc = subprocess.run(
        ["pdftotext", "-", "-"],
        input=data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=True,
    )
    return proc.stdout.decode("utf-8", errors="replace")


def _extract_csrf(html: str) -> str:
    match = re.search(r'name="csrf" value="([^"]+)"', html)
    assert match, "CSRF token not found in HTML"
    return match.group(1)


def _multipart(boundary: str, fields: list[tuple[str, str]], files: list[tuple[str, str, str, bytes]]) -> tuple[bytes, str]:
    buf = bytearray()
    for name, val in fields:
        buf += f"--{boundary}\r\n".encode("ascii")
        buf += f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode("utf-8")
        buf += val.encode("utf-8") + b"\r\n"
    for name, filename, content_type, data in files:
        buf += f"--{boundary}\r\n".encode("ascii")
        buf += f'Content-Disposition: form-data; name="{name}"; filename="{filename}"\r\n'.encode("utf-8")
        buf += f"Content-Type: {content_type}\r\n\r\n".encode("utf-8")
        buf += data + b"\r\n"
    buf += f"--{boundary}--\r\n".encode("ascii")
    return bytes(buf), f"multipart/form-data; boundary={boundary}"


class _NoticeFormParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.csrf = ""

    def handle_starttag(self, tag, attrs):
        d = dict(attrs)
        if tag == "input" and d.get("name") == "csrf" and not self.csrf:
            self.csrf = d.get("value", "")


def _seed_cit_notice(store: Store, *, text: str, role: str, employer: str, email: str, profile: str = "") -> int:
    import hashlib
    import time
    now = int(time.time() * 1_000_000)
    post_id = "post-" + hashlib.sha256(f"{role}:{employer}:{email}".encode()).hexdigest()[:12]
    fp = hashlib.sha256(f"{post_id}:{text}".encode()).hexdigest()
    with store.connect() as db:
        db.execute(
            "INSERT OR REPLACE INTO cit_posts(id,url,published,updated,ready) VALUES(?,?,?,?,1)",
            (post_id, "https://example.test/aviso", now, now),
        )
        cur = db.execute(
            """INSERT INTO cit_notices(
                fingerprint,text,role,employer,profile,email,phone,whatsapp,address,
                subject,evidence,reason,actionable,physical_only,phone_only,
                section_override,discarded,email_hint,historical,discovered
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL,0,?,0,?)""",
            (
                fp, text, role, employer, profile, email, "", 0, "",
                f"Postulación {role}", "", "", 1, 0, 0,
                "", now,
            ),
        )
        nid = int(cur.lastrowid)
        db.execute(
            "INSERT INTO cit_post_notices(post_id,notice_id,image_url) VALUES(?,?,?)",
            (post_id, nid, ""),
        )
        return nid


def _setup_app(tmp_path: Path, monkeypatch, *, port: int = 18991):
    monkeypatch.setenv("JOBBOT_CANDIDATE_FILE", "")
    monkeypatch.setenv("SMTP_USER", "candidata@example.com")
    monkeypatch.setenv("SENDER_NAME", "Candidata Sintética")
    store_path = tmp_path / "cit.sqlite"
    tracking_db = tmp_path / "search.sqlite"
    cv_store_path = tmp_path / "private-cv" / "profiles.json"
    store = Store(store_path)
    store.init()
    app = web.create_app(
        store,
        frozenset(),
        port=port,
        start_workers=False,
        tracking_db=tracking_db,
        cv_store_path=cv_store_path,
    )
    mgr = ProfileManager(cv_store_path)
    return app, store, mgr, tracking_db


@pytest.mark.skipif(not TYPST_OK, reason="Requires Typst")
def test_manager_private_photo_lifecycle_and_builder_isolation(tmp_path: Path, monkeypatch):
    prod_photo = tmp_path / "prod_photo.png"
    prod_photo.write_bytes(_make_png(16, 16))
    monkeypatch.setenv("JOBBOT_CANDIDATE_PHOTO", str(prod_photo))

    mgr = ProfileManager(tmp_path / "private" / "profiles.json")
    contact = {
        "nombre": "Foto Sintética",
        "ubicacion": "Mar del Plata",
        "email": "foto@example.test",
        "telefono": "",
        "portfolio": "",
        "github": "",
    }
    created = mgr.create_profile(
        "CV Foto",
        {
            "code": "CV_IT_QA",
            "title": "QA Tester Junior",
            "summary": "Perfil sintético con foto privada.",
            "show_photo": True,
        },
        expected_version=0,
        independent_contact=contact,
    )
    pid = created["id"]

    # Without own photo, render_data must NOT fall back to JOBBOT_CANDIDATE_PHOTO.
    rd_no_photo = mgr.get_render_data(pid)
    assert "photo" not in rd_no_photo
    pdf_no_photo = asyncio.run(
        builder.compilar_cv_dinamico("Empresa Demo", [], render_data=rd_no_photo)
    )
    assert pdf_no_photo.startswith(b"%PDF-")

    # Reject invalid non-image bytes.
    with pytest.raises(ManagerError, match="PNG, JPG o WebP"):
        mgr.set_profile_photo(pid, b"not-an-image", expected_version=created["store_version"])

    # Store real PNG photo and verify content-addressed file with private permissions.
    import hashlib
    png_data = _make_png(12, 12)
    png_sha = hashlib.sha256(png_data).hexdigest()
    with_photo = mgr.set_profile_photo(pid, png_data, expected_version=created["store_version"])
    assert with_photo["photo"]["ext"] == "png"
    assert with_photo["photo"]["size"] == len(png_data)
    photo_file = mgr._photos_dir() / f"{pid}.{png_sha}.png"
    assert stat.S_IMODE(mgr._photos_dir().stat().st_mode) == 0o700
    assert stat.S_IMODE(photo_file.stat().st_mode) == 0o600

    rd_with_photo = mgr.get_render_data(pid)
    assert rd_with_photo["photo"] == (png_data, "png")
    pdf_with_photo = asyncio.run(
        builder.compilar_cv_dinamico("Empresa Demo", [], render_data=rd_with_photo)
    )
    assert pdf_with_photo.startswith(b"%PDF-")
    assert len(pdf_with_photo) > len(pdf_no_photo)

    # Duplicate copies its own independent private photo file.
    dup = mgr.duplicate_profile(pid, "CV Foto Copia", expected_version=with_photo["store_version"])
    assert dup["photo"] == with_photo["photo"]
    dup_file = mgr._photos_dir() / f"{dup['id']}.{png_sha}.png"
    assert dup_file.is_file() and dup_file != photo_file

    # Replace with WebP removes previous hashed .png file.
    webp = _webp_bytes()
    webp_sha = hashlib.sha256(webp).hexdigest()
    replaced = mgr.set_profile_photo(pid, webp, expected_version=dup["store_version"])
    assert replaced["photo"]["ext"] == "webp"
    assert not photo_file.exists()
    assert (mgr._photos_dir() / f"{pid}.{webp_sha}.webp").is_file()

    # Removing photo deletes metadata and file; duplicate keeps its own copy intact.
    removed = mgr.remove_profile_photo(pid, expected_version=replaced["store_version"])
    assert "photo" not in removed
    assert not (mgr._photos_dir() / f"{pid}.{webp_sha}.webp").exists()
    assert dup_file.is_file()


def test_photo_failed_replace_preserves_previous_and_concurrent_cleanup(tmp_path: Path, monkeypatch):
    import hashlib
    import threading

    mgr = ProfileManager(tmp_path / "private" / "profiles.json")
    mgr2 = ProfileManager(tmp_path / "private" / "profiles.json")
    contact = {
        "nombre": "Foto Segura",
        "ubicacion": "",
        "email": "segura@example.com",
        "telefono": "",
        "portfolio": "",
        "github": "",
    }
    created = mgr.create_profile(
        "CV Foto Segura",
        {"code": "CV_IT_QA", "title": "QA Tester Junior", "show_photo": True},
        expected_version=0,
        independent_contact=contact,
    )
    pid = created["id"]
    png_a = _make_png(8, 8, rgb=b"\x10\x20\x30")
    png_b = _make_png(8, 8, rgb=b"\xaa\x22\x44")
    webp_b = _webp_bytes(color=(10, 120, 40))
    png_c = _make_png(8, 8, rgb=b"\x01\xfe\x80")

    sha_a = hashlib.sha256(png_a).hexdigest()
    sha_b = hashlib.sha256(png_b).hexdigest()
    sha_c = hashlib.sha256(png_c).hexdigest()

    saved_a = mgr.set_profile_photo(pid, png_a, expected_version=created["store_version"])
    assert mgr.get_profile_photo(pid) == (png_a, "png")

    # (1) Reproduce SOL's bug: fail _write_unlocked while replacing PNG A with PNG B.
    real_write = mgr._write_unlocked

    def fail_write(state):
        raise ManagerError("Fallo simulado al escribir JSON.")

    monkeypatch.setattr(mgr, "_write_unlocked", fail_write)
    with pytest.raises(ManagerError, match="Fallo simulado"):
        mgr.set_profile_photo(pid, png_b, expected_version=saved_a["store_version"])
    monkeypatch.setattr(mgr, "_write_unlocked", real_write)

    assert mgr.get_profile(pid)["photo"]["sha256"] == sha_a
    assert mgr.get_profile_photo(pid) == (png_a, "png")
    # Unreferenced content-addressed file from the failed attempt stays private
    # until a subsequent committed update cleans it up under _writer_lock.
    assert (mgr._photos_dir() / f"{pid}.{sha_b}.png").is_file()

    # (1b) Reproduce SOL's post-rename fsync failure: JSON already references B,
    # so B MUST remain readable (never unlinked in rollback outside _writer_lock).
    real_fsync = cv_manager_mod.os.fsync
    target_parent = str(mgr.path.parent)

    def fail_json_dir_fsync(fd: int) -> None:
        if os.path.exists(f"/proc/self/fd/{fd}") and os.readlink(f"/proc/self/fd/{fd}") == target_parent:
            raise OSError("simulated fsync failure after json rename")
        return real_fsync(fd)

    if os.path.exists("/proc/self/fd"):
        monkeypatch.setattr(cv_manager_mod.os, "fsync", fail_json_dir_fsync)
        with pytest.raises(ManagerError, match="No se pudo guardar"):
            mgr.set_profile_photo(pid, png_b, expected_version=saved_a["store_version"])
        monkeypatch.setattr(cv_manager_mod.os, "fsync", real_fsync)
        assert mgr.get_profile(pid)["photo"]["sha256"] == sha_b
        assert mgr.get_profile_photo(pid) == (png_b, "png")
        saved_after_b = mgr.snapshot()["version"]
        # Restore A before legacy check so the rest of the sequence stays identical.
        saved_a = mgr.set_profile_photo(pid, png_a, expected_version=saved_after_b)
        assert not (mgr._photos_dir() / f"{pid}.{sha_b}.png").exists()

    # (1c) Cleanup errors after commit must not fail or roll back the committed write.
    real_cleanup = mgr._cleanup_unreferenced_photos_unlocked

    def fail_cleanup(state, profile_id):
        raise OSError("simulated cleanup failure")

    monkeypatch.setattr(mgr, "_cleanup_unreferenced_photos_unlocked", fail_cleanup)
    committed_c = mgr.set_profile_photo(pid, png_b, expected_version=saved_a["store_version"])
    monkeypatch.setattr(mgr, "_cleanup_unreferenced_photos_unlocked", real_cleanup)
    assert committed_c["photo"]["sha256"] == sha_b
    assert mgr.get_profile_photo(pid) == (png_b, "png")
    saved_a = mgr.set_profile_photo(pid, png_a, expected_version=committed_c["store_version"])
    assert not (mgr._photos_dir() / f"{pid}.{sha_b}.png").exists()

    # (2) Legacy <profile_id>.<ext> file written by d665d18 stays readable and is cleaned on replace.
    legacy_path = mgr._photos_dir() / f"{pid}.png"
    (mgr._photos_dir() / f"{pid}.{sha_a}.png").replace(legacy_path)
    assert mgr.get_profile_photo(pid) == (png_a, "png")

    # (3) A.png -> B.webp -> C.png across two manager instances keeps C intact under lock cleanup.
    ver_after_b = mgr.set_profile_photo(pid, webp_b, expected_version=saved_a["store_version"])["store_version"]
    assert not legacy_path.exists()
    errors: list[Exception] = []

    def write_c():
        try:
            mgr2.set_profile_photo(pid, png_c, expected_version=ver_after_b)
        except Exception as exc:
            errors.append(exc)

    def stale_a():
        try:
            mgr.set_profile_photo(pid, png_a, expected_version=saved_a["store_version"])
        except Exception as exc:
            errors.append(exc)

    t1 = threading.Thread(target=write_c)
    t2 = threading.Thread(target=stale_a)
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    assert any(isinstance(e, cv_manager_mod.VersionConflict) for e in errors)
    assert mgr.get_profile(pid)["photo"]["sha256"] == sha_c
    assert mgr.get_profile_photo(pid) == (png_c, "png")
    assert (mgr._photos_dir() / f"{pid}.{sha_c}.png").is_file()


def test_corrupt_truncated_and_oversized_pixel_photo_rejected(tmp_path: Path, monkeypatch):
    mgr = ProfileManager(tmp_path / "private" / "profiles.json")
    contact = {
        "nombre": "Imagen Mala",
        "ubicacion": "",
        "email": "mala@example.com",
        "telefono": "",
        "portfolio": "",
        "github": "",
    }
    created = mgr.create_profile(
        "CV Imagen",
        {"code": "CV_IT_QA", "title": "QA Tester Junior", "show_photo": True},
        expected_version=0,
        independent_contact=contact,
    )
    pid = created["id"]

    # Valid PNG signature, truncated body must be rejected by Pillow decode.
    truncated_png = _make_png(24, 24)[:40]
    assert truncated_png.startswith(b"\x89PNG\r\n\x1a\n")
    with pytest.raises(ManagerError, match="dañada|truncada|inválida"):
        mgr.set_profile_photo(pid, truncated_png, expected_version=created["store_version"])

    # Exceeding pixel cap must be rejected before full decode.
    monkeypatch.setattr(cv_manager_mod, "MAX_PHOTO_PIXELS", 16)
    with pytest.raises(ManagerError, match="píxeles"):
        mgr.set_profile_photo(pid, _make_png(8, 8), expected_version=created["store_version"])


@pytest.mark.skipif(not TYPST_OK or not PDFTOTEXT_OK, reason="Requires Typst and pdftotext")
def test_editor_sections_order_photo_conflict_and_smtp_invalidation(tmp_path: Path, monkeypatch):
    port = 18992
    app, store, mgr, _ = _setup_app(tmp_path, monkeypatch, port=port)
    nid = _seed_cit_notice(
        store,
        text="Buscamos Barista con experiencia en máquina espresso y latte art.",
        role="Barista",
        employer="Café Sintético",
        email="rrhh@example.com",
        profile="",
    )
    monkeypatch.setattr(web, "perfil_configurado", lambda code: True)
    monkeypatch.setattr(application, "perfil_configurado", lambda code: True)

    with TestClient(app, base_url=f"http://127.0.0.1:{port}", client=("127.0.0.1", 50000)) as client:
        page = client.get("/curriculums")
        assert page.status_code == 200
        assert "no-store" in page.headers["cache-control"]
        assert "connect-src 'self'" in page.headers["content-security-policy"]
        assert "frame-src 'self'" in page.headers["content-security-policy"]
        assert "data-debounce-ms=\"400\"" in page.text
        assert "PREVIEW_DEBOUNCE_MS = 400" in page.text
        assert "AbortController" in page.text
        assert "seq !== latestSeq" in page.text
        assert "data-cv-pane-btn" in page.text
        csrf = _extract_csrf(page.text)

        # Create profile with custom sections_order and browser-style paragraph breaks.
        summary = "Atención al público.\r\nSegunda línea.\r\n\r\nPreparación de café."
        create = client.post(
            "/curriculums/crear",
            data={
                "csrf": csrf,
                "expected_version": "0",
                "independent_contact": "1",
                "contact_nombre": "Editora Sintética",
                "contact_email": "editora@example.test",
                "contact_ubicacion": "Mar del Plata",
                "name": "CV Barista Ordenado",
                "code": "CV_Barista",
                "title": "Barista",
                "accent": "#234B72",
                "summary": summary,
                "experience_text": "Café Uno | 2024 | MdP\n- Preparación de espresso",
                "education_text": "Curso Café | 2023",
                "skills_text": "Máquina espresso\nLatte art",
                "idiomas": "Español nativo",
                "emphasis_text": "espresso, latte art",
                "sections_order": "skills,idiomas,experience,education,projects",
                "sections": ["skills", "idiomas", "experience", "education"],
                "show_photo": "1",
            },
            headers={"origin": f"http://127.0.0.1:{port}"},
            follow_redirects=False,
        )
        assert create.status_code == 303
        rec = mgr.list_profiles()[0]
        pid = rec["id"]
        assert rec["profile"]["sections"] == ["skills", "idiomas", "experience", "education"]
        assert rec["profile"]["summary"] == summary.replace("\r\n", "\n")

        # Verify PDF renders skills section before experience section.
        pdf_ordered = client.get(f"/curriculums/pm-{pid}/pdf")
        assert pdf_ordered.status_code == 200
        pdf_text = _pdf_text(pdf_ordered.content)
        assert re.search(r"Atención al público\.\n+Segunda línea\.\n+Preparación de café\.", pdf_text)
        text_ordered = pdf_text.upper()
        assert text_ordered.index("HERRAMIENTAS Y CONOCIMIENTOS") < text_ordered.index("EXPERIENCIA")

        # Edit page shows revision notes for Export and Prepare.
        edit_page = client.get(f"/curriculums?editar={pid}")
        assert edit_page.status_code == 200
        assert "data-saved-rev-note" in edit_page.text
        assert "data-dirty-badge" in edit_page.text
        assert "data-photo-form" in edit_page.text
        assert "data-photo-dirty-msg" in edit_page.text
        assert "v1" in edit_page.text
        for direction in ("prev", "next"):
            assert re.search(rf"<button[^>]*data-preview-{direction}[^>]*\bdisabled", edit_page.text)

        # Non-loopback photo upload is rejected (403).
        body_mp, ctype = _multipart(
            "----JobBotTestPhoto",
            [("csrf", csrf), ("profile_id", pid), ("expected_version", "1"), ("accion", "subir")],
            [("foto", "avatar.png", "image/png", _make_png())],
        )
        with TestClient(app, base_url=f"http://127.0.0.1:{port}", client=("192.0.2.99", 50000)) as remote:
            assert remote.post(
                "/curriculums/foto", content=body_mp,
                headers={"origin": f"http://127.0.0.1:{port}", "content-type": ctype},
            ).status_code == 403

        # Invalid image rejected (422).
        bad_mp, bad_ctype = _multipart(
            "----JobBotTestBad",
            [("csrf", csrf), ("profile_id", pid), ("expected_version", "1"), ("accion", "subir")],
            [("foto", "fake.png", "image/png", b"not-a-png")],
        )
        assert client.post(
            "/curriculums/foto", content=bad_mp,
            headers={"origin": f"http://127.0.0.1:{port}", "content-type": bad_ctype},
        ).status_code == 422

        # Upload real private PNG photo.
        ok_photo = client.post(
            "/curriculums/foto", content=body_mp,
            headers={"origin": f"http://127.0.0.1:{port}", "content-type": ctype},
            follow_redirects=False,
        )
        assert ok_photo.status_code == 303
        after_photo = client.get(f"/curriculums?editar={pid}")
        assert "Foto cargada:" in after_photo.text
        assert "PNG" in after_photo.text
        assert "avatar.png" not in after_photo.text

        # Create SMTP review draft referencing pm-<pid>.
        prep1 = client.post(
            f"/avisos/{nid}/preparar",
            data={
                "csrf": csrf,
                "profile": "CV_Barista",
                "cv_ref": f"pm-{pid}",
                "recipient": "rrhh@example.com",
                "subject": "Postulación Barista",
                "body": "Hola, adjunto mi CV sintético.",
                "filename": "CV_Barista.pdf",
            },
            headers={"origin": f"http://127.0.0.1:{port}"},
            follow_redirects=False,
        )
        assert prep1.status_code == 303
        prev1_url = prep1.headers["location"]
        assert client.get(prev1_url).status_code == 200

        # Editing the profile must invalidate the SMTP review draft (409).
        cur_ver = mgr.snapshot()["version"]
        edit_ok = client.post(
            "/curriculums/editar",
            data={
                "csrf": csrf,
                "profile_id": pid,
                "expected_version": str(cur_ver),
                "independent_contact": "1",
                "contact_nombre": "Editora Sintética",
                "contact_email": "editora@example.test",
                "name": "CV Barista Editado",
                "code": "CV_Barista",
                "title": "Barista Senior",
                "summary": "Resumen actualizado.",
                "sections_order": "experience,skills,education,projects,idiomas",
                "sections": ["experience", "skills"],
                "show_photo": "1",
            },
            headers={"origin": f"http://127.0.0.1:{port}"},
            follow_redirects=False,
        )
        assert edit_ok.status_code == 303
        assert client.get(prev1_url).status_code == 409

        # Stale edit (expected_version old) must return 409 and preserve submitted draft fields.
        stale = client.post(
            "/curriculums/editar",
            data={
                "csrf": csrf,
                "profile_id": pid,
                "expected_version": "0",
                "independent_contact": "1",
                "contact_nombre": "Editora Sintética",
                "contact_email": "editora@example.test",
                "name": "CV Borrador Preservado",
                "code": "CV_Barista",
                "title": "Título Que No Se Debe Perder",
                "summary": "Resumen preservado en conflicto.",
                "sections_order": "idiomas,skills,experience,education,projects",
                "sections": ["idiomas", "skills"],
            },
            headers={"origin": f"http://127.0.0.1:{port}"},
        )
        assert stale.status_code == 409
        assert "Título Que No Se Debe Perder" in stale.text
        assert "Resumen preservado en conflicto." in stale.text
        assert 'value="idiomas,skills,experience,education,projects"' in stale.text

        # Re-prepare SMTP draft, then remove photo -> must also invalidate SMTP review draft (409).
        prep2 = client.post(
            f"/avisos/{nid}/preparar",
            data={
                "csrf": csrf,
                "profile": "CV_Barista",
                "cv_ref": f"pm-{pid}",
                "recipient": "rrhh@example.com",
                "subject": "Postulación Barista v2",
                "body": "Hola, adjunto mi CV v2.",
                "filename": "CV_Barista.pdf",
            },
            headers={"origin": f"http://127.0.0.1:{port}"},
            follow_redirects=False,
        )
        prev2_url = prep2.headers["location"]
        assert client.get(prev2_url).status_code == 200

        cur_ver = mgr.snapshot()["version"]
        rm_mp, rm_ctype = _multipart(
            "----JobBotTestRm",
            [("csrf", csrf), ("profile_id", pid), ("expected_version", str(cur_ver)), ("accion", "quitar")],
            [],
        )
        assert client.post(
            "/curriculums/foto", content=rm_mp,
            headers={"origin": f"http://127.0.0.1:{port}", "content-type": rm_ctype},
            follow_redirects=False,
        ).status_code == 303
        assert client.get(prev2_url).status_code == 409


@pytest.mark.skipif(not TYPST_OK or not PDFTOTEXT_OK, reason="Requires Typst and pdftotext")
def test_live_preview_decoupled_and_keyword_parity(tmp_path: Path, monkeypatch):
    port = 18993
    app, store, mgr, _ = _setup_app(tmp_path, monkeypatch, port=port)
    nid = _seed_cit_notice(
        store,
        text="Se solicita Barista para preparación de espresso y texturización de leche (latte art).",
        role="Barista",
        employer="Cafetería Costa",
        email="cafe@example.com",
        profile="",
    )
    monkeypatch.setattr(web, "perfil_configurado", lambda code: True)
    monkeypatch.setattr(application, "perfil_configurado", lambda code: True)

    created = mgr.create_profile(
        "CV Barista Paridad",
        {
            "code": "CV_Barista",
            "title": "Barista",
            "summary": "Experiencia en máquina espresso y latte art.",
            "experience": [{
                "name": "Barra Demo",
                "period": "2024",
                "detail": "MdP",
                "points": ["Atención general", "Preparación de espresso y texturización de leche"],
            }],
            "skills": ["Máquina espresso", "Texturización de leche"],
            "emphasis": ["espresso", "texturización de leche"],
            "sections": ["experience", "skills"],
        },
        expected_version=0,
        independent_contact={
            "nombre": "Paridad Sintética",
            "ubicacion": "Mar del Plata",
            "email": "paridad@example.test",
            "telefono": "",
            "portfolio": "",
            "github": "",
        },
    )
    pid = created["id"]
    ver_before = mgr.snapshot()["version"]

    with TestClient(app, base_url=f"http://127.0.0.1:{port}", client=("127.0.0.1", 50000)) as client:
        page = client.get(f"/curriculums?editar={pid}")
        csrf = _extract_csrf(page.text)

        # Live preview compiles draft without saving profile or creating SMTP rows.
        prev_resp = client.post(
            "/curriculums/preview",
            data={
                "csrf": csrf,
                "preview_seq": "7",
                "profile_id": pid,
                "independent_contact": "1",
                "contact_nombre": "Paridad Sintética",
                "contact_email": "paridad@example.test",
                "name": "CV Borrador Vivo",
                "code": "CV_Barista",
                "title": "Título Exclusivo Borrador",
                "summary": "Experiencia en atención al público.\n" * 55,
                "sections_order": "skills,experience,education,projects,idiomas",
                "sections": ["skills", "experience"],
            },
            headers={"origin": f"http://127.0.0.1:{port}"},
        )
        assert prev_resp.status_code == 200
        assert "no-store" in prev_resp.headers["cache-control"]
        data = prev_resp.json()
        assert data["ok"] is True
        assert data["seq"] == 7
        assert data["pages"] >= 2
        assert data["url"].startswith("/curriculums/preview-pdf/")
        assert mgr.snapshot()["version"] == ver_before
        assert mgr.get_profile(pid)["profile"]["title"] == "Barista"

        # Fetch live PDF from tokenized in-memory URL.
        pdf_resp = client.get(data["url"])
        assert pdf_resp.status_code == 200
        assert pdf_resp.headers["content-type"].startswith("application/pdf")
        assert "frame-ancestors 'self'" in pdf_resp.headers["content-security-policy"]
        assert "no-store" in pdf_resp.headers["cache-control"]
        assert "Título Exclusivo Borrador" in _pdf_text(pdf_resp.content)
        assert _pdf_text(pdf_resp.content).count("Experiencia en atención al público") == 55

        page_url = f'{data["url"]}/pagina'
        first = client.get(f"{page_url}/1")
        second = client.get(f"{page_url}/2")
        for image in (first, second):
            assert image.status_code == 200
            assert image.headers["content-type"] == "image/png"
            assert image.headers["cache-control"] == "no-store"
            assert image.content.startswith(b"\x89PNG\r\n\x1a\n")
            width = int.from_bytes(image.content[16:20], "big")
            height = int.from_bytes(image.content[20:24], "big")
            assert 0 < width < height <= 1600
        assert first.content != second.content
        assert client.get(f"{page_url}/0").status_code == 404
        assert client.get(f'{page_url}/{data["pages"] + 1}').status_code == 404
        assert client.get(f"{page_url}/1", headers={"sec-fetch-site": "cross-site"}).status_code == 403
        assert client.get("/curriculums/preview-pdf/vencido/pagina/1").status_code == 409
        assert client.get(data["url"]).content == pdf_resp.content

        # Invalid draft returns clean 422 JSON without leaking draft text.
        bad_prev = client.post(
            "/curriculums/preview",
            data={
                "csrf": csrf,
                "preview_seq": "8",
                "independent_contact": "1",
                "contact_nombre": "Secreto Privado",
                "contact_email": "no-es-email",
                "title": "",
            },
            headers={"origin": f"http://127.0.0.1:{port}"},
        )
        assert bad_prev.status_code == 422
        assert bad_prev.json()["ok"] is False
        assert "Secreto Privado" not in bad_prev.text

        # Keyword parity: GET /preparar preview PDF and POST /avisos/{id}/preparar CIT PDF must match.
        prep_page = client.get(
            "/preparar",
            params={"notice_id": nid, "profile": f"pm-{pid}", "channel": "Correo"},
        )
        assert prep_page.status_code == 200
        src_match = re.search(rf'src="(/curriculums/pm-{re.escape(pid)}/pdf\?[^"]+)"', prep_page.text)
        assert src_match, "Expected preview PDF URL in /preparar"
        prep_pdf_url = src_match.group(1).replace("&amp;", "&")
        prep_pdf_bytes = client.get(prep_pdf_url).content

        post_cit = client.post(
            f"/avisos/{nid}/preparar",
            data={
                "csrf": csrf,
                "profile": "CV_Barista",
                "cv_ref": f"pm-{pid}",
                "recipient": "cafe@example.com",
                "subject": "Postulación Barista",
                "body": "Hola, adjunto mi CV.",
                "filename": "CV_Barista.pdf",
            },
            headers={"origin": f"http://127.0.0.1:{port}"},
            follow_redirects=False,
        )
        assert post_cit.status_code == 303
        cit_pdf_bytes = client.get(post_cit.headers["location"] + "/cv").content

        prep_text = _pdf_text(prep_pdf_bytes)
        cit_text = _pdf_text(cit_pdf_bytes)
        assert prep_text == cit_text

        expected_kws = application.keywords_for_profile(
            store.get_notice(nid), mgr.get_render_data(pid)["profile"],
        )
        assert expected_kws
        # Bullet matching notice keywords must be prioritized before generic bullet in both PDFs.
        assert prep_text.index("Preparación de espresso") < prep_text.index("Atención general")
        assert cit_text.index("Preparación de espresso") < cit_text.index("Atención general")
        # Zero send attempts occurred during preparation/preview.
        with store.connect() as db:
            assert db.execute("SELECT COUNT(*) FROM cit_attempts").fetchone()[0] == 0
