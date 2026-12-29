"""Synthetic P1-A tests for reproducible copy-based CV import.

Uses strictly synthetic documents created in memory/tmp_path. Never reads or
copies real CVs or personal files.
"""

from __future__ import annotations

from io import BytesIO
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import zipfile

import pytest

from jobbot.cv import copy_import, importer
from jobbot.cv.local_catalog import LocalCatalog
from jobbot.cv.manager import ProfileManager

WORD = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
TYPES = """<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
<Override PartName="/word/document.xml"
 ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>
</Types>"""

POPPLER_OK = hasattr(os, "memfd_create") and all(
    shutil.which(tool) for tool in ("pdfinfo", "pdftotext", "prlimit")
)
TYPST_OK = bool(shutil.which("typst"))


def _docx(lines: list[str]) -> bytes:
    body = "".join(
        f"<w:p><w:r><w:t>{line.replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;')}</w:t></w:r></w:p>"
        for line in lines
    )
    output = BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("[Content_Types].xml", TYPES)
        archive.writestr(
            "word/document.xml",
            f'<w:document xmlns:w="{WORD}"><w:body>{body}</w:body></w:document>',
        )
    return output.getvalue()


def _pdf(lines: list[str], *, pages: int = 1, marker: str = "") -> bytes:
    """Build a minimal selectable PDF in memory (ASCII text)."""
    content = b""
    if lines:
        escaped = [
            line.encode("latin-1").replace(b"\\", b"\\\\").replace(b"(", b"\\(").replace(b")", b"\\)")
            for line in lines
        ]
        content = b"BT /F1 12 Tf 50 750 Td 18 TL "
        content += b" Tj T* ".join(b"(" + item + b")" for item in escaped) + b" Tj ET"
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        f'<< /Type /Pages /Count {pages} /Kids [{" ".join(f"{5 + i} 0 R" for i in range(pages))}] >>'.encode(),
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>",
        f"<< /Length {len(content)} >>\nstream\n".encode() + content + b"\nendstream",
        *(
            [
                b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
                b"/Contents 4 0 R /Resources << /Font << /F1 3 0 R >> >> >>"
            ]
            * pages
        ),
    ]
    result = bytearray(b"%PDF-1.4\n")
    if marker:
        result += f"% {marker}\n".encode("ascii")
    offsets = []
    for number, obj in enumerate(objects, 1):
        offsets.append(len(result))
        result += f"{number} 0 obj\n".encode() + obj + b"\nendobj\n"
    xref = len(result)
    result += f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode()
    for offset in offsets:
        result += f"{offset:010d} 00000 n \n".encode()
    result += f"trailer\n<< /Root 1 0 R /Size {len(objects) + 1} >>\nstartxref\n{xref}\n%%EOF\n".encode()
    return bytes(result)


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _build_12_synthetic_cvs(source_dir: Path) -> tuple[dict[str, str], dict[str, str]]:
    """Create 12 distinguishable synthetic CVs (mix of PDF and DOCX).

    Returns ``(hashes_by_key, filenames_by_key)``.
    """
    source_dir.mkdir(parents=True, exist_ok=True)
    files: dict[str, tuple[str, bytes]] = {
        # 1: Misleading filename (looks like Barista, content is QA Tester Junior).
        "cv01": ("CV_Barista_enganoso.pdf", _pdf([
            "Nombre: Persona Sintetica Uno",
            "Ubicacion: Mar del Plata",
            "uno@example.test",
            "Telefono: +54 223 0000001",
            "GitHub: https://github.com/ejemplo-uno",
            "Puesto: QA Tester Junior",
            "Resumen: Pruebas de software con Playwright y Cypress en equipo demo.",
            "Habilidades: Playwright; Cypress; reporte de bugs",
        ])),
        # 2: DOCX with unmapped Experiencia section (must be preserved in draft).
        "cv02": ("doc_opaco_02.docx", _docx([
            "Nombre: Persona Sintetica Dos",
            "dos@example.test",
            "Puesto: Barista",
            "Resumen: Preparación en cafetería de especialidad y latte art.",
            "Habilidades: Espresso; Latte art; calibración",
            "Experiencia",
            "Cafetería Demo Sur 2024-2025 - Turno mañana con atención en barra.",
        ])),
        # 3: Clean positive PDF for Full Stack.
        "cv03": ("archivo_cualquiera_03.pdf", _pdf([
            "Nombre: Persona Sintetica Tres",
            "tres@example.test",
            "Puesto: Desarrolladora Full Stack Junior",
            "Resumen: Desarrollo frontend y backend con API REST sintetico.",
            "Habilidades: API REST; HTML; SQL",
        ])),
        # 4: Clean positive DOCX for Recepción Sanitaria with portfolio link.
        "cv04": ("archivo_04.docx", _docx([
            "Nombre: Persona Sintetica Cuatro",
            "cuatro@example.test",
            "Portfolio: https://portfolio-cuatro.example.test",
            "Puesto: Recepción sanitaria y secretariado médico",
            "Resumen: Gestión de turnos médicos y obras sociales en clínica demo.",
            "Habilidades: Turnos médicos; Obras sociales",
        ])),
        # 5: Clean positive PDF for Control de calidad industrial junior.
        "cv05": ("archivo_05.pdf", _pdf([
            "Nombre: Persona Sintetica Cinco",
            "cinco@example.test",
            "Puesto: Control de calidad industrial junior",
            "Resumen: Analisis fisico y ensayos en laboratorio sintetico.",
            "Habilidades: Laboratorio; analisis quimico",
        ])),
        # 6: Positive PDF WITHOUT Puesto label (inferred solely from body content).
        "cv06": ("sin_puesto_06.pdf", _pdf([
            "Nombre: Persona Sintetica Seis",
            "seis@example.test",
            "Resumen: Tareas de recepcion hotelera con check-in, check-out y atencion de huespedes.",
        ])),
        # 7: Ambiguous competing roles (Barista + Camarera de salón).
        "cv07": ("ambiguo_roles_07.docx", _docx([
            "Nombre: Persona Sintetica Siete",
            "siete@example.test",
            "Puesto: Barista",
            "Resumen: También experiencia como Camarera de salón en eventos demo.",
            "Experiencia",
            "Texto recuperable de rol mixto para revisión manual.",
        ])),
        # 8: Ambiguous multiple emails.
        "cv08": ("ambiguo_email_08.pdf", _pdf([
            "Nombre: Persona Sintetica Ocho",
            "Puesto: QA Tester Junior",
            "Contacto: ocho-a@example.test y ocho-b@example.test",
            "Resumen: Testing manual y automatizado sintetico.",
        ])),
        # 9: Missing required email.
        "cv09": ("sin_email_09.docx", _docx([
            "Nombre: Persona Sintetica Nueve",
            "Puesto: Soporte IT / Help Desk",
            "Resumen: Mesa de ayuda y soporte técnico informático de prueba.",
            "Experiencia",
            "Guardia de laboratorio informático sintético.",
        ])),
        # 10: No matching catalog code (never guesses).
        "cv10": ("desconocido_10.pdf", _pdf([
            "Nombre: Persona Sintetica Diez",
            "diez@example.test",
            "Puesto: Disenadora de huertas lunares",
            "Resumen: Cultivo hidroponico experimental en entorno simulado.",
        ])),
        # 11: Scanned / empty-text PDF (extraction failure, no fake profile).
        "cv11": ("escaneado_11.pdf", _pdf([])),
        # 12: Matches a pre-existing unlinked BackOffice profile (must ask review).
        "cv12": ("existente_12.docx", _docx([
            "Nombre: Persona Sintetica Doce",
            "doce@example.test",
            "Puesto: Back Office y operaciones digitales",
            "Resumen: Conciliación bancaria y carga de datos para operaciones demo.",
            "Habilidades: Conciliación bancaria; Carga de datos; Planillas",
        ])),
    }
    hashes: dict[str, str] = {}
    names: dict[str, str] = {}
    for key, (filename, content) in files.items():
        path = source_dir / filename
        path.write_bytes(content)
        hashes[key] = _sha256(path)
        names[key] = filename
    assert len(hashes) == 12
    assert len(set(hashes.values())) == 12
    return hashes, names


def _seed_unlinked_backoffice_profile(copy_dir: Path) -> str:
    manager = ProfileManager(copy_dir / "profiles.json")
    created = manager.create_profile(
        "BackOffice Preexistente Manual",
        {
            "code": "CV_BackOffice",
            "title": "Back Office y operaciones digitales",
            "summary": "Conciliación bancaria y carga de datos para operaciones demo.",
            "skills": ["Conciliación bancaria", "Carga de datos"],
        },
        expected_version=0,
        independent_contact={
            "nombre": "Persona Sintetica Doce",
            "ubicacion": "Mar del Plata",
            "email": "doce@example.test",
            "telefono": "",
            "portfolio": "",
            "github": "",
        },
    )
    return created["id"]


def _pdf_text(data: bytes) -> str:
    proc = subprocess.run(
        ["pdftotext", "-", "-"],
        input=data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=True,
    )
    return proc.stdout.decode("utf-8", errors="replace")


@pytest.mark.skipif(not POPPLER_OK or not TYPST_OK, reason="Requires Poppler, prlimit and Typst")
def test_12_synthetic_cvs_end_to_end_idempotence_edit_confirm_and_typst(tmp_path: Path):
    source_dir = tmp_path / "originals"
    copy_dir = tmp_path / "copy-store"
    hashes, names = _build_12_synthetic_cvs(source_dir)
    existing_bo_id = _seed_unlinked_backoffice_profile(copy_dir)

    # First run: import all 12 synthetic CVs into copy_dir.
    first = copy_import.import_originals_to_copy(copy_dir, source_dir=source_dir)
    assert first["run"]["total_seen"] == 12
    assert first["counts"]["total_items"] == 12
    assert first["counts"]["linked"] == 6
    assert first["counts"]["needs_review"] == 5
    assert first["counts"]["failed"] == 1
    assert first["counts"]["recoverable_text_saved"] == 11
    assert first["run"]["created"] == 6
    assert first["run"]["needs_review"] == 5
    assert first["run"]["failed"] == 1

    # Summary JSON must not leak synthetic names, emails or extracted text.
    dumped = json.dumps(first, ensure_ascii=False)
    for secret in ("Persona Sintetica", "@example.test", "Cafetería Demo Sur", "huertas lunares", "CV_Barista_enganoso"):
        assert secret not in dumped

    by_sha = {item["content_sha256"]: item for item in first["items"]}

    # Verify misleading filename matched by CONTENT (CV_IT_QA, never CV_Barista).
    assert by_sha[hashes["cv01"]]["status"] == "linked"
    assert by_sha[hashes["cv01"]]["matched_code"] == "CV_IT_QA"
    assert by_sha[hashes["cv01"]]["correspondence"] == "content_matched"

    # Verify clean matches and unmapped text preservation for cv02.
    assert by_sha[hashes["cv02"]]["matched_code"] == "CV_Barista"
    assert by_sha[hashes["cv02"]]["unmapped_text_present"] is True
    cv02_draft = copy_import.read_review_draft(copy_dir, hashes["cv02"])
    assert "Cafetería Demo Sur" in cv02_draft["text"]

    assert by_sha[hashes["cv03"]]["matched_code"] == "CV_FullStack"
    assert by_sha[hashes["cv04"]]["matched_code"] == "CV_Recepcion_Sanitaria"
    assert by_sha[hashes["cv05"]]["matched_code"] == "CV_Ciencia"
    assert by_sha[hashes["cv06"]]["matched_code"] == "CV_Recepcion_Hotelera"

    # Verify all 5 review items and 1 failure did NOT create guessed profiles.
    assert by_sha[hashes["cv07"]]["status"] == "needs_review"
    assert by_sha[hashes["cv07"]]["correspondence"] == "ambiguous_code"
    assert by_sha[hashes["cv07"]]["candidate_codes"] == ["CV_Barista", "CV_Camarera"]
    assert "Texto recuperable de rol mixto" in copy_import.read_review_draft(copy_dir, hashes["cv07"])["text"]

    assert by_sha[hashes["cv08"]]["status"] == "needs_review"
    assert by_sha[hashes["cv08"]]["correspondence"] == "ambiguous_contact"
    assert "ocho-a@example.test" in copy_import.read_review_draft(copy_dir, hashes["cv08"])["text"]

    assert by_sha[hashes["cv09"]]["status"] == "needs_review"
    assert by_sha[hashes["cv09"]]["correspondence"] == "missing_contact"
    assert "Guardia de laboratorio" in copy_import.read_review_draft(copy_dir, hashes["cv09"])["text"]

    assert by_sha[hashes["cv10"]]["status"] == "needs_review"
    assert by_sha[hashes["cv10"]]["correspondence"] == "no_code_match"
    assert "huertas lunares" in copy_import.read_review_draft(copy_dir, hashes["cv10"])["text"]

    assert by_sha[hashes["cv11"]]["status"] == "failed"
    assert by_sha[hashes["cv11"]]["correspondence"] == "extraction_failed"
    assert by_sha[hashes["cv11"]]["profile_id"] == ""

    assert by_sha[hashes["cv12"]]["status"] == "needs_review"
    assert by_sha[hashes["cv12"]]["correspondence"] == "existing_profile_match"
    assert by_sha[hashes["cv12"]]["candidate_profile_ids"] == [existing_bo_id]

    # Verify independent contacts and bare URLs (no doubled https://).
    manager = ProfileManager(copy_dir / "profiles.json")
    cv01_id = by_sha[hashes["cv01"]]["profile_id"]
    cv03_id = by_sha[hashes["cv03"]]["profile_id"]
    cv04_id = by_sha[hashes["cv04"]]["profile_id"]
    cv05_id = by_sha[hashes["cv05"]]["profile_id"]
    assert manager.get_profile(cv01_id)["contact"]["github"] == "github.com/ejemplo-uno"
    assert manager.get_profile(cv04_id)["contact"]["portfolio"] == "portfolio-cuatro.example.test"
    assert manager.snapshot()["contact"] is None

    # User edits cv01 (name, title, summary, independent contact), selects cv03 as default, archives cv05.
    ver = manager.snapshot()["version"]
    edited_cv01 = manager.edit_profile(
        cv01_id,
        {
            "code": "CV_IT_QA",
            "title": "QA Automation Editado",
            "summary": "Resumen editado manualmente por el usuario.",
            "skills": ["Playwright", "Pytest"],
            "show_github": True,
        },
        name="Mi QA Editado",
        independent_contact={
            "nombre": "Persona Editada Uno",
            "ubicacion": "Miramar",
            "email": "uno-editado@example.test",
            "telefono": "+54 223 9999999",
            "portfolio": "",
            "github": "github.com/editado-uno",
        },
        expected_version=ver,
    )
    assert edited_cv01["source"]["content_sha256"] == hashes["cv01"]
    ver = edited_cv01["store_version"]
    ver = manager.set_default(cv03_id, expected_version=ver)["version"]
    ver = manager.archive_profile(cv05_id, expected_version=ver)["store_version"]

    # Manual duplicate must NOT copy source metadata (keeps 1:1 original link).
    dup = manager.duplicate_profile(cv01_id, "Copia Manual QA", expected_version=ver)
    assert "source" not in dup
    ver = dup["store_version"]

    # Rename cv01 source file on disk (same bytes) and add an exact byte-duplicate of cv03.
    (source_dir / names["cv01"]).rename(source_dir / "completamente_renombrado_99.pdf")
    shutil.copyfile(source_dir / names["cv03"], source_dir / "copia_exacta_03.pdf")

    # Rerun import: must preserve IDs, edits, independent contact, archived flag, default_id, and store_version.
    second = copy_import.import_originals_to_copy(copy_dir, source_dir=source_dir)
    assert second["run"]["total_seen"] == 13
    assert second["run"]["created"] == 0
    assert second["run"]["duplicate_originals"] == 1
    assert second["run"]["reused"] == 11
    assert second["run"]["failed"] == 1
    assert manager.snapshot()["version"] == ver
    assert manager.default_profile()["id"] == cv03_id
    reloaded_cv01 = manager.get_profile(cv01_id)
    assert reloaded_cv01["name"] == "Mi QA Editado"
    assert reloaded_cv01["profile"]["title"] == "QA Automation Editado"
    assert reloaded_cv01["contact"]["email"] == "uno-editado@example.test"
    assert manager.get_profile(cv05_id)["archived"] is True

    # Explicitly confirm cv07 (new profile) and cv12 (link to existing pre-existing profile).
    confirmed_07 = copy_import.confirm_review(
        copy_dir,
        hashes["cv07"],
        code="CV_Barista",
        name="Barista Confirmado",
    )
    cv07_entry = next(item for item in confirmed_07["items"] if item["content_sha256"] == hashes["cv07"])
    assert cv07_entry["status"] == "confirmed"
    assert cv07_entry["correspondence"] == "confirmed_new"

    confirmed_12 = copy_import.confirm_review(
        copy_dir,
        hashes["cv12"],
        link_profile_id=existing_bo_id,
    )
    cv12_entry = next(item for item in confirmed_12["items"] if item["content_sha256"] == hashes["cv12"])
    assert cv12_entry["status"] == "confirmed"
    assert cv12_entry["profile_id"] == existing_bo_id
    assert manager.get_profile(existing_bo_id)["name"] == "BackOffice Preexistente Manual"

    # Rerun after confirmations: still zero new profiles, default preserved.
    third = copy_import.import_originals_to_copy(copy_dir, source_dir=source_dir)
    assert third["run"]["created"] == 0
    assert third["counts"]["confirmed"] == 2
    assert third["counts"]["linked"] == 6
    assert third["counts"]["needs_review"] == 3
    assert third["counts"]["failed"] == 1
    assert manager.default_profile()["id"] == cv03_id

    # Compile real Typst PDFs for edited cv01, cv04, cv07, cv12 and verify isolation & URLs.
    compiled_cv01 = copy_import.compile_profile_pdf(copy_dir, cv01_id, output_pdf=tmp_path / "out_cv01.pdf")
    assert compiled_cv01.startswith(b"%PDF-")
    text_cv01 = _pdf_text(compiled_cv01)
    assert "QA Automation Editado" in text_cv01
    assert "uno-editado@example.test" in text_cv01
    assert "https://https://" not in text_cv01
    assert "cuatro@example.test" not in text_cv01

    compiled_cv04 = copy_import.compile_profile_pdf(copy_dir, cv04_id)
    text_cv04 = _pdf_text(compiled_cv04)
    assert "cuatro@example.test" in text_cv04
    assert "portfolio-cuatro.example.test" in text_cv04
    assert "https://https://" not in text_cv04
    assert "uno-editado@example.test" not in text_cv04

    compiled_cv07 = copy_import.compile_profile_pdf(copy_dir, cv07_entry["profile_id"])
    assert "siete@example.test" in _pdf_text(compiled_cv07)

    compiled_cv12 = copy_import.compile_profile_pdf(copy_dir, existing_bo_id)
    assert "doce@example.test" in _pdf_text(compiled_cv12)

    # Verify byte-for-byte intact originals, zero duplicate links, zero broken links, strict permissions.
    (source_dir / "copia_exacta_03.pdf").unlink()
    verification = copy_import.verify_copy(copy_dir, source_dir=source_dir)
    assert verification["ok"] is True
    assert verification["permissions_ok"] is True
    assert verification["duplicate_profile_links"] == []
    assert verification["broken_links"] == []
    assert verification["missing_drafts"] == []
    assert verification["originals_intact"] == 12
    assert verification["originals_missing"] == 0
    assert stat.S_IMODE((copy_dir / "profiles.json").stat().st_mode) == 0o600
    assert stat.S_IMODE((copy_dir / "import-manifest.json").stat().st_mode) == 0o600
    assert stat.S_IMODE(copy_dir.stat().st_mode) == 0o700
    assert stat.S_IMODE((copy_dir / "drafts").stat().st_mode) == 0o700

    # Confirm original file hashes did not change byte-for-byte.
    for key, original_name in names.items():
        actual_name = "completamente_renombrado_99.pdf" if key == "cv01" else original_name
        assert _sha256(source_dir / actual_name) == hashes[key]


@pytest.mark.skipif(not POPPLER_OK, reason="Requires Poppler and prlimit")
def test_text_collision_is_order_independent_without_guessing(tmp_path: Path):
    source_a = tmp_path / "src_a"
    source_b = tmp_path / "src_b"
    source_a.mkdir()
    source_b.mkdir()
    lines = [
        "Nombre: Colision Sintetica",
        "colision@example.test",
        "Puesto: Barista",
        "Resumen: Preparacion en cafeteria de especialidad y latte art.",
    ]
    pdf_one = _pdf(lines, marker="export-A")
    pdf_two = _pdf(lines, marker="export-B")
    assert hashlib.sha256(pdf_one).digest() != hashlib.sha256(pdf_two).digest()

    (source_a / "a_first.pdf").write_bytes(pdf_one)
    (source_a / "z_second.pdf").write_bytes(pdf_two)
    (source_b / "a_first.pdf").write_bytes(pdf_two)
    (source_b / "z_second.pdf").write_bytes(pdf_one)

    res_a = copy_import.import_originals_to_copy(tmp_path / "copy_a", source_dir=source_a)
    res_b = copy_import.import_originals_to_copy(tmp_path / "copy_b", source_dir=source_b)
    assert res_a["counts"]["linked"] == res_b["counts"]["linked"] == 0
    assert res_a["counts"]["needs_review"] == res_b["counts"]["needs_review"] == 2
    assert {item["correspondence"] for item in res_a["items"]} == {"text_collision"}
    assert {item["correspondence"] for item in res_b["items"]} == {"text_collision"}


@pytest.mark.skipif(not POPPLER_OK, reason="Requires Poppler and prlimit")
def test_local_catalog_originals_stay_intact_and_order_independent(tmp_path: Path):
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    inventory = tmp_path / "state" / "catalog.json"
    ext_dir = tmp_path / "registered"
    ext_dir.mkdir()

    # Misleading filenames in LocalCatalog (CV_Barista.pdf holds FullStack content!).
    p1 = ext_dir / "CV_Barista.pdf"
    p2 = ext_dir / "CV_Camarera.pdf"
    p1.write_bytes(_pdf([
        "Nombre: Catalogo Uno",
        "cat1@example.test",
        "Puesto: Desarrolladora Full Stack Junior",
        "Resumen: Desarrollo frontend y backend con API REST.",
    ]))
    p2.write_bytes(_pdf([
        "Nombre: Catalogo Dos",
        "cat2@example.test",
        "Puesto: Control de calidad industrial junior",
        "Resumen: Ensayos de laboratorio y analisis quimico.",
    ]))
    sha1, sha2 = _sha256(p1), _sha256(p2)

    catalog = LocalCatalog(checkout, inventory)
    catalog.register_originals([p2, p1])

    copy_dir = tmp_path / "copy-cat"
    res = copy_import.import_originals_to_copy(copy_dir, catalog=catalog)
    assert res["counts"]["linked"] == 2
    by_sha = {item["content_sha256"]: item for item in res["items"]}
    assert by_sha[sha1]["matched_code"] == "CV_FullStack"
    assert by_sha[sha2]["matched_code"] == "CV_Ciencia"
    assert _sha256(p1) == sha1 and _sha256(p2) == sha2

    ver = copy_import.verify_copy(copy_dir, catalog=catalog)
    assert ver["ok"] is True
    assert ver["originals_intact"] == 2


@pytest.mark.skipif(not POPPLER_OK, reason="Requires Poppler and prlimit")
def test_crash_recovery_and_transient_retry(tmp_path: Path, monkeypatch):
    source_dir = tmp_path / "src"
    copy_dir = tmp_path / "copy"
    source_dir.mkdir()
    doc1 = source_dir / "uno.pdf"
    doc2 = source_dir / "dos.pdf"
    doc1.write_bytes(_pdf([
        "Nombre: Recovery Uno",
        "rec1@example.test",
        "Puesto: Barista",
        "Resumen: Cafeteria de especialidad y espresso.",
    ]))
    doc2.write_bytes(_pdf([
        "Nombre: Recovery Dos",
        "rec2@example.test",
        "Puesto: QA Tester Junior",
        "Resumen: Playwright y reporte de bugs.",
    ]))
    sha1, sha2 = _sha256(doc1), _sha256(doc2)

    # Simulate transient failure on doc2 during first run.
    real_import = importer.import_cv

    def flaky_import(data: bytes, *, kind: str):
        if hashlib.sha256(data).hexdigest() == sha2:
            raise importer.CVImportError("Fallo transitorio simulado.")
        return real_import(data, kind=kind)

    monkeypatch.setattr(copy_import.importer, "import_cv", flaky_import)
    first = copy_import.import_originals_to_copy(copy_dir, source_dir=source_dir)
    assert first["counts"]["linked"] == 1
    assert first["counts"]["failed"] == 1

    # Simulate missing manifest write (as if process crashed after creating profile for doc1).
    (copy_dir / "import-manifest.json").unlink()
    monkeypatch.setattr(copy_import.importer, "import_cv", real_import)

    # Second run reconciles doc1 from ProfileManager without duplicating, and retries doc2 cleanly!
    second = copy_import.import_originals_to_copy(copy_dir, source_dir=source_dir)
    assert second["counts"]["linked"] == 2
    assert second["counts"]["failed"] == 0
    assert second["run"]["created"] == 1
    assert second["run"]["reused"] == 1
    manager = ProfileManager(copy_dir / "profiles.json")
    assert len(manager.list_profiles()) == 2
    shas = {rec["source"]["content_sha256"] for rec in manager.list_profiles()}
    assert shas == {sha1, sha2}


@pytest.mark.skipif(not POPPLER_OK or not TYPST_OK, reason="Requires Poppler, prlimit and Typst")
def test_cli_entrypoint_smoke(tmp_path: Path):
    source_dir = tmp_path / "src"
    copy_dir = tmp_path / "copy"
    source_dir.mkdir()
    (source_dir / "ejemplo.pdf").write_bytes(_pdf([
        "Nombre: CLI Sintetico",
        "cli@example.test",
        "Puesto: Barista",
        "Resumen: Espresso y latte art.",
    ]))

    env = {**os.environ, "JOBBOT_CANDIDATE_FILE": ""}
    imp = subprocess.run(
        [sys.executable, "-m", "jobbot.cv.copy_import", "import", "--copy-dir", str(copy_dir), "--source-dir", str(source_dir), "--json"],
        env=env, capture_output=True, text=True, check=True,
    )
    payload = json.loads(imp.stdout)
    assert payload["counts"]["linked"] == 1
    assert "cli@example.test" not in imp.stdout
    pid = payload["items"][0]["profile_id"]

    ver = subprocess.run(
        [sys.executable, "-m", "jobbot.cv.copy_import", "verify", "--copy-dir", str(copy_dir), "--source-dir", str(source_dir), "--json"],
        env=env, capture_output=True, text=True, check=True,
    )
    assert json.loads(ver.stdout)["ok"] is True

    out_pdf = tmp_path / "cli_out.pdf"
    comp = subprocess.run(
        [sys.executable, "-m", "jobbot.cv.copy_import", "compile", "--copy-dir", str(copy_dir), "--profile-id", pid, "--output", str(out_pdf)],
        env=env, capture_output=True, text=True, check=True,
    )
    assert json.loads(comp.stdout)["ok"] is True
    assert out_pdf.read_bytes().startswith(b"%PDF-")


def test_manager_enforces_unique_source_sha_under_lock(tmp_path: Path):
    from jobbot.cv.manager import ManagerError

    mgr = ProfileManager(tmp_path / "private" / "profiles.json")
    sha_a = "a" * 64
    sha_b = "b" * 64
    contact = {
        "nombre": "Unicidad Uno",
        "ubicacion": "",
        "email": "unicidad1@example.test",
        "telefono": "",
        "portfolio": "",
        "github": "",
    }
    src_a = {"kind": "pdf", "content_sha256": sha_a, "review_status": "linked"}
    src_b = {"kind": "pdf", "content_sha256": sha_b, "review_status": "linked"}

    first = mgr.create_profile(
        "Perfil A", {"code": "CV_Barista", "title": "Barista"},
        expected_version=0, independent_contact=contact, source=src_a,
    )
    with pytest.raises(ManagerError, match="huella"):
        mgr.create_profile(
            "Perfil A dup", {"code": "CV_Barista", "title": "Barista"},
            expected_version=first["store_version"], independent_contact=contact, source=src_a,
        )

    second = mgr.create_profile(
        "Perfil B", {"code": "CV_Camarera", "title": "Camarera de salón"},
        expected_version=first["store_version"], independent_contact=contact, source=src_b,
    )
    with pytest.raises(ManagerError, match="huella"):
        mgr.set_profile_source(second["id"], src_a, expected_version=second["store_version"])

    # Updating the same record with its own hash remains idempotent.
    updated = mgr.set_profile_source(first["id"], {**src_a, "review_status": "confirmed"}, expected_version=second["store_version"])
    assert updated["source"]["review_status"] == "confirmed"


@pytest.mark.skipif(not POPPLER_OK, reason="Requires Poppler and prlimit")
def test_confirm_review_crash_retry_and_import_between_attempts(tmp_path: Path, monkeypatch):
    source_dir = tmp_path / "originals"
    copy_dir = tmp_path / "copy"
    hashes, _ = _build_12_synthetic_cvs(source_dir)
    existing_bo = _seed_unlinked_backoffice_profile(copy_dir)

    copy_import.import_originals_to_copy(copy_dir, source_dir=source_dir)
    real_write = copy_import._write_manifest_unlocked

    def fail_manifest(cdir, manifest):
        raise copy_import.CopyImportError("Fallo simulado al guardar manifiesto.")

    # (a) Crash after ProfileManager.create_profile inside confirm_review(new).
    monkeypatch.setattr(copy_import, "_write_manifest_unlocked", fail_manifest)
    with pytest.raises(copy_import.CopyImportError, match="manifiesto"):
        copy_import.confirm_review(
            copy_dir, hashes["cv07"], code="CV_Barista", name="Sintético confirmado",
        )
    monkeypatch.setattr(copy_import, "_write_manifest_unlocked", real_write)

    # Running import between crash and retry must reconcile to confirmed (never needs_review + profile_id).
    mid = copy_import.import_originals_to_copy(copy_dir, source_dir=source_dir)
    cv07_mid = next(i for i in mid["items"] if i["content_sha256"] == hashes["cv07"])
    assert cv07_mid["status"] == "confirmed"
    assert cv07_mid["profile_id"]

    # Repeating confirm_review must stay idempotent with exactly 1 profile for cv07.
    retried = copy_import.confirm_review(
        copy_dir, hashes["cv07"], code="CV_Barista", name="Sintético confirmado",
    )
    cv07_final = next(i for i in retried["items"] if i["content_sha256"] == hashes["cv07"])
    assert cv07_final["status"] == "confirmed"
    assert cv07_final["profile_id"] == cv07_mid["profile_id"]

    # (b) Direct retry without import in between on confirm_review(existing).
    monkeypatch.setattr(copy_import, "_write_manifest_unlocked", fail_manifest)
    with pytest.raises(copy_import.CopyImportError, match="manifiesto"):
        copy_import.confirm_review(copy_dir, hashes["cv12"], link_profile_id=existing_bo)
    monkeypatch.setattr(copy_import, "_write_manifest_unlocked", real_write)

    retried_12 = copy_import.confirm_review(copy_dir, hashes["cv12"], link_profile_id=existing_bo)
    cv12_final = next(i for i in retried_12["items"] if i["content_sha256"] == hashes["cv12"])
    assert cv12_final["status"] == "confirmed"
    assert cv12_final["correspondence"] == "confirmed_existing"
    assert cv12_final["profile_id"] == existing_bo

    mgr = ProfileManager(copy_dir / "profiles.json")
    matches_07 = [r for r in mgr.list_profiles() if (r.get("source") or {}).get("content_sha256") == hashes["cv07"]]
    matches_12 = [r for r in mgr.list_profiles() if (r.get("source") or {}).get("content_sha256") == hashes["cv12"]]
    assert len(matches_07) == 1
    assert len(matches_12) == 1
    assert copy_import.verify_copy(copy_dir, source_dir=source_dir)["ok"] is True


@pytest.mark.skipif(not POPPLER_OK, reason="Requires Poppler and prlimit")
def test_transient_version_conflict_is_recoverable(tmp_path: Path, monkeypatch):
    from jobbot.cv.manager import VersionConflict

    source_dir = tmp_path / "src"
    copy_dir = tmp_path / "copy"
    source_dir.mkdir()
    doc = source_dir / "doc.pdf"
    doc.write_bytes(_pdf([
        "Nombre: Conflicto Sintetico",
        "conflicto@example.test",
        "Puesto: Barista",
        "Resumen: Espresso y cafeteria de especialidad.",
    ]))

    real_create = ProfileManager.create_profile

    def always_conflict(self, *args, **kwargs):
        raise VersionConflict("Conflicto simulado.")

    # Persistent conflict across retries must become recoverable failed/version_conflict (not needs_review).
    monkeypatch.setattr(ProfileManager, "create_profile", always_conflict)
    first = copy_import.import_originals_to_copy(copy_dir, source_dir=source_dir)
    assert first["counts"]["failed"] == 1
    assert first["counts"]["needs_review"] == 0
    assert first["items"][0]["correspondence"] == "version_conflict"
    assert first["items"][0]["recoverable_text_saved"] is True

    # On rerun once the conflict clears, it recovers cleanly into linked with zero duplicates.
    monkeypatch.setattr(ProfileManager, "create_profile", real_create)
    second = copy_import.import_originals_to_copy(copy_dir, source_dir=source_dir)
    assert second["counts"]["linked"] == 1
    assert second["counts"]["failed"] == 0
    assert len(ProfileManager(copy_dir / "profiles.json").list_profiles()) == 1


@pytest.mark.skipif(not POPPLER_OK, reason="Requires Poppler and prlimit")
def test_verify_copy_detects_missing_copy_tampered_snapshots_bad_links_and_incomplete_drafts(tmp_path: Path):
    source_dir = tmp_path / "originals"
    hashes, _ = _build_12_synthetic_cvs(source_dir)

    # (a) Absent copy directory must fail without creating it.
    absent_copy = tmp_path / "does-not-exist"
    res_absent = copy_import.verify_copy(absent_copy, source_dir=source_dir)
    assert res_absent["ok"] is False
    assert res_absent["copy_exists"] is False
    assert res_absent["manifest_present"] is False
    assert not absent_copy.exists()

    # (b) Empty existing directory without manifest must fail.
    empty_copy = tmp_path / "empty-copy"
    empty_copy.mkdir(mode=0o700)
    res_empty = copy_import.verify_copy(empty_copy, source_dir=source_dir)
    assert res_empty["ok"] is False
    assert res_empty["manifest_present"] is False

    # (c) Corrupted manifest JSON must fail.
    (empty_copy / "import-manifest.json").write_text("{corrupt", encoding="utf-8")
    (empty_copy / "import-manifest.json").chmod(0o600)
    res_corrupt = copy_import.verify_copy(empty_copy)
    assert res_corrupt["ok"] is False
    assert res_corrupt["manifest_valid"] is False

    # (d) Real import with snapshot_originals=True + empty 0-byte original file.
    empty_pdf = source_dir / "vacio_0b.pdf"
    empty_pdf.write_bytes(b"")
    empty_sha = _sha256(empty_pdf)
    copy_dir = tmp_path / "full-copy"
    copy_import.import_originals_to_copy(copy_dir, source_dir=source_dir, snapshot_originals=True)

    baseline = copy_import.verify_copy(copy_dir, source_dir=source_dir)
    assert baseline["ok"] is True
    assert baseline["originals_intact"] == 13  # 12 synthetic + 0-byte file

    # Deleting the 0-byte original must be detected by verify_copy.
    empty_pdf.unlink()
    missing_empty = copy_import.verify_copy(copy_dir, source_dir=source_dir)
    assert missing_empty["ok"] is False
    assert missing_empty["originals_missing"] == 1
    empty_pdf.write_bytes(b"")

    # (e) Tampering a snapshot in copy/originals must fail verify_copy.
    snap_01 = copy_dir / "originals" / f"{hashes['cv01']}.pdf"
    orig_snap_bytes = snap_01.read_bytes()
    snap_01.write_bytes(b"alterado")
    res_snap = copy_import.verify_copy(copy_dir, source_dir=source_dir)
    assert res_snap["ok"] is False
    assert hashes["cv01"] in res_snap["corrupted_snapshots"]
    snap_01.write_bytes(orig_snap_bytes)

    # (f) Incomplete draft (deleting .json while keeping .txt) must fail verify_copy.
    draft_json = copy_dir / "drafts" / f"{hashes['cv02']}.json"
    orig_draft_json = draft_json.read_bytes()
    draft_json.unlink()
    res_draft = copy_import.verify_copy(copy_dir, source_dir=source_dir)
    assert res_draft["ok"] is False
    assert hashes["cv02"] in res_draft["missing_drafts"]
    draft_json.write_bytes(orig_draft_json)
    draft_json.chmod(0o600)

    # (g) Wrong source.content_sha256 on a linked profile must fail bidirectional verification.
    profiles_path = copy_dir / "profiles.json"
    raw_store = json.loads(profiles_path.read_text(encoding="utf-8"))
    for rec in raw_store["profiles"]:
        if (rec.get("source") or {}).get("content_sha256") == hashes["cv03"]:
            rec["source"]["content_sha256"] = "f" * 64
            break
    profiles_path.write_text(json.dumps(raw_store), encoding="utf-8")
    profiles_path.chmod(0o600)
    res_bad_link = copy_import.verify_copy(copy_dir, source_dir=source_dir)
    assert res_bad_link["ok"] is False
    assert hashes["cv03"] in res_bad_link["broken_links"]
    assert "f" * 64 in res_bad_link["broken_links"]
    assert empty_sha != hashes["cv03"]
