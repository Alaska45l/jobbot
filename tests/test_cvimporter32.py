"""Synthetic PDF and DOCX imports without loading local CVs."""

from io import BytesIO
import os
import shutil
import subprocess
import zipfile

import pytest

from jobbot.cv import importer
from jobbot.cv.manager import ProfileManager


WORD = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
TYPES = """<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
<Override PartName="/word/document.xml"
 ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>
</Types>"""


def docx(body, *, extra=None, prefix=""):
    output = BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("[Content_Types].xml", TYPES)
        archive.writestr(
            "word/document.xml", f'{prefix}<w:document xmlns:w="{WORD}"><w:body>{body}</w:body></w:document>'
        )
        for name, content in (extra or {}).items():
            archive.writestr(name, content)
    return output.getvalue()


def paragraph(value):
    return f"<w:p><w:r><w:t>{value}</w:t></w:r></w:p>"


def pdf(lines, *, pages=1):
    """Minimal PDF generated in memory with selectable synthetic lines."""
    content = b""
    if lines:
        content = b"BT /F1 12 Tf 50 750 Td 18 TL "
        content += b" Tj T* ".join(b"(" + line.encode("ascii") + b")" for line in lines) + b" Tj ET"
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        f'<< /Type /Pages /Count {pages} /Kids [{" ".join(f"{5+i} 0 R" for i in range(pages))}] >>'.encode(),
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        f"<< /Length {len(content)} >>\nstream\n".encode() + content + b"\nendstream",
        *([b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
           b"/Contents 4 0 R /Resources << /Font << /F1 3 0 R >> >> >>"] * pages),
    ]
    result = bytearray(b"%PDF-1.4\n")
    offsets = []
    for number, obj in enumerate(objects, 1):
        offsets.append(len(result))
        result += f"{number} 0 obj\n".encode() + obj + b"\nendobj\n"
    xref = len(result)
    result += f"xref\n0 {len(objects)+1}\n0000000000 65535 f \n".encode()
    for offset in offsets:
        result += f"{offset:010d} 00000 n \n".encode()
    result += f"trailer\n<< /Root 1 0 R /Size {len(objects)+1} >>\nstartxref\n{xref}\n%%EOF\n".encode()
    return bytes(result)


def test_docx_paragraphs_tables_and_review_before_independent_save(tmp_path):
    table = "<w:tbl><w:tr><w:tc>" + paragraph("Teléfono: +54 223 0000000") + "</w:tc></w:tr></w:tbl>"
    upload = docx(
        paragraph("Nombre: Prueba Sintética") + paragraph("Puesto: Control de calidad")
        + paragraph("cv@example.com") + table + paragraph("Resumen: Perfil de laboratorio")
        + paragraph("Habilidades") + paragraph("Python; inventario")
        + paragraph("Experiencia") + paragraph("Trabajo no estructurado")
        + paragraph("GitHub: https://github.com/example"),
        extra={
            "word/_rels/document.xml.rels": '<Relationships Target="https://example.invalid/documento"/>',
            "word/comments.xml": paragraph("irrelevante@example.org"),
        },
    )
    draft = importer.import_cv(upload, kind="docx")
    assert draft.contact == {
        "nombre": "Prueba Sintética", "email": "cv@example.com", "telefono": "+54 223 0000000",
        "github": "https://github.com/example",
    }
    assert draft.profile == {
        "title": "Control de calidad", "summary": "Perfil de laboratorio", "skills": ["Python", "inventario"],
    }
    assert "Trabajo no estructurado" in draft.text
    assert "example.invalid" not in draft.text and "irrelevante@" not in draft.text
    assert "Prueba Sintética" not in repr(draft)
    private = tmp_path / "private"
    private.mkdir(mode=0o700)
    manager = ProfileManager(private / "profiles.json")
    assert not list(private.iterdir())
    manager.create_profile(
        "CV de prueba", {**draft.profile, "code": "CV_Ciencia"}, expected_version=0,
        independent_contact=draft.contact,
    )
    state = manager.snapshot()
    assert state["contact"] is None and state["default_id"] is None
    assert state["profiles"][0]["contact"]["email"] == "cv@example.com"


def test_docx_does_not_guess_between_multiple_contacts():
    draft = importer.import_cv(docx(paragraph("a@example.com y b@example.com")), kind="docx")
    assert draft.contact == {}
    assert "varias opciones para email" in " ".join(draft.warnings)


@pytest.mark.parametrize(("kind", "data", "message"), [
    ("docx", b"", "vacío"),
    ("docx", b"PK\x03\x04basura", "dañado"),
    ("pdf", b"basura", "PDF válido"),
    ("odt", b"contenido", "Elegí un PDF"),
    ("docx", b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", "protegido"),
    ("docx", docx(""), "texto editable"),
    ("docx", docx(paragraph("x" * 60_001)), "60.000"),
    ("docx", docx(paragraph("x" * (2 * 1024 * 1024))), "2 MiB"),
    ("docx", docx(paragraph("x"), extra={f"word/part{i}": b"" for i in range(255)}), "256 entradas"),
    ("docx", docx(paragraph("&external;"), prefix='<!DOCTYPE x [<!ENTITY external SYSTEM "file:///unrelated">]>'),
     "XML no permitido"),
    ("docx", docx(paragraph("x"), extra={
        "word/settings.xml": f'<w:settings xmlns:w="{WORD}"><w:documentProtection w:enforcement="1"/></w:settings>',
    }), "protegido"),
])
def test_rejects_invalid_protected_or_excessive_documents(kind, data, message):
    with pytest.raises(importer.CVImportError, match=message):
        importer.import_cv(data, kind=kind)


@pytest.mark.parametrize(("kind", "size"), [("pdf", importer.MAX_PDF_BYTES), ("docx", importer.MAX_DOCX_BYTES)])
def test_upload_size_checked_before_parsing(kind, size):
    with pytest.raises(importer.CVImportError, match="MiB"):
        importer.import_cv(b"x" * (size + 1), kind=kind)


@pytest.mark.skipif(
    not hasattr(os, "memfd_create") or not all(shutil.which(tool) for tool in ("pdfinfo", "pdftotext", "prlimit")),
    reason="Poppler y prlimit en Linux",
)
def test_pdf_poppler_reads_text_and_rejects_blank_or_long_documents():
    draft = importer.import_cv(pdf(["Nombre: Caso PDF", "cv@example.com", "Puesto: Operaciones"]), kind="pdf")
    assert draft.contact == {"nombre": "Caso PDF", "email": "cv@example.com"}
    assert draft.profile == {"title": "Operaciones"}
    assert "columnas" in " ".join(draft.warnings)
    with pytest.raises(importer.CVImportError, match="escaneado"):
        importer.import_cv(pdf([]), kind="pdf")
    with pytest.raises(importer.CVImportError, match="5 páginas"):
        importer.import_cv(pdf(["Caso largo"], pages=6), kind="pdf")


def test_pdf_encryption_and_timeout_errors_are_safe(monkeypatch):
    monkeypatch.setattr(importer, "_poppler", lambda *args: b"Pages: 1\nEncrypted: yes\n")
    with pytest.raises(importer.CVImportError, match="protegido"):
        importer.import_cv(b"%PDF-1.4", kind="pdf")
    monkeypatch.undo()

    if not hasattr(os, "memfd_create"):
        pytest.skip("memfd en Linux")
    monkeypatch.setattr(importer, "which", lambda tool, **kwargs: tool)

    def timeout(*args, **kwargs):
        raise subprocess.TimeoutExpired("detalle sintético privado", timeout=1)

    monkeypatch.setattr(importer.subprocess, "run", timeout)
    with pytest.raises(importer.CVImportError, match="tiempo permitido") as exc:
        importer.import_cv(b"%PDF-1.4", kind="pdf")
    assert "detalle sintético privado" not in str(exc.value)
