"""Local extraction of PDF/DOCX uploads into an editable CV draft.

Call `import_cv(data, kind="pdf" | "docx")` with bounded upload bytes. Catch
`CVImportError` and display its static Spanish message. Treat the returned
text and suggestions as untrusted plain text and render them escaped. Keep
the draft in memory, without logging, storing or putting it in URLs. After
explicit review, pass the completed `profile` (with the user's chosen code
and title) and `contact` as `independent_contact` to
`ProfileManager.create_profile`. The extractor does not select defaults.

PDF uses local Poppler on Linux, with no OCR. DOCX reads ordinary paragraphs
and tables in the main document; external relationships and embedded objects
are ignored. Import and linking an existing PDF are separate operations.
"""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import dataclass
from io import BytesIO
import os
import re
from shutil import which
import subprocess
import unicodedata
from urllib.parse import urlsplit
from xml.etree.ElementTree import ParseError
import zipfile
import zlib

from defusedxml import ElementTree
from defusedxml.common import DefusedXmlException

MAX_PDF_BYTES = 10 * 1024 * 1024
_MAX_PAGE_COUNT_BYTES = 25 * 1024 * 1024
MAX_DOCX_BYTES = 5 * 1024 * 1024
MAX_PDF_PAGES = 5
MAX_TEXT_CHARS = 60_000
_MAX_PROCESS_OUTPUT = 512 * 1024
_MAX_DOCX_ENTRIES = 256
_MAX_DOCX_EXPANDED = 24 * 1024 * 1024
_MAX_DOCX_XML = 2 * 1024 * 1024
_PDF_COMMAND_SECONDS = 5
_CONTENT_TYPES = "{http://schemas.openxmlformats.org/package/2006/content-types}"
_DOCX_MAIN_TYPE = "application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"
_WORD_NAMESPACES = (
    "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}",
    "{http://purl.oclc.org/ooxml/wordprocessingml/main}",
)
_PROTECTED = "El documento está protegido. Importá una copia sin protección."
_NO_TEXT = "El documento no contiene texto editable."
_TEXT_LIMIT = "El texto extraído supera el límite de 60.000 caracteres."
_BENIGN_POPPLER_LINE_RE = re.compile(
    rb"^Syntax Error: Suspects object is wrong type \(boolean\)$"
)


class CVImportError(ValueError):
    """Safe to show to the user; never includes paths or document content."""


@dataclass(slots=True, repr=False)
class CVImportDraft:
    text: str
    contact: dict[str, str]
    profile: dict[str, str | list[str]]
    warnings: tuple[str, ...]


def _is_benign_poppler_diagnostic(diagnostic: bytes) -> bool:
    """Return True only when every non-empty stderr line matches a known benign Poppler warning."""
    lines = [line.strip() for line in diagnostic.splitlines() if line.strip()]
    return bool(lines) and all(_BENIGN_POPPLER_LINE_RE.fullmatch(line) for line in lines)


def _poppler(
    tool: str, args: list[str], data: bytes, *,
    output_limit: int = _MAX_PROCESS_OUTPUT,
    allow_benign_diagnostics: bool = False,
) -> bytes:
    executable = which(tool, path=os.defpath)
    prlimit = which("prlimit", path=os.defpath)
    if not executable or not prlimit or not hasattr(os, "memfd_create"):
        raise CVImportError("La importación PDF requiere Poppler y límites de proceso disponibles en Linux.")
    try:
        with ExitStack() as resources:
            # Anonymous RAM files allow a hard size cap on both output streams.
            source, output, errors = [
                resources.enter_context(os.fdopen(os.memfd_create("jobbot-cv", os.MFD_CLOEXEC), "w+b"))
                for _ in range(3)
            ]
            source.write(data)
            source.seek(0)
            result = subprocess.run(
                [prlimit, "--as=536870912:536870912", "--cpu=3:3",
                 f"--fsize={output_limit}:{output_limit}", "--nofile=64:64",
                 "--core=0:0", "--", executable, *args],
                stdin=source, stdout=output, stderr=errors,
                env={"LC_ALL": "C", "HOME": "/nonexistent", "XDG_CONFIG_HOME": "/nonexistent",
                     "XDG_CACHE_HOME": "/nonexistent", "XDG_DATA_HOME": "/nonexistent"},
                timeout=_PDF_COMMAND_SECONDS, check=False,
            )
            errors.seek(0)
            diagnostic = errors.read(_MAX_PROCESS_OUTPUT)
            output.seek(0)
            extracted = output.read(output_limit)
    except subprocess.TimeoutExpired:
        raise CVImportError("El PDF excedió el tiempo permitido para la extracción.") from None
    except OSError:
        raise CVImportError("No se pudo iniciar o leer la extracción local del PDF.") from None
    if b"incorrect password" in diagnostic.lower():
        raise CVImportError(_PROTECTED)
    if result.returncode < 0 or len(extracted) >= output_limit or len(diagnostic) >= _MAX_PROCESS_OUTPUT:
        raise CVImportError("El PDF excedió los límites de recursos para la extracción.")
    if result.returncode != 0:
        raise CVImportError("El PDF es inválido o no se pudo leer.")
    if b"Syntax Error" in diagnostic and not (
        allow_benign_diagnostics and _is_benign_poppler_diagnostic(diagnostic)
    ):
        raise CVImportError("El PDF es inválido o no se pudo leer.")
    return extracted


def pdf_preview_page(data: bytes, page: int) -> bytes:
    """Rasterize one page of a local draft without writing it to disk."""
    page_arg = str(page)
    png = _poppler(
        "pdftoppm", ["-png", "-f", page_arg, "-l", page_arg, "-singlefile", "-scale-to", "1600"],
        data, output_limit=6 * 1024 * 1024, allow_benign_diagnostics=True,
    )
    if not png.startswith(b"\x89PNG\r\n\x1a\n"):
        raise CVImportError("No se pudo mostrar la página del PDF.")
    return png


def pdf_page_count(data: bytes) -> int | None:
    """Return the PDF page count using sandboxed local pdfinfo, or None if unavailable."""
    if not isinstance(data, bytes) or not data or len(data) > _MAX_PAGE_COUNT_BYTES:
        return None
    if not re.match(rb"%PDF-\d\.\d", data):
        return None
    try:
        info = _poppler("pdfinfo", ["-"], data, allow_benign_diagnostics=True)
    except CVImportError:
        return None
    encrypted = re.findall(rb"^Encrypted:[ \t]+(yes|no)\b", info, re.MULTILINE)
    if len(encrypted) != 1 or encrypted[0] == b"yes":
        return None
    pages = re.findall(rb"^Pages:[ \t]+([0-9]{1,9})[ \t]*$", info, re.MULTILINE)
    if len(pages) != 1:
        return None
    count = int(pages[0])
    return count if count >= 1 else None


def _pdf(data: bytes) -> str:
    if not re.match(rb"%PDF-\d\.\d", data):
        raise CVImportError("El archivo no es un PDF válido.")
    info = _poppler("pdfinfo", ["-"], data)
    encrypted = re.findall(rb"^Encrypted:[ \t]+(yes|no)\b", info, re.MULTILINE)
    if len(encrypted) != 1:
        raise CVImportError("No se pudo determinar si el PDF está protegido.")
    if encrypted[0] == b"yes":
        raise CVImportError(_PROTECTED)
    pages = re.findall(rb"^Pages:[ \t]+([0-9]{1,9})[ \t]*$", info, re.MULTILINE)
    if len(pages) != 1 or int(pages[0]) < 1:
        raise CVImportError("No se pudieron identificar las páginas del PDF.")
    if int(pages[0]) > MAX_PDF_PAGES:
        raise CVImportError(f"El PDF supera el límite de {MAX_PDF_PAGES} páginas.")
    return _poppler(
        "pdftotext", ["-enc", "UTF-8", "-layout", "-f", "1", "-l", str(MAX_PDF_PAGES), "-", "-"], data
    ).decode("utf-8", errors="replace")


def _read_xml(archive: zipfile.ZipFile, name: str):
    info = archive.getinfo(name)
    if info.compress_type not in {zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED}:
        raise CVImportError("El DOCX usa una compresión no compatible.")
    if info.file_size > _MAX_DOCX_XML:
        raise CVImportError("Una parte del DOCX excede el límite de 2 MiB.")
    with archive.open(name) as part:
        raw = part.read(_MAX_DOCX_XML + 1)
    if len(raw) > _MAX_DOCX_XML:
        raise CVImportError("Una parte del DOCX excede el límite de 2 MiB.")
    return ElementTree.fromstring(raw, forbid_dtd=True)


def _docx(data: bytes) -> str:
    if data.startswith(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"):
        raise CVImportError("El archivo puede ser un DOCX protegido o un documento DOC antiguo no compatible.")
    if not data.startswith(b"PK\x03\x04"):
        raise CVImportError("El archivo no es un DOCX válido.")
    try:
        with zipfile.ZipFile(BytesIO(data)) as archive:
            files = archive.infolist()
            if len(files) > _MAX_DOCX_ENTRIES or sum(file.file_size for file in files) > _MAX_DOCX_EXPANDED:
                raise CVImportError("El DOCX supera el límite de 256 entradas o 24 MiB descomprimidos.")
            names = {file.filename for file in files}
            if len(names) != len(files):
                raise CVImportError("El DOCX contiene entradas duplicadas.")
            if any(file.flag_bits & 1 for file in files):
                raise CVImportError(_PROTECTED)
            types = _read_xml(archive, "[Content_Types].xml")
            main_types = [
                node.get("ContentType") for node in types.findall(_CONTENT_TYPES + "Override")
                if node.get("PartName") == "/word/document.xml"
            ]
            if types.tag != _CONTENT_TYPES + "Types" or main_types != [_DOCX_MAIN_TYPE]:
                raise CVImportError("El archivo no es un DOCX compatible.")
            if "word/settings.xml" in names:
                settings = _read_xml(archive, "word/settings.xml")
                for ns in _WORD_NAMESPACES:
                    for protection in settings.iter(ns + "documentProtection"):
                        if protection.get(ns + "enforcement") in {"1", "true", "on"}:
                            raise CVImportError(_PROTECTED)
                    if settings.find(ns + "writeProtection") is not None:
                        raise CVImportError(_PROTECTED)
            document = _read_xml(archive, "word/document.xml")
    except CVImportError:
        raise
    except (KeyError, OSError, ValueError, RuntimeError, EOFError, zipfile.BadZipFile,
            zlib.error, ParseError, DefusedXmlException):
        raise CVImportError("El DOCX es inválido, dañado o contiene XML no permitido.") from None

    for ns in _WORD_NAMESPACES:
        if document.tag == ns + "document":
            body = document.find(ns + "body")
            if body is not None:
                break
    else:
        raise CVImportError("El DOCX no contiene un cuerpo de documento válido.")

    # Walk once, including paragraphs inside table cells, while ignoring deleted text.
    parts = []
    separators = {ns + "p": "\n", ns + "tab": "\t", ns + "br": "\n", ns + "cr": "\n"}
    stack = [iter((body,))]
    size = 0
    while stack:
        node = next(stack[-1], None)
        if node is None:
            stack.pop()
            continue
        if node.tag in {ns + "del", ns + "moveFrom", ns + "txbxContent"}:
            continue
        value = node.text if node.tag == ns + "t" else separators.get(node.tag)
        if value:
            size += len(value)
            if size > MAX_TEXT_CHARS:
                raise CVImportError(_TEXT_LIMIT)
            parts.append(value)
        stack.append(iter(node))
    return "".join(parts)


_LABELS = {
    "nombre": "nombre", "nombre completo": "nombre", "ubicacion": "ubicacion",
    "puesto": "title", "titulo": "title", "telefono": "telefono", "celular": "telefono",
    "portfolio": "portfolio", "portafolio": "portfolio", "github": "github",
}
_SECTIONS = {
    "resumen": "summary", "perfil": "summary", "perfil profesional": "summary",
    "habilidades": "skills", "competencias": "skills", "idiomas": "idiomas",
    "experiencia": None, "experiencia laboral": None, "formacion": None,
    "educacion": None, "proyectos": None, "contacto": None, "referencias": None,
}
_EMAIL_LOCAL = r"[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]"
_EMAIL = re.compile(
    rf"(?<!{_EMAIL_LOCAL}){_EMAIL_LOCAL}{{1,64}}@[A-Za-z0-9-]{{1,63}}"
    r"(?:\.[A-Za-z0-9-]{1,63})+(?![A-Za-z0-9-])"
)
_REVIEW = "Revisá todas las sugerencias antes de guardar, en especial el nombre y el correo."


def _heading(value: str) -> str:
    return "".join(
        char for char in unicodedata.normalize("NFD", value.casefold().strip())
        if unicodedata.category(char) != "Mn"
    )


def _url(value: str) -> bool:
    try:
        parts = urlsplit(value)
        return parts.scheme in {"http", "https"} and bool(parts.hostname) and parts.username is None
    except ValueError:
        return False


def _draft(text: str, *, pdf: bool) -> CVImportDraft:
    contact, profile, candidates, sections = {}, {}, {}, {}
    warnings = [_REVIEW]
    if pdf:
        warnings.append("En PDF con columnas o tablas, el texto puede quedar fuera de orden.")
    active = None
    for line in text.splitlines():
        line = " ".join(line.split())
        if not line:
            continue
        head, sep, tail = line.partition(":")
        key = _heading(head)
        if key in _SECTIONS:
            active = _SECTIONS[key]
            line = tail.strip()
        elif sep and key in _LABELS:
            active = None
            if tail.strip():
                candidates.setdefault(_LABELS[key], set()).add(tail.strip())
            continue
        if active and line:
            sections.setdefault(active, []).append(line)

    candidates["email"] = set(_EMAIL.findall(text))
    for key, values in candidates.items():
        if len(values) > 1:
            warnings.append(f"Hay varias opciones para {key}. Elegí el dato correcto en el texto.")
            continue
        if not values:
            continue
        value = next(iter(values))
        if key in {"portfolio", "github"} and not _url(value):
            continue
        if key == "telefono" and not re.fullmatch(r"\+?[0-9 ()-]{6,25}", value):
            continue
        if key == "title" and len(value) <= 120:
            profile[key] = value
        elif key != "title" and len(value) <= 254:
            contact[key] = value

    for key, lines in sections.items():
        if key == "skills":
            skills = [part.strip(" •-") for line in lines for part in re.split("[;,]", line)]
            skills = list(dict.fromkeys(filter(None, skills)))
            if len(skills) <= 100 and all(len(skill) <= 2000 for skill in skills):
                profile[key] = skills
                continue
        else:
            value = " ".join(lines)
            if len(value) <= 2000:
                profile[key] = value
                continue
        warnings.append("Una sección extensa quedó sólo en el texto para copiar durante la revisión.")
    if any(key not in contact for key in ("nombre", "email")):
        warnings.append("Completá el nombre y el correo en el borrador si faltan.")
    return CVImportDraft(text=text, contact=contact, profile=profile, warnings=tuple(dict.fromkeys(warnings)))


def import_cv(data: bytes, *, kind: str) -> CVImportDraft:
    """Extract a bounded, transient draft from PDF with text or a DOCX upload."""
    if kind not in ("pdf", "docx"):
        raise CVImportError("Elegí un PDF con texto o un DOCX.")
    if not isinstance(data, bytes) or not data:
        raise CVImportError("El archivo está vacío o no se pudo leer.")
    limit = MAX_PDF_BYTES if kind == "pdf" else MAX_DOCX_BYTES
    if len(data) > limit:
        raise CVImportError(f"El archivo supera el límite de {limit // (1024 * 1024)} MiB.")
    raw = _pdf(data) if kind == "pdf" else _docx(data)
    text = "\n".join("".join(
        char for char in line if char == "\t" or unicodedata.category(char) not in {"Cc", "Cf"}
    ).rstrip() for line in raw.splitlines()).strip()
    if len(text) > MAX_TEXT_CHARS:
        raise CVImportError(_TEXT_LIMIT)
    if not text:
        detail = " El PDF puede estar escaneado. Elegí un PDF con capa de texto o un DOCX." if kind == "pdf" else ""
        raise CVImportError(_NO_TEXT + detail)
    return _draft(text, pdf=kind == "pdf")
