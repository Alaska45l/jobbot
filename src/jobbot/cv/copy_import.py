"""Reproducible copy-based CV import with content identity and explicit review.

Reuses ``import_cv`` for bounded PDF/DOCX extraction, ``ProfileManager`` for
private editable profiles with independent contacts, ``LocalCatalog`` for
read-only access to registered originals, and ``compilar_cv_dinamico`` for
local Typst compilation.

Identity is strictly content-based (SHA-256 of original bytes and normalized
extracted text). Filenames, directory order and catalog ordering are never used
to match profiles. Ambiguous or incomplete documents are preserved for explicit
review together with their full recoverable extracted text inside private
``0600`` draft files. Summary JSON and CLI output never include extracted CV
text, emails, phone numbers, personal names or source file paths.
"""

from __future__ import annotations

import argparse
import asyncio
from contextlib import contextmanager
from copy import deepcopy
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import stat
import tempfile
import unicodedata
from typing import Iterator

from . import builder, importer, profiles
from .local_catalog import CatalogError, LocalCatalog, is_local_cv
from .manager import ManagerError, ProfileManager, VersionConflict

_MANIFEST_SCHEMA_VERSION = 1
_IMPORT_VERSION = 1
_MAX_MANIFEST_BYTES = 4_000_000
_CONTACT_FIELDS = ("nombre", "ubicacion", "email", "telefono", "portfolio", "github")
_EMAIL_RE = re.compile(r"[^@\s<>]+@[^@\s<>]+\.[^@\s<>]+")
_SHA256_RE = re.compile(r"[0-9a-f]{64}")

# Static informational warnings emitted by import_cv on valid drafts that do
# not indicate ambiguous contact/role identity.
_INFORMATIONAL_WARNINGS = frozenset({
    "Revisá todas las sugerencias antes de guardar, en especial el nombre y el correo.",
    "En PDF con columnas o tablas, el texto puede quedar fuera de orden.",
})

# Phrase matchers ordered by code. All comparisons run on NFD accent-folded,
# casefolded text with word boundaries. Never uses filenames or input order.
_ROLE_PHRASES: dict[str, tuple[str, ...]] = {
    "CV_Camarera": (
        "camarera",
        "moza",
        "mesera",
        "servicio de salon",
        "atencion de mesas",
    ),
    "CV_Barista": (
        "barista",
        "espresso",
        "latte art",
        "cafeteria de especialidad",
        "maquina de espresso",
    ),
    "CV_Caja_Reposicion": (
        "cajera y repositora",
        "repositor",
        "repositora",
        "reposicion",
        "gondola",
        "supermercado",
    ),
    "CV_Atencion_Cliente": (
        "atencion al cliente",
        "comiqueria",
        "manga",
        "anime",
        "ventas de mostrador",
    ),
    "CV_FrontOffice": (
        "front office",
        "asistencia administrativa",
        "recepcion administrativa",
        "secretariado administrativo",
        "mesa de entrada",
    ),
    "CV_Recepcion_Sanitaria": (
        "recepcion sanitaria",
        "secretariado medico",
        "turnos medicos",
        "obra social",
        "obras sociales",
        "consultorio medico",
    ),
    "CV_Recepcion_Hotelera": (
        "recepcion hotelera",
        "check-in",
        "check-out",
        "conserjeria",
        "hoteleria",
        "huespedes",
    ),
    "CV_BackOffice": (
        "back office",
        "backoffice",
        "operaciones digitales",
        "carga de datos",
        "conciliacion bancaria",
    ),
    "CV_Ciencia": (
        "control de calidad industrial",
        "laboratorio",
        "analisis fisico",
        "analisis quimico",
        "ensayos de calidad",
        "microbiologia",
        "quimica industrial",
    ),
    "CV_IT_QA": (
        "qa tester",
        "testing manual",
        "testing automatizado",
        "pruebas de software",
        "aseguramiento de calidad de software",
        "playwright",
        "cypress",
        "reporte de bugs",
    ),
    "CV_Soporte_IT": (
        "soporte it",
        "help desk",
        "service desk",
        "mesa de ayuda",
        "soporte tecnico informatico",
        "soporte tecnico it",
        "active directory",
    ),
    "CV_FullStack": (
        "full stack",
        "fullstack",
        "desarrolladora web",
        "desarrollador web",
        "frontend y backend",
        "api rest",
    ),
}

_UNMAPPED_HEADINGS = frozenset({
    "experiencia",
    "experiencia laboral",
    "formacion",
    "educacion",
    "proyectos",
    "referencias",
})


class CopyImportError(ValueError):
    """Safe user-facing error without private paths or document contents."""


def _fold(value: str) -> str:
    collapsed = " ".join(value.split()).casefold()
    return "".join(
        char for char in unicodedata.normalize("NFD", collapsed)
        if unicodedata.category(char) != "Mn"
    )


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _text_sha256(text: str) -> str:
    normalized = " ".join(text.split()).casefold()
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest() if normalized else ""


def _private_mode(mode: int) -> bool:
    return (stat.S_IMODE(mode) & 0o077) == 0


def _ensure_private_dir(path: Path) -> None:
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
        raise CopyImportError("El directorio de trabajo debe ser un directorio local válido.")
    if not _private_mode(info.st_mode):
        raise CopyImportError("El directorio de trabajo debe tener permisos privados (0700).")


def _atomic_write_private(path: Path, data: bytes) -> None:
    _ensure_private_dir(path.parent)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, path)
        dir_fd = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except OSError as exc:
        try:
            os.unlink(tmp_name)
        except FileNotFoundError:
            pass
        raise CopyImportError("No se pudo guardar el estado privado de importación.") from exc


def _read_private_bytes(path: Path, *, limit: int) -> bytes:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise CopyImportError("No se pudo leer un archivo privado de la copia.") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or not _private_mode(info.st_mode):
            raise CopyImportError("El archivo privado de la copia no tiene permisos seguros.")
        with os.fdopen(fd, "rb", closefd=False) as handle:
            raw = handle.read(limit + 1)
        if len(raw) > limit:
            raise CopyImportError("El archivo privado de la copia supera el límite permitido.")
        return raw
    finally:
        os.close(fd)


def _strip_scheme(url: str) -> str:
    value = url.strip()
    for prefix in ("https://", "http://"):
        if value.casefold().startswith(prefix):
            return value[len(prefix):]
    return value


def _normalize_contact(raw_contact: dict[str, str]) -> dict[str, str]:
    result: dict[str, str] = {}
    for field in _CONTACT_FIELDS:
        value = str(raw_contact.get(field) or "").strip()
        if field in ("portfolio", "github"):
            value = _strip_scheme(value)
        result[field] = value
    return result


def _phrase_present(haystack: str, phrase: str) -> bool:
    return bool(re.search(rf"(?<!\w){re.escape(phrase)}(?!\w)", haystack))


def _official_titles_folded() -> dict[str, str]:
    return {code: _fold(title) for code, title in profiles._TITLES.items()}


def _match_codes_in_text(folded_text: str) -> list[str]:
    if not folded_text:
        return []
    matched: set[str] = set()
    for code, official in _official_titles_folded().items():
        if _phrase_present(folded_text, official):
            matched.add(code)
    for code, phrases in _ROLE_PHRASES.items():
        if any(_phrase_present(folded_text, phrase) for phrase in phrases):
            matched.add(code)
    return sorted(matched)


def classify_content(draft: importer.CVImportDraft) -> tuple[str | None, list[str], str]:
    """Match a CV draft to a catalog code strictly by extracted content.

    Returns ``(matched_code_or_none, candidate_codes, reason_code)``.
    """
    title_folded = _fold(str(draft.profile.get("title") or ""))
    body_parts = [
        str(draft.profile.get("summary") or ""),
        " ".join(str(item) for item in (draft.profile.get("skills") or [])),
        draft.text,
    ]
    body_folded = _fold(" ".join(body_parts))

    if title_folded:
        exact = sorted(
            code for code, official in _official_titles_folded().items()
            if title_folded == official
        )
        title_hits = exact or _match_codes_in_text(title_folded)
        if len(title_hits) > 1:
            return None, title_hits, "ambiguous_code"
        if len(title_hits) == 1:
            primary = title_hits[0]
            # Check whether body explicitly names another competing official role title.
            competing = sorted(
                code for code, official in _official_titles_folded().items()
                if code != primary and _phrase_present(body_folded, official)
            )
            if competing:
                return None, sorted({primary, *competing}), "ambiguous_code"
            return primary, [primary], "content_matched"

    body_hits = _match_codes_in_text(body_folded)
    if len(body_hits) == 1:
        return body_hits[0], body_hits, "content_matched"
    if len(body_hits) > 1:
        return None, body_hits, "ambiguous_code"
    return None, [], "no_code_match"


def _has_unmapped_sections(draft: importer.CVImportDraft) -> bool:
    if any("sección extensa" in warning.casefold() for warning in draft.warnings):
        return True
    for line in draft.text.splitlines():
        head, _, _ = line.strip().partition(":")
        if _fold(head) in _UNMAPPED_HEADINGS:
            return True
    return False


def _ambiguous_contact_warnings(warnings: tuple[str, ...]) -> list[str]:
    return [w for w in warnings if w.startswith("Hay varias opciones para ")]


def _matching_unlinked_profiles(
    draft: importer.CVImportDraft,
    normalized_contact: dict[str, str],
    records: list[dict],
) -> list[str]:
    """Find pre-existing unlinked profiles that share strong content signals."""
    draft_email = _fold(normalized_contact.get("email", ""))
    draft_title = _fold(str(draft.profile.get("title") or ""))
    draft_summary = _fold(str(draft.profile.get("summary") or ""))
    draft_skills = {_fold(str(s)) for s in (draft.profile.get("skills") or []) if _fold(str(s))}

    matches: list[str] = []
    for record in records:
        if record.get("source"):
            continue
        prof = record.get("profile") or {}
        rec_contact = record.get("contact") or {}
        rec_email = _fold(str(rec_contact.get("email") or ""))
        rec_title = _fold(str(prof.get("title") or ""))
        rec_summary = _fold(str(prof.get("summary") or ""))
        rec_skills = {_fold(str(s)) for s in (prof.get("skills") or []) if _fold(str(s))}

        same_summary = bool(draft_summary and len(draft_summary) >= 24 and draft_summary == rec_summary)
        same_email_and_title = bool(draft_email and rec_email and draft_email == rec_email and draft_title and draft_title == rec_title)
        shared_skills = len(draft_skills & rec_skills) >= 3 if draft_skills and rec_skills else False
        if same_summary or same_email_and_title or (draft_title and draft_title == rec_title and shared_skills):
            matches.append(record["id"])
    return sorted(set(matches))


def _sanitize_static_messages(items: list[str]) -> list[str]:
    out: list[str] = []
    for raw in items:
        cleaned = " ".join(ch for ch in str(raw) if ch >= " " and ch != "\x7f").strip()
        if cleaned and len(cleaned) <= 500 and cleaned not in out:
            out.append(cleaned)
    return out[:50]


def _copy_paths(copy_dir: Path | str) -> dict[str, Path]:
    base = Path(copy_dir).expanduser().absolute()
    return {
        "base": base,
        "profiles": base / "profiles.json",
        "manifest": base / "import-manifest.json",
        "manifest_lock": base / "import-manifest.lock",
        "drafts": base / "drafts",
        "originals": base / "originals",
    }


def _empty_manifest() -> dict:
    return {
        "schema_version": _MANIFEST_SCHEMA_VERSION,
        "version": 0,
        "items": {},
        "unavailable_refs": [],
        "runs": [],
    }


@contextmanager
def _manifest_lock(copy_dir: Path | str) -> Iterator[None]:
    paths = _copy_paths(copy_dir)
    _ensure_private_dir(paths["base"])
    lock_path = paths["manifest_lock"]
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(lock_path, flags, 0o600)
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or not _private_mode(info.st_mode):
            raise CopyImportError("El bloqueo del manifiesto debe ser un archivo privado.")
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    except OSError as exc:
        raise CopyImportError("No se pudo bloquear el manifiesto privado de importación.") from exc
    finally:
        if "fd" in locals():
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


def _read_manifest_unlocked(copy_dir: Path | str) -> dict:
    paths = _copy_paths(copy_dir)
    if not paths["base"].exists() or not paths["manifest"].exists():
        return _empty_manifest()
    _ensure_private_dir(paths["base"])
    raw = _read_private_bytes(paths["manifest"], limit=_MAX_MANIFEST_BYTES)
    try:
        data = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise CopyImportError("El manifiesto de importación está dañado.") from exc
    if (
        not isinstance(data, dict)
        or data.get("schema_version") != _MANIFEST_SCHEMA_VERSION
        or type(data.get("version")) is not int
        or data["version"] < 0
        or not isinstance(data.get("items"), dict)
        or not isinstance(data.get("runs"), list)
    ):
        raise CopyImportError("El manifiesto de importación no tiene un formato válido.")
    return data


def _write_manifest_unlocked(copy_dir: Path | str, manifest: dict) -> None:
    paths = _copy_paths(copy_dir)
    manifest["version"] += 1
    raw = json.dumps(manifest, ensure_ascii=True, sort_keys=True, indent=2).encode("utf-8")
    if len(raw) > _MAX_MANIFEST_BYTES:
        raise CopyImportError("El manifiesto de importación supera el límite permitido.")
    _atomic_write_private(paths["manifest"], raw)


def _save_draft_files(copy_dir: Path | str, content_sha256: str, draft: importer.CVImportDraft) -> None:
    paths = _copy_paths(copy_dir)
    _ensure_private_dir(paths["drafts"])
    _atomic_write_private(paths["drafts"] / f"{content_sha256}.txt", draft.text.encode("utf-8"))
    meta = {
        "content_sha256": content_sha256,
        "text_sha256": _text_sha256(draft.text),
        "suggested_contact": _normalize_contact(draft.contact),
        "suggested_profile": deepcopy(draft.profile),
        "warnings": list(draft.warnings),
    }
    _atomic_write_private(
        paths["drafts"] / f"{content_sha256}.json",
        json.dumps(meta, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8"),
    )


def _save_original_snapshot(copy_dir: Path | str, content_sha256: str, file_kind: str, data: bytes) -> str:
    paths = _copy_paths(copy_dir)
    _ensure_private_dir(paths["originals"])
    filename = f"{content_sha256}.{file_kind}"
    target = paths["originals"] / filename
    if target.exists() or target.is_symlink():
        existing = _read_private_bytes(target, limit=max(importer.MAX_PDF_BYTES, importer.MAX_DOCX_BYTES))
        if _sha256_bytes(existing) != content_sha256:
            raise CopyImportError("El respaldo guardado no coincide con la huella original.")
        return filename
    _atomic_write_private(target, data)
    return filename


def _is_regular_private_file(path: Path) -> bool:
    try:
        info = path.lstat()
    except OSError:
        return False
    return stat.S_ISREG(info.st_mode) and _private_mode(info.st_mode)


def _item_hash_is_content(item: dict) -> bool:
    if "hash_is_content" in item:
        return bool(item["hash_is_content"])
    if item.get("status") == "failed" and item.get("byte_size", 0) == 0:
        reasons = " ".join(str(r) for r in item.get("reasons", []))
        if "supera el límite" in reasons or "no se pudo leer" in reasons.casefold():
            return False
    return item.get("byte_size", -1) >= 0


def _reconcile_manifest_item_from_record(item: dict, record: dict, *, confirmed_mode: str | None = None) -> None:
    """Align a manifest entry with the authoritative ProfileManager record."""
    source = record.get("source") or {}
    review_status = source.get("review_status")
    previous_status = item.get("status")
    previous_corr = item.get("correspondence", "")
    item["profile_id"] = record["id"]
    code = (record.get("profile") or {}).get("code", "")
    item["matched_code"] = code
    if code and code not in item.setdefault("candidate_codes", []):
        item["candidate_codes"].append(code)
    if record["id"] not in item.setdefault("candidate_profile_ids", []):
        item["candidate_profile_ids"].append(record["id"])
    if review_status == "confirmed" or confirmed_mode is not None:
        item["status"] = "confirmed"
        if confirmed_mode is not None:
            item["correspondence"] = confirmed_mode
        elif previous_corr in ("confirmed_existing", "confirmed_new"):
            pass
        elif previous_corr == "existing_profile_match":
            item["correspondence"] = "confirmed_existing"
        else:
            item["correspondence"] = "confirmed_new"
        item["reasons"] = _sanitize_static_messages(["Vínculo confirmado reconciliado desde el almacenamiento de perfiles."])
    elif previous_status in ("needs_review", "failed") or not previous_status:
        item["status"] = "linked"
        item["correspondence"] = "existing_source"
        item["reasons"] = _sanitize_static_messages(["Vínculo recuperado desde el almacenamiento de perfiles."])


def _read_source_file_bounded(path: Path, *, max_bytes: int) -> bytes:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise CopyImportError("El archivo de origen no es un archivo regular.")
        if info.st_size == 0:
            return b""
        if info.st_size > max_bytes:
            raise importer.CVImportError(
                f"El archivo supera el límite de {max_bytes // (1024 * 1024)} MiB."
            )
        with os.fdopen(fd, "rb", closefd=False) as handle:
            return handle.read(max_bytes + 1)
    finally:
        os.close(fd)


def _collect_inputs(
    *,
    source_dir: Path | str | None = None,
    catalog: LocalCatalog | None = None,
    include_pairs: bool = False,
) -> tuple[list[dict], list[dict]]:
    if (source_dir is None) == (catalog is None):
        raise CopyImportError("Indicá exactamente una fuente: carpeta local o catálogo.")

    inputs: list[dict] = []
    unavailable: list[dict] = []

    if source_dir is not None:
        base = Path(source_dir).expanduser()
        if not base.is_dir():
            raise CopyImportError("La carpeta de origen no existe o no es un directorio.")
        for entry in sorted(base.iterdir(), key=lambda item: item.name):
            if entry.is_symlink():
                unavailable.append({"catalog_ref": "", "status": "inaccessible", "reason": "Enlace simbólico omitido."})
                continue
            if not entry.is_file():
                continue
            suffix = entry.suffix.lower()
            if suffix not in (".pdf", ".docx"):
                continue
            file_kind = suffix[1:]
            limit = importer.MAX_PDF_BYTES if file_kind == "pdf" else importer.MAX_DOCX_BYTES
            try:
                data = _read_source_file_bounded(entry, max_bytes=limit)
            except importer.CVImportError as exc:
                inputs.append({
                    "kind": file_kind,
                    "file_kind": file_kind,
                    "catalog_ref": "",
                    "data": None,
                    "pre_error": str(exc),
                })
                continue
            except (CopyImportError, OSError):
                unavailable.append({"catalog_ref": "", "status": "inaccessible", "reason": "No se pudo leer un archivo de origen."})
                continue
            inputs.append({
                "kind": file_kind,
                "file_kind": file_kind,
                "catalog_ref": "",
                "data": data,
                "pre_error": None,
            })
        return inputs, unavailable

    assert catalog is not None
    options = catalog.options()
    for ref, info in options.items():
        if not include_pairs and not info.get("standalone"):
            continue
        if not info.get("available"):
            unavailable.append({
                "catalog_ref": ref,
                "status": str(info.get("pdf_status") or "inaccessible"),
                "reason": "El PDF registrado en el catálogo no está disponible.",
            })
            continue
        try:
            data = catalog.pdf(ref, allow_original=True)
        except (CatalogError, FileNotFoundError, OSError):
            unavailable.append({
                "catalog_ref": ref,
                "status": "inaccessible",
                "reason": "No se pudo leer el PDF registrado en el catálogo.",
            })
            continue
        inputs.append({
            "kind": "local_catalog",
            "file_kind": "pdf",
            "catalog_ref": ref,
            "data": data,
            "pre_error": None,
        })
    return inputs, unavailable


def _source_metadata(
    *,
    kind: str,
    content_sha256: str,
    text_sha256: str,
    catalog_ref: str,
    review_status: str,
    reasons: list[str],
    warnings: list[str],
) -> dict:
    return {
        "kind": kind if kind in ("pdf", "docx", "local_catalog") else "pdf",
        "content_sha256": content_sha256,
        "text_sha256": text_sha256,
        "catalog_ref": catalog_ref if is_local_cv(catalog_ref) else "",
        "review_status": review_status,
        "reasons": _sanitize_static_messages(reasons),
        "warnings": _sanitize_static_messages(warnings),
        "import_version": _IMPORT_VERSION,
    }


def _reconcile_existing_by_source(records: list[dict]) -> dict[str, dict]:
    by_sha: dict[str, dict] = {}
    for record in records:
        source = record.get("source")
        if isinstance(source, dict):
            sha = source.get("content_sha256")
            if isinstance(sha, str) and _SHA256_RE.fullmatch(sha) and sha not in by_sha:
                by_sha[sha] = record
    return by_sha


def _summarize_manifest(manifest: dict, *, last_run: dict | None = None) -> dict:
    counts = {
        "total_items": len(manifest["items"]),
        "linked": 0,
        "confirmed": 0,
        "needs_review": 0,
        "failed": 0,
        "recoverable_text_saved": 0,
        "unmapped_text_present": 0,
        "unavailable_refs": len(manifest.get("unavailable_refs", [])),
    }
    items_summary: list[dict] = []
    for sha in sorted(manifest["items"]):
        item = manifest["items"][sha]
        status = item.get("status", "failed")
        if status in counts:
            counts[status] += 1
        if item.get("recoverable_text_saved"):
            counts["recoverable_text_saved"] += 1
        if item.get("unmapped_text_present"):
            counts["unmapped_text_present"] += 1
        items_summary.append({
            "content_sha256": sha,
            "content_id": sha[:12],
            "text_sha256": item.get("text_sha256", ""),
            "kind": item.get("kind", ""),
            "file_kind": item.get("file_kind", ""),
            "catalog_refs": list(item.get("catalog_refs", [])),
            "status": status,
            "correspondence": item.get("correspondence", ""),
            "profile_id": item.get("profile_id", ""),
            "matched_code": item.get("matched_code", ""),
            "candidate_codes": list(item.get("candidate_codes", [])),
            "candidate_profile_ids": list(item.get("candidate_profile_ids", [])),
            "recoverable_text_saved": bool(item.get("recoverable_text_saved")),
            "unmapped_text_present": bool(item.get("unmapped_text_present")),
            "snapshot_saved": bool(item.get("snapshot_saved")),
            "duplicate_hits": int(item.get("duplicate_hits", 0)),
            "warnings": list(item.get("warnings", [])),
            "reasons": list(item.get("reasons", [])),
        })
    result = {"counts": counts, "items": items_summary}
    if last_run is not None:
        result["run"] = deepcopy(last_run)
    return result


def import_originals_to_copy(
    copy_dir: Path | str,
    *,
    source_dir: Path | str | None = None,
    catalog: LocalCatalog | None = None,
    include_pairs: bool = False,
    snapshot_originals: bool = False,
    retry_failed: bool = True,
) -> dict:
    """Import originals into an isolated private copy without touching sources.

    Returns a non-PII summary dict with aggregated counts and per-item status.
    """
    inputs, unavailable = _collect_inputs(
        source_dir=source_dir,
        catalog=catalog,
        include_pairs=include_pairs,
    )
    paths = _copy_paths(copy_dir)
    manager = ProfileManager(paths["profiles"])

    run_stats = {
        "run_id": secrets.token_hex(6),
        "total_seen": len(inputs),
        "created": 0,
        "reused": 0,
        "duplicate_originals": 0,
        "needs_review": 0,
        "failed": 0,
        "unavailable_refs": len(unavailable),
    }

    with _manifest_lock(copy_dir):
        manifest = _read_manifest_unlocked(copy_dir)
        manifest["unavailable_refs"] = unavailable

        state = manager.snapshot()
        store_version = state["version"]
        all_records = state["profiles"]
        linked_by_sha = _reconcile_existing_by_source(all_records)

        # Adopt any profile created before a prior crash that missed manifest checkpointing.
        for sha, record in linked_by_sha.items():
            if sha not in manifest["items"]:
                src = record["source"]
                file_kind = "docx" if src.get("kind") == "docx" else "pdf"
                snap_name = f"{sha}.{file_kind}"
                snap_exists = (paths["originals"] / snap_name).exists()
                manifest["items"][sha] = {
                    "content_sha256": sha,
                    "text_sha256": src.get("text_sha256", ""),
                    "kind": src.get("kind", "pdf"),
                    "file_kind": file_kind,
                    "byte_size": 0,
                    "hash_is_content": True,
                    "snapshot_saved": snap_exists,
                    "snapshot_file": snap_name if snap_exists else "",
                    "catalog_refs": [src["catalog_ref"]] if src.get("catalog_ref") else [],
                    "status": "confirmed" if src.get("review_status") == "confirmed" else "linked",
                    "correspondence": "confirmed_new" if src.get("review_status") == "confirmed" else "existing_source",
                    "profile_id": record["id"],
                    "matched_code": (record.get("profile") or {}).get("code", ""),
                    "candidate_codes": [(record.get("profile") or {}).get("code", "")] if (record.get("profile") or {}).get("code") else [],
                    "candidate_profile_ids": [record["id"]],
                    "recoverable_text_saved": (paths["drafts"] / f"{sha}.txt").is_file() and (paths["drafts"] / f"{sha}.json").is_file(),
                    "unmapped_text_present": False,
                    "duplicate_hits": 0,
                    "warnings": list(src.get("warnings", [])),
                    "reasons": ["Vínculo recuperado desde el almacenamiento de perfiles."],
                }

        # Existing normalized text fingerprints across already-tracked items.
        known_text_owners: dict[str, set[str]] = {}
        for sha, item in manifest["items"].items():
            tsha = item.get("text_sha256", "")
            if tsha and item.get("status") != "failed":
                known_text_owners.setdefault(tsha, set()).add(sha)

        # First pass: deduplicate exact bytes within this batch and extract new items
        # so text-collision checks are completely order-independent.
        seen_in_batch: set[str] = set()
        new_candidates: list[dict] = []

        for entry in inputs:
            data = entry["data"]
            cat_ref = entry["catalog_ref"]
            if data is None:
                # Oversized/unreadable before reading bytes: record synthetic failed entry keyed by message+index.
                pseudo_sha = _sha256_bytes(f"pre-error:{entry['file_kind']}:{cat_ref}:{entry['pre_error']}".encode("utf-8"))
                manifest["items"][pseudo_sha] = {
                    "content_sha256": pseudo_sha,
                    "text_sha256": "",
                    "kind": entry["kind"],
                    "file_kind": entry["file_kind"],
                    "byte_size": 0,
                    "hash_is_content": False,
                    "snapshot_saved": False,
                    "snapshot_file": "",
                    "catalog_refs": [cat_ref] if cat_ref else [],
                    "status": "failed",
                    "correspondence": "extraction_failed",
                    "profile_id": "",
                    "matched_code": "",
                    "candidate_codes": [],
                    "candidate_profile_ids": [],
                    "recoverable_text_saved": False,
                    "unmapped_text_present": False,
                    "duplicate_hits": 0,
                    "warnings": [],
                    "reasons": _sanitize_static_messages([entry["pre_error"] or "No se pudo leer el archivo."]),
                }
                run_stats["failed"] += 1
                continue

            content_sha = _sha256_bytes(data)
            if content_sha in seen_in_batch:
                item = manifest["items"].get(content_sha)
                if item is not None:
                    item["duplicate_hits"] = int(item.get("duplicate_hits", 0)) + 1
                    if cat_ref and cat_ref not in item["catalog_refs"]:
                        item["catalog_refs"].append(cat_ref)
                else:
                    for pending in new_candidates:
                        if pending["content_sha256"] == content_sha:
                            pending["duplicate_hits"] += 1
                            if cat_ref and cat_ref not in pending["catalog_refs"]:
                                pending["catalog_refs"].append(cat_ref)
                            break
                run_stats["duplicate_originals"] += 1
                continue
            seen_in_batch.add(content_sha)

            snap_file = ""
            if snapshot_originals:
                snap_file = _save_original_snapshot(copy_dir, content_sha, entry["file_kind"], data)

            existing_item = manifest["items"].get(content_sha)
            existing_record = linked_by_sha.get(content_sha)
            if existing_record is not None or (
                existing_item is not None
                and (existing_item.get("status") != "failed" or not retry_failed)
            ):
                if existing_item is not None:
                    if cat_ref and cat_ref not in existing_item["catalog_refs"]:
                        existing_item["catalog_refs"].append(cat_ref)
                    if snapshot_originals and snap_file:
                        existing_item["snapshot_saved"] = True
                        existing_item["snapshot_file"] = snap_file
                    if existing_record is not None:
                        _reconcile_manifest_item_from_record(existing_item, existing_record)
                run_stats["reused"] += 1
                continue

            try:
                draft = importer.import_cv(data, kind=entry["file_kind"])
            except importer.CVImportError as exc:
                manifest["items"][content_sha] = {
                    "content_sha256": content_sha,
                    "text_sha256": "",
                    "kind": entry["kind"],
                    "file_kind": entry["file_kind"],
                    "byte_size": len(data),
                    "hash_is_content": True,
                    "snapshot_saved": bool(snap_file),
                    "snapshot_file": snap_file,
                    "catalog_refs": [cat_ref] if cat_ref else [],
                    "status": "failed",
                    "correspondence": "extraction_failed",
                    "profile_id": "",
                    "matched_code": "",
                    "candidate_codes": [],
                    "candidate_profile_ids": [],
                    "recoverable_text_saved": False,
                    "unmapped_text_present": False,
                    "duplicate_hits": 0,
                    "warnings": [],
                    "reasons": _sanitize_static_messages([str(exc)]),
                }
                run_stats["failed"] += 1
                _write_manifest_unlocked(copy_dir, manifest)
                continue

            text_sha = _text_sha256(draft.text)
            _save_draft_files(copy_dir, content_sha, draft)
            new_candidates.append({
                "content_sha256": content_sha,
                "text_sha256": text_sha,
                "kind": entry["kind"],
                "file_kind": entry["file_kind"],
                "byte_size": len(data),
                "snapshot_saved": bool(snap_file),
                "snapshot_file": snap_file,
                "catalog_refs": [cat_ref] if cat_ref else [],
                "duplicate_hits": 0,
                "draft": draft,
            })

        # Map all text hashes across existing items + new items for order-independent collision detection.
        batch_text_owners: dict[str, set[str]] = {
            tsha: set(shas) for tsha, shas in known_text_owners.items()
        }
        for cand in new_candidates:
            if cand["text_sha256"]:
                batch_text_owners.setdefault(cand["text_sha256"], set()).add(cand["content_sha256"])

        # Second pass: classify and persist deterministically.
        for cand in sorted(new_candidates, key=lambda item: item["content_sha256"]):
            content_sha = cand["content_sha256"]
            text_sha = cand["text_sha256"]
            draft = cand["draft"]
            contact = _normalize_contact(draft.contact)
            unmapped = _has_unmapped_sections(draft)
            warnings = list(draft.warnings)
            reasons: list[str] = []

            if unmapped:
                warnings.append(
                    "El documento contiene secciones no estructuradas o extensas; se conservó el texto completo en el borrador privado."
                )

            ambiguous_contact = _ambiguous_contact_warnings(draft.warnings)
            missing_required = [field for field in ("nombre", "email") if not contact.get(field)]
            email_invalid = bool(contact.get("email")) and not _EMAIL_RE.fullmatch(contact["email"])

            matched_code, candidate_codes, code_reason = classify_content(draft)
            unlinked_matches = _matching_unlinked_profiles(draft, contact, all_records)
            text_peers = sorted(sha for sha in batch_text_owners.get(text_sha, set()) if sha != content_sha) if text_sha else []
            peer_profile_ids = sorted({
                manifest["items"][peer]["profile_id"]
                for peer in text_peers
                if peer in manifest["items"] and manifest["items"][peer].get("profile_id")
            })

            correspondence = "content_matched"
            needs_review = False

            if text_peers:
                needs_review = True
                correspondence = "text_collision"
                reasons.append(
                    "El texto extraído coincide con otro documento distinto; revisá manualmente sin fusionar ni duplicar."
                )
            elif unlinked_matches:
                needs_review = True
                correspondence = "existing_profile_match"
                reasons.append(
                    "Hay perfiles existentes sin vínculo cuyo contenido coincide; confirmá la correspondencia manualmente."
                )
            elif ambiguous_contact:
                needs_review = True
                correspondence = "ambiguous_contact"
                reasons.extend(ambiguous_contact)
            elif missing_required or email_invalid:
                needs_review = True
                correspondence = "missing_contact"
                if missing_required:
                    reasons.append("Faltan datos de contacto obligatorios en el borrador: " + ", ".join(missing_required) + ".")
                if email_invalid:
                    reasons.append("El correo detectado no tiene un formato válido.")
            elif matched_code is None:
                needs_review = True
                correspondence = code_reason
                if code_reason == "ambiguous_code":
                    reasons.append("El contenido coincide con más de un perfil del catálogo; elegí el perfil correcto.")
                else:
                    reasons.append("No se identificó un perfil del catálogo a partir del contenido.")

            if needs_review:
                manifest["items"][content_sha] = {
                    "content_sha256": content_sha,
                    "text_sha256": text_sha,
                    "kind": cand["kind"],
                    "file_kind": cand["file_kind"],
                    "byte_size": cand["byte_size"],
                    "hash_is_content": True,
                    "snapshot_saved": cand["snapshot_saved"],
                    "snapshot_file": cand["snapshot_file"],
                    "catalog_refs": cand["catalog_refs"],
                    "status": "needs_review",
                    "correspondence": correspondence,
                    "profile_id": "",
                    "matched_code": "",
                    "candidate_codes": candidate_codes,
                    "candidate_profile_ids": sorted(set(unlinked_matches) | set(peer_profile_ids)),
                    "recoverable_text_saved": True,
                    "unmapped_text_present": unmapped,
                    "duplicate_hits": cand["duplicate_hits"],
                    "warnings": _sanitize_static_messages(warnings),
                    "reasons": _sanitize_static_messages(reasons),
                }
                run_stats["needs_review"] += 1
                _write_manifest_unlocked(copy_dir, manifest)
                continue

            assert matched_code is not None
            profile_title = str(draft.profile.get("title") or "").strip()
            if not profile_title:
                profile_title = profiles._TITLES[matched_code]
                warnings.append("Título tomado del perfil coincidente por contenido; revisalo antes de postularte.")

            profile_payload = {
                "code": matched_code,
                "title": profile_title,
                "summary": str(draft.profile.get("summary") or ""),
                "skills": list(draft.profile.get("skills") or []),
                "idiomas": str(draft.profile.get("idiomas") or ""),
                "show_portfolio": bool(contact.get("portfolio")),
                "show_github": bool(contact.get("github")),
            }
            non_trivial_warnings = [w for w in warnings if w not in _INFORMATIONAL_WARNINGS]
            review_status = "needs_review" if (unmapped or non_trivial_warnings) else "linked"
            source_meta = _source_metadata(
                kind=cand["kind"],
                content_sha256=content_sha,
                text_sha256=text_sha,
                catalog_ref=cand["catalog_refs"][0] if cand["catalog_refs"] else "",
                review_status=review_status,
                reasons=["Correspondencia por contenido."],
                warnings=warnings,
            )
            display_name = f"{profiles._TITLES[matched_code]} · {content_sha[:8]}"

            created = None
            reused_on_conflict = None
            validation_exc: ManagerError | None = None
            version_conflict_persisted = False
            for _attempt in range(3):
                try:
                    created = manager.create_profile(
                        display_name,
                        profile_payload,
                        expected_version=store_version,
                        independent_contact=contact,
                        source=source_meta,
                    )
                    break
                except VersionConflict:
                    state = manager.snapshot()
                    store_version = state["version"]
                    all_records = state["profiles"]
                    linked_by_sha = _reconcile_existing_by_source(all_records)
                    if content_sha in linked_by_sha:
                        reused_on_conflict = linked_by_sha[content_sha]
                        break
                    version_conflict_persisted = True
                    continue
                except ManagerError as exc:
                    state = manager.snapshot()
                    store_version = state["version"]
                    all_records = state["profiles"]
                    linked_by_sha = _reconcile_existing_by_source(all_records)
                    if content_sha in linked_by_sha:
                        reused_on_conflict = linked_by_sha[content_sha]
                        break
                    validation_exc = exc
                    break

            if reused_on_conflict is not None:
                item = manifest["items"].setdefault(content_sha, {
                    "content_sha256": content_sha,
                    "text_sha256": text_sha,
                    "kind": cand["kind"],
                    "file_kind": cand["file_kind"],
                    "byte_size": cand["byte_size"],
                    "hash_is_content": True,
                    "snapshot_saved": cand["snapshot_saved"],
                    "snapshot_file": cand["snapshot_file"],
                    "catalog_refs": cand["catalog_refs"],
                    "status": "linked",
                    "correspondence": "existing_source",
                    "profile_id": reused_on_conflict["id"],
                    "matched_code": (reused_on_conflict.get("profile") or {}).get("code", ""),
                    "candidate_codes": [],
                    "candidate_profile_ids": [],
                    "recoverable_text_saved": True,
                    "unmapped_text_present": unmapped,
                    "duplicate_hits": cand["duplicate_hits"],
                    "warnings": _sanitize_static_messages(warnings),
                    "reasons": [],
                })
                _reconcile_manifest_item_from_record(item, reused_on_conflict)
                run_stats["reused"] += 1
                _write_manifest_unlocked(copy_dir, manifest)
                continue

            if created is None:
                if validation_exc is None and version_conflict_persisted:
                    manifest["items"][content_sha] = {
                        "content_sha256": content_sha,
                        "text_sha256": text_sha,
                        "kind": cand["kind"],
                        "file_kind": cand["file_kind"],
                        "byte_size": cand["byte_size"],
                        "hash_is_content": True,
                        "snapshot_saved": cand["snapshot_saved"],
                        "snapshot_file": cand["snapshot_file"],
                        "catalog_refs": cand["catalog_refs"],
                        "status": "failed",
                        "correspondence": "version_conflict",
                        "profile_id": "",
                        "matched_code": matched_code,
                        "candidate_codes": candidate_codes,
                        "candidate_profile_ids": [],
                        "recoverable_text_saved": True,
                        "unmapped_text_present": unmapped,
                        "duplicate_hits": cand["duplicate_hits"],
                        "warnings": _sanitize_static_messages(warnings),
                        "reasons": _sanitize_static_messages(["Conflicto transitorio de versión al guardar el perfil; reintentá la importación."]),
                    }
                    run_stats["failed"] += 1
                    _write_manifest_unlocked(copy_dir, manifest)
                    continue
                manifest["items"][content_sha] = {
                    "content_sha256": content_sha,
                    "text_sha256": text_sha,
                    "kind": cand["kind"],
                    "file_kind": cand["file_kind"],
                    "byte_size": cand["byte_size"],
                    "hash_is_content": True,
                    "snapshot_saved": cand["snapshot_saved"],
                    "snapshot_file": cand["snapshot_file"],
                    "catalog_refs": cand["catalog_refs"],
                    "status": "needs_review",
                    "correspondence": "validation_error",
                    "profile_id": "",
                    "matched_code": matched_code,
                    "candidate_codes": candidate_codes,
                    "candidate_profile_ids": [],
                    "recoverable_text_saved": True,
                    "unmapped_text_present": unmapped,
                    "duplicate_hits": cand["duplicate_hits"],
                    "warnings": _sanitize_static_messages(warnings),
                    "reasons": _sanitize_static_messages([str(validation_exc) or "Los datos extraídos no pasaron la validación del perfil."]),
                }
                run_stats["needs_review"] += 1
                _write_manifest_unlocked(copy_dir, manifest)
                continue

            store_version = created["store_version"]
            all_records.append(created)
            linked_by_sha[content_sha] = created

            manifest["items"][content_sha] = {
                "content_sha256": content_sha,
                "text_sha256": text_sha,
                "kind": cand["kind"],
                "file_kind": cand["file_kind"],
                "byte_size": cand["byte_size"],
                "hash_is_content": True,
                "snapshot_saved": cand["snapshot_saved"],
                "snapshot_file": cand["snapshot_file"],
                "catalog_refs": cand["catalog_refs"],
                "status": "linked",
                "correspondence": "content_matched",
                "profile_id": created["id"],
                "matched_code": matched_code,
                "candidate_codes": [matched_code],
                "candidate_profile_ids": [created["id"]],
                "recoverable_text_saved": True,
                "unmapped_text_present": unmapped,
                "duplicate_hits": cand["duplicate_hits"],
                "warnings": _sanitize_static_messages(warnings),
                "reasons": _sanitize_static_messages(["Perfil editable creado con correspondencia por contenido."]),
            }
            run_stats["created"] += 1
            _write_manifest_unlocked(copy_dir, manifest)

        manifest["runs"].append(run_stats)
        _write_manifest_unlocked(copy_dir, manifest)
        return _summarize_manifest(manifest, last_run=run_stats)


def read_review_draft(copy_dir: Path | str, content_sha256: str) -> dict:
    """Return the private recoverable text and extracted suggestions for one item."""
    if not _SHA256_RE.fullmatch(content_sha256):
        raise CopyImportError("La huella SHA-256 indicada es inválida.")
    paths = _copy_paths(copy_dir)
    text_path = paths["drafts"] / f"{content_sha256}.txt"
    meta_path = paths["drafts"] / f"{content_sha256}.json"
    if not text_path.is_file():
        raise CopyImportError("No hay borrador recuperable guardado para esa huella.")
    text = _read_private_bytes(text_path, limit=importer.MAX_TEXT_CHARS * 4).decode("utf-8")
    meta = {}
    if meta_path.is_file():
        meta = json.loads(_read_private_bytes(meta_path, limit=256 * 1024))
    return {
        "content_sha256": content_sha256,
        "text": text,
        "text_sha256": _text_sha256(text),
        "suggested_contact": meta.get("suggested_contact", {}),
        "suggested_profile": meta.get("suggested_profile", {}),
        "warnings": meta.get("warnings", []),
    }


def list_review_items(copy_dir: Path | str) -> list[dict]:
    """Return non-PII summary entries for items pending explicit review."""
    with _manifest_lock(copy_dir):
        manifest = _read_manifest_unlocked(copy_dir)
    summary = _summarize_manifest(manifest)
    return [item for item in summary["items"] if item["status"] == "needs_review"]


def confirm_review(
    copy_dir: Path | str,
    content_sha256: str,
    *,
    link_profile_id: str | None = None,
    code: str | None = None,
    name: str | None = None,
    contact: dict | None = None,
    profile_overrides: dict | None = None,
) -> dict:
    """Explicitly resolve a pending review item without guessing or duplicating."""
    if not _SHA256_RE.fullmatch(content_sha256):
        raise CopyImportError("La huella SHA-256 indicada es inválida.")
    if bool(link_profile_id) == bool(code):
        raise CopyImportError("Indicá o bien un perfil existente (--link-profile-id) o un código nuevo (--code).")

    paths = _copy_paths(copy_dir)
    manager = ProfileManager(paths["profiles"])

    with _manifest_lock(copy_dir):
        manifest = _read_manifest_unlocked(copy_dir)
        item = manifest["items"].get(content_sha256)
        if item is None:
            raise CopyImportError("No existe un documento importado con esa huella.")
        if item.get("status") == "failed":
            raise CopyImportError("Un documento con error de extracción no se puede confirmar sin texto válido.")

        state = manager.snapshot()
        store_version = state["version"]
        records_by_id = {rec["id"]: rec for rec in state["profiles"]}
        linked_by_sha = _reconcile_existing_by_source(state["profiles"])

        source_meta = _source_metadata(
            kind=item.get("kind", "pdf"),
            content_sha256=content_sha256,
            text_sha256=item.get("text_sha256", ""),
            catalog_ref=item["catalog_refs"][0] if item.get("catalog_refs") else "",
            review_status="confirmed",
            reasons=["Correspondencia confirmada explícitamente en revisión."],
            warnings=item.get("warnings", []),
        )

        # Idempotent reconciliation if the profile link already exists in ProfileManager
        # (e.g. crash before manifest checkpoint or an import run between retries).
        existing_record = linked_by_sha.get(content_sha256)
        item_pid = item.get("profile_id", "")
        if existing_record is not None or item_pid:
            if existing_record is None:
                target_rec = records_by_id.get(item_pid)
                if target_rec is None:
                    raise CopyImportError("El vínculo registrado en el manifiesto no coincide con el perfil.")
                target_src = target_rec.get("source")
                if target_src and target_src.get("content_sha256") != content_sha256:
                    raise CopyImportError("El perfil elegido ya está vinculado a otro documento original.")
                existing_record = target_rec
            elif item_pid and item_pid != existing_record["id"]:
                raise CopyImportError("El vínculo registrado en el manifiesto no coincide con el perfil.")

            existing_code = (existing_record.get("profile") or {}).get("code", "")
            if link_profile_id and existing_record["id"] != link_profile_id:
                raise CopyImportError("Ese documento ya está vinculado a otro perfil editable.")
            if code and existing_code != code:
                raise CopyImportError("Ese documento ya está vinculado a un perfil con otro código.")

            if item.get("status") == "linked":
                raise CopyImportError("Ese documento ya está vinculado a un perfil editable.")

            existing_src = existing_record.get("source")
            if not existing_src or existing_src.get("review_status") != "confirmed":
                try:
                    existing_record = manager.set_profile_source(
                        existing_record["id"], source_meta, expected_version=store_version
                    )
                except (ManagerError, VersionConflict) as exc:
                    raise CopyImportError(str(exc)) from None

            mode = "confirmed_existing" if link_profile_id else (
                "confirmed_existing" if item.get("correspondence") == "confirmed_existing" else "confirmed_new"
            )
            _reconcile_manifest_item_from_record(item, existing_record, confirmed_mode=mode)
            if link_profile_id:
                item["reasons"] = ["Vinculado manualmente a un perfil existente."]
            else:
                item["reasons"] = ["Perfil editable creado y confirmado explícitamente en revisión."]
            _write_manifest_unlocked(copy_dir, manifest)
            return _summarize_manifest(manifest)

        draft_data = read_review_draft(copy_dir, content_sha256) if item.get("recoverable_text_saved") else None

        if link_profile_id:
            target = manager.get_profile(link_profile_id)
            existing_src = target.get("source")
            if existing_src and existing_src.get("content_sha256") != content_sha256:
                raise CopyImportError("El perfil elegido ya está vinculado a otro documento original.")
            try:
                updated = manager.set_profile_source(link_profile_id, source_meta, expected_version=store_version)
            except (ManagerError, VersionConflict) as exc:
                raise CopyImportError(str(exc)) from None
            _reconcile_manifest_item_from_record(item, updated, confirmed_mode="confirmed_existing")
            item["reasons"] = ["Vinculado manualmente a un perfil existente."]
            _write_manifest_unlocked(copy_dir, manifest)
            return _summarize_manifest(manifest)

        assert code is not None
        if code not in profiles._TITLES:
            raise CopyImportError("El código de perfil indicado no existe en el catálogo.")
        chosen_contact = _normalize_contact(contact if contact is not None else (draft_data or {}).get("suggested_contact", {}))
        base_profile = deepcopy((draft_data or {}).get("suggested_profile", {}))
        if profile_overrides:
            base_profile.update(deepcopy(profile_overrides))
        base_profile["code"] = code
        base_profile.setdefault("title", profiles._TITLES[code])
        if not str(base_profile.get("title") or "").strip():
            base_profile["title"] = profiles._TITLES[code]
        display_name = name or f"{profiles._TITLES[code]} · {content_sha256[:8]}"

        try:
            created = manager.create_profile(
                display_name,
                base_profile,
                expected_version=store_version,
                independent_contact=chosen_contact,
                source=source_meta,
            )
        except (ManagerError, VersionConflict) as exc:
            raise CopyImportError(str(exc)) from None

        _reconcile_manifest_item_from_record(item, created, confirmed_mode="confirmed_new")
        item["reasons"] = ["Perfil editable creado y confirmado explícitamente en revisión."]
        _write_manifest_unlocked(copy_dir, manifest)
        return _summarize_manifest(manifest)


def get_copy_status(copy_dir: Path | str) -> dict:
    """Return the current non-PII manifest status without modifying files."""
    paths = _copy_paths(copy_dir)
    if not paths["manifest"].exists():
        return _summarize_manifest(_empty_manifest())
    with _manifest_lock(copy_dir):
        manifest = _read_manifest_unlocked(copy_dir)
    return _summarize_manifest(manifest)


def verify_copy(
    copy_dir: Path | str,
    *,
    source_dir: Path | str | None = None,
    catalog: LocalCatalog | None = None,
    include_pairs: bool = False,
) -> dict:
    """Verify manifest links, permissions, drafts, snapshots and intact originals.

    Strictly read-only: never creates ``copy_dir`` or lock/state files.
    """
    paths = _copy_paths(copy_dir)
    copy_exists = paths["base"].is_dir() and not paths["base"].is_symlink()
    manifest_present = copy_exists and paths["manifest"].is_file() and not paths["manifest"].is_symlink()
    if not copy_exists or not manifest_present:
        return {
            "ok": False,
            "copy_exists": copy_exists,
            "manifest_present": manifest_present,
            "manifest_valid": False,
            "permissions_ok": False,
            "profiles_total": 0,
            "default_id": "",
            "duplicate_profile_links": [],
            "broken_links": [],
            "missing_drafts": [],
            "corrupted_snapshots": [],
            "originals_checked": False,
            "originals_intact": 0,
            "originals_missing": 0,
            "originals_unavailable": 0,
        }

    permissions_ok = True
    for dir_path in (paths["base"], paths["drafts"], paths["originals"]):
        if dir_path.exists() and (dir_path.is_symlink() or not _private_mode(dir_path.lstat().st_mode)):
            permissions_ok = False
    for file_path in (paths["profiles"], paths["manifest"]):
        if file_path.exists() and (file_path.is_symlink() or not _private_mode(file_path.lstat().st_mode)):
            permissions_ok = False

    try:
        manifest = _read_manifest_unlocked(copy_dir)
    except CopyImportError:
        return {
            "ok": False,
            "copy_exists": True,
            "manifest_present": True,
            "manifest_valid": False,
            "permissions_ok": permissions_ok,
            "profiles_total": 0,
            "default_id": "",
            "duplicate_profile_links": [],
            "broken_links": [],
            "missing_drafts": [],
            "corrupted_snapshots": [],
            "originals_checked": False,
            "originals_intact": 0,
            "originals_missing": 0,
            "originals_unavailable": 0,
        }

    manager = ProfileManager(paths["profiles"])
    try:
        state = manager.snapshot()
    except ManagerError:
        return {
            "ok": False,
            "copy_exists": True,
            "manifest_present": True,
            "manifest_valid": True,
            "permissions_ok": False,
            "profiles_total": 0,
            "default_id": "",
            "duplicate_profile_links": [],
            "broken_links": ["profiles_store_invalid"],
            "missing_drafts": [],
            "corrupted_snapshots": [],
            "originals_checked": False,
            "originals_intact": 0,
            "originals_missing": 0,
            "originals_unavailable": 0,
        }
    profiles_by_id = {rec["id"]: rec for rec in state["profiles"]}

    # Check duplicate content_sha256 among ProfileManager records.
    sha_to_profiles: dict[str, list[str]] = {}
    for rec in state["profiles"]:
        src = rec.get("source")
        if isinstance(src, dict) and src.get("content_sha256"):
            sha_to_profiles.setdefault(src["content_sha256"], []).append(rec["id"])
    duplicate_profile_links = sorted(sha for sha, ids in sha_to_profiles.items() if len(ids) > 1)

    # Bidirectional link verification (manifest <-> ProfileManager).
    broken_links_set: set[str] = set()
    missing_drafts: list[str] = []
    corrupted_snapshots_set: set[str] = set()

    for sha, item in manifest["items"].items():
        status = item.get("status", "")
        pid = item.get("profile_id", "")
        if status in ("linked", "confirmed") and not pid:
            broken_links_set.add(sha)
        elif pid:
            rec = profiles_by_id.get(pid)
            src = rec.get("source") if rec else None
            if rec is None or not isinstance(src, dict) or src.get("content_sha256") != sha:
                broken_links_set.add(sha)

        if item.get("recoverable_text_saved"):
            txt_path = paths["drafts"] / f"{sha}.txt"
            json_path = paths["drafts"] / f"{sha}.json"
            if not _is_regular_private_file(txt_path) or not _is_regular_private_file(json_path):
                missing_drafts.append(sha)
            else:
                try:
                    raw_txt = _read_private_bytes(txt_path, limit=importer.MAX_TEXT_CHARS * 4).decode("utf-8")
                    meta = json.loads(_read_private_bytes(json_path, limit=256 * 1024))
                    if (
                        not isinstance(meta, dict)
                        or meta.get("content_sha256") != sha
                        or (meta.get("text_sha256") and meta.get("text_sha256") != _text_sha256(raw_txt))
                    ):
                        missing_drafts.append(sha)
                except (CopyImportError, UnicodeError, json.JSONDecodeError):
                    missing_drafts.append(sha)

        if item.get("snapshot_saved"):
            file_kind = item.get("file_kind", "")
            expected_name = item.get("snapshot_file") or f"{sha}.{file_kind}"
            if expected_name not in (f"{sha}.pdf", f"{sha}.docx"):
                corrupted_snapshots_set.add(sha)
            else:
                snap_path = paths["originals"] / expected_name
                if not _is_regular_private_file(snap_path):
                    corrupted_snapshots_set.add(sha)
                else:
                    try:
                        snap_bytes = _read_private_bytes(
                            snap_path, limit=max(importer.MAX_PDF_BYTES, importer.MAX_DOCX_BYTES)
                        )
                        if _sha256_bytes(snap_bytes) != sha:
                            corrupted_snapshots_set.add(sha)
                    except CopyImportError:
                        corrupted_snapshots_set.add(sha)

    # Reverse link check: every ProfileManager record with a source sha must match manifest.
    for rec in state["profiles"]:
        src = rec.get("source")
        if isinstance(src, dict) and src.get("content_sha256"):
            src_sha = src["content_sha256"]
            m_item = manifest["items"].get(src_sha)
            if m_item is None or m_item.get("profile_id") != rec["id"]:
                broken_links_set.add(src_sha)

    # Also validate any existing snapshot files in copy/originals/ (covers legacy manifests
    # written before snapshot_saved was tracked).
    if paths["originals"].is_dir() and not paths["originals"].is_symlink():
        for snap_entry in sorted(paths["originals"].iterdir(), key=lambda p: p.name):
            match = re.fullmatch(r"([0-9a-f]{64})\.(pdf|docx)", snap_entry.name)
            if not match:
                continue
            snap_sha = match.group(1)
            if not _is_regular_private_file(snap_entry):
                corrupted_snapshots_set.add(snap_sha)
                continue
            try:
                snap_bytes = _read_private_bytes(
                    snap_entry, limit=max(importer.MAX_PDF_BYTES, importer.MAX_DOCX_BYTES)
                )
                if _sha256_bytes(snap_bytes) != snap_sha:
                    corrupted_snapshots_set.add(snap_sha)
            except CopyImportError:
                corrupted_snapshots_set.add(snap_sha)

    broken_links = sorted(broken_links_set)
    corrupted_snapshots = sorted(corrupted_snapshots_set)
    missing_drafts = sorted(set(missing_drafts))

    originals_intact = 0
    originals_missing = 0
    originals_changed = 0
    originals_checked = False
    if source_dir is not None or catalog is not None:
        originals_checked = True
        inputs, unavailable = _collect_inputs(source_dir=source_dir, catalog=catalog, include_pairs=include_pairs)
        current_shas = {_sha256_bytes(entry["data"]) for entry in inputs if entry["data"] is not None}
        expected_shas = {
            sha for sha, item in manifest["items"].items()
            if _item_hash_is_content(item)
        }
        originals_intact = len(expected_shas & current_shas)
        originals_missing = len(expected_shas - current_shas)
        originals_changed = len(unavailable)

    ok = (
        permissions_ok
        and not duplicate_profile_links
        and not broken_links
        and not missing_drafts
        and not corrupted_snapshots
        and (not originals_checked or (originals_missing == 0 and originals_changed == 0))
    )
    return {
        "ok": ok,
        "copy_exists": True,
        "manifest_present": True,
        "manifest_valid": True,
        "permissions_ok": permissions_ok,
        "profiles_total": len(state["profiles"]),
        "default_id": state["default_id"] or "",
        "duplicate_profile_links": duplicate_profile_links,
        "broken_links": broken_links,
        "missing_drafts": missing_drafts,
        "corrupted_snapshots": corrupted_snapshots,
        "originals_checked": originals_checked,
        "originals_intact": originals_intact,
        "originals_missing": originals_missing,
        "originals_unavailable": originals_changed,
    }


def compile_profile_pdf(copy_dir: Path | str, profile_id: str, *, output_pdf: Path | str | None = None) -> bytes:
    """Compile one editable profile from the copy store using real Typst."""
    paths = _copy_paths(copy_dir)
    manager = ProfileManager(paths["profiles"])
    render_data = manager.get_render_data(profile_id)
    pdf_bytes = asyncio.run(
        builder.compilar_cv_dinamico(
            nombre_empresa="",
            keywords=[],
            render_data=render_data,
        )
    )
    if output_pdf is not None:
        out_path = Path(output_pdf).expanduser().absolute()
        out_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=f".{out_path.name}.", suffix=".tmp", dir=out_path.parent)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb") as handle:
                handle.write(pdf_bytes)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, out_path)
        except OSError as exc:
            try:
                os.unlink(tmp_name)
            except FileNotFoundError:
                pass
            raise CopyImportError("No se pudo guardar el PDF compilado.") from exc
    return pdf_bytes


def _load_json_arg(path: str | None) -> dict | None:
    if not path:
        return None
    raw = Path(path).expanduser().read_bytes()
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise CopyImportError("El archivo JSON indicado debe contener un objeto.")
    return data


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="python -m jobbot.cv.copy_import",
        description="Importación local reproducible en copia con identidad por contenido y revisión explícita.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    imp = sub.add_parser("import", help="Importar originales a una copia privada sin modificarlos")
    imp.add_argument("--copy-dir", required=True, type=Path)
    src = imp.add_mutually_exclusive_group(required=True)
    src.add_argument("--source-dir", type=Path)
    src.add_argument("--catalog-root", type=Path)
    imp.add_argument("--catalog-inventory", type=Path)
    imp.add_argument("--include-pairs", action="store_true")
    imp.add_argument("--snapshot-originals", action="store_true")
    imp.add_argument("--no-retry-failed", action="store_true")
    imp.add_argument("--json", action="store_true")

    st = sub.add_parser("status", help="Mostrar resumen sin datos personales del manifiesto")
    st.add_argument("--copy-dir", required=True, type=Path)
    st.add_argument("--json", action="store_true")

    ver = sub.add_parser("verify", help="Verificar vínculos, permisos, borradores y originales intactos")
    ver.add_argument("--copy-dir", required=True, type=Path)
    vsrc = ver.add_mutually_exclusive_group(required=False)
    vsrc.add_argument("--source-dir", type=Path)
    vsrc.add_argument("--catalog-root", type=Path)
    ver.add_argument("--catalog-inventory", type=Path)
    ver.add_argument("--include-pairs", action="store_true")
    ver.add_argument("--json", action="store_true")

    conf = sub.add_parser("confirm", help="Resolver explícitamente un caso pendiente de revisión")
    conf.add_argument("--copy-dir", required=True, type=Path)
    conf.add_argument("--sha256", required=True)
    target = conf.add_mutually_exclusive_group(required=True)
    target.add_argument("--link-profile-id")
    target.add_argument("--code")
    conf.add_argument("--name")
    conf.add_argument("--contact-json")
    conf.add_argument("--profile-json")
    conf.add_argument("--json", action="store_true")

    comp = sub.add_parser("compile", help="Compilar un perfil editable de la copia con Typst")
    comp.add_argument("--copy-dir", required=True, type=Path)
    comp.add_argument("--profile-id", required=True)
    comp.add_argument("--output", required=True, type=Path)

    args = parser.parse_args(argv)
    try:
        if args.command == "import":
            catalog = None
            if args.catalog_root is not None:
                catalog = (
                    LocalCatalog(args.catalog_root, args.catalog_inventory)
                    if args.catalog_inventory is not None
                    else LocalCatalog.for_checkout(args.catalog_root)
                )
            result = import_originals_to_copy(
                args.copy_dir,
                source_dir=args.source_dir,
                catalog=catalog,
                include_pairs=args.include_pairs,
                snapshot_originals=args.snapshot_originals,
                retry_failed=not args.no_retry_failed,
            )
            print(json.dumps(result, ensure_ascii=True, indent=2 if not args.json else None))
        elif args.command == "status":
            result = get_copy_status(args.copy_dir)
            print(json.dumps(result, ensure_ascii=True, indent=2 if not args.json else None))
        elif args.command == "verify":
            catalog = None
            if args.catalog_root is not None:
                catalog = (
                    LocalCatalog(args.catalog_root, args.catalog_inventory)
                    if args.catalog_inventory is not None
                    else LocalCatalog.for_checkout(args.catalog_root)
                )
            result = verify_copy(
                args.copy_dir,
                source_dir=args.source_dir,
                catalog=catalog,
                include_pairs=args.include_pairs,
            )
            print(json.dumps(result, ensure_ascii=True, indent=2 if not args.json else None))
            if not result["ok"]:
                raise SystemExit(1)
        elif args.command == "confirm":
            result = confirm_review(
                args.copy_dir,
                args.sha256,
                link_profile_id=args.link_profile_id,
                code=args.code,
                name=args.name,
                contact=_load_json_arg(args.contact_json),
                profile_overrides=_load_json_arg(args.profile_json),
            )
            print(json.dumps(result, ensure_ascii=True, indent=2 if not args.json else None))
        elif args.command == "compile":
            pdf_bytes = compile_profile_pdf(args.copy_dir, args.profile_id, output_pdf=args.output)
            print(json.dumps({"ok": True, "profile_id": args.profile_id, "bytes": len(pdf_bytes)}, ensure_ascii=True))
    except (CopyImportError, CatalogError, ManagerError, VersionConflict, builder.CVCompilationError, OSError, json.JSONDecodeError) as exc:
        message = str(exc) if isinstance(exc, (CopyImportError, CatalogError, ManagerError, VersionConflict, builder.CVCompilationError)) else "Operación de importación en copia fallida."
        parser.exit(1, f"{message}\n")


if __name__ == "__main__":
    main()
