"""Private local storage for configured CV profiles.

The manager is deliberately separate from ``JOBBOT_CANDIDATE_FILE`` and has no
default path. Callers must choose a store path explicitly. A render integration
can call ``get_render_data(profile_id)`` to receive one validated contact and a
``CVProfile`` object without changing the process-wide demo catalog.
"""

from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from dataclasses import asdict
import fcntl
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import secrets
import stat
import tempfile
from typing import Iterator

from . import profiles as candidate_profiles
from .local_catalog import is_local_cv
from .profiles import CVProfile

_SCHEMA_VERSION = 1
_MAX_STORE_BYTES = 4_000_000
_MAX_RECORDS = 100
MAX_PHOTO_BYTES = 2 * 1024 * 1024
MAX_PHOTO_PIXELS = 16_000_000
_PHOTO_EXTS = frozenset({"png", "jpg", "webp"})
_PHOTO_FORMAT_BY_EXT = {"png": "PNG", "jpg": "JPEG", "webp": "WEBP"}
_PHOTO_KEYS = frozenset({"ext", "sha256", "size"})
_CONTACT_FIELDS = ("nombre", "ubicacion", "email", "telefono", "portfolio", "github")
_SOURCE_KINDS = frozenset({"pdf", "docx", "local_catalog"})
_SOURCE_REVIEW_STATES = frozenset({"linked", "needs_review", "confirmed"})
_SOURCE_KEYS = frozenset({
    "kind", "content_sha256", "text_sha256", "catalog_ref",
    "review_status", "reasons", "warnings", "import_version",
})


class ManagerError(ValueError):
    """The local profile store or submitted profile is invalid."""


class VersionConflict(RuntimeError):
    """The store changed since the editor loaded its version."""


def _empty_state() -> dict:
    return {
        "schema_version": _SCHEMA_VERSION,
        "version": 0,
        "contact": None,
        "default_id": None,
        "profiles": [],
    }


def _private_mode(mode: int) -> bool:
    return stat.S_IMODE(mode) & 0o077 == 0


def _safe_name(value: str) -> str:
    if (
        not isinstance(value, str)
        or not value.strip()
        or len(value) > 120
        or any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        raise ManagerError("El nombre del CV debe tener entre 1 y 120 caracteres válidos.")
    return value.strip()


def _entry_dict(entry) -> dict:
    result = asdict(entry)
    result["points"] = list(entry.points)
    return result


def _profile_dict(profile: CVProfile) -> dict:
    return {
        "code": profile.code,
        "title": profile.title,
        "summary": profile.summary,
        "accent": profile.accent,
        "experience": [_entry_dict(item) for item in profile.experience],
        "education": [_entry_dict(item) for item in profile.education],
        "skills": list(profile.skills),
        "idiomas": profile.idiomas,
        "projects": [_entry_dict(item) for item in profile.projects],
        "sections": list(profile.sections),
        "show_portfolio": profile.show_portfolio,
        "show_github": profile.show_github,
        "show_photo": profile.show_photo,
        "food_handling": profile.food_handling,
        "emphasis": list(profile.emphasis),
    }


def _validate_payload(contact: dict, profile: dict | None = None) -> tuple[dict, dict | None, CVProfile | None]:
    if not isinstance(contact, dict) or set(contact) - set(_CONTACT_FIELDS):
        raise ManagerError("Los datos compartidos del candidato no tienen campos válidos.")
    prepared_contact = {field: contact.get(field, "") for field in _CONTACT_FIELDS}
    candidate = profile or {"code": "CV_IT_QA", "title": "Perfil de validación"}
    if not isinstance(candidate, dict):
        raise ManagerError("Los datos del CV deben ser un objeto.")
    payload = {"version": 1, "contacto": prepared_contact, "perfiles": [candidate]}
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(raw) > 1_000_000:
        raise ManagerError("El perfil supera el límite de 1 MB.")
    try:
        normalized_contact, catalog, _, _ = candidate_profiles.validate_candidate_payload(payload)
        validated = catalog[candidate["code"]] if profile is not None else None
        return normalized_contact, (_profile_dict(validated) if validated else None), validated
    except (KeyError, TypeError, ValueError) as exc:
        if isinstance(exc, ManagerError):
            raise
        raise ManagerError(str(exc) or "Configuración del candidato inválida.") from None


def detect_photo_ext(data: bytes) -> str | None:
    """Detect supported raster image type by magic bytes, never by filename."""
    if not isinstance(data, bytes) or not data:
        return None
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "png"
    if data.startswith(b"\xff\xd8\xff"):
        return "jpg"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "webp"
    return None


def validate_photo_bytes(data: bytes) -> str:
    """Validate bounded image bytes by magic signature, pixel cap and full Pillow decode."""
    if not isinstance(data, bytes) or not data:
        raise ManagerError("Elegí una imagen PNG, JPG o WebP válida.")
    if len(data) > MAX_PHOTO_BYTES:
        raise ManagerError("La foto supera el límite máximo de 2 MiB.")
    ext = detect_photo_ext(data)
    if ext is None:
        raise ManagerError("La foto debe ser una imagen PNG, JPG o WebP válida.")
    from PIL import Image, UnidentifiedImageError

    expected_format = _PHOTO_FORMAT_BY_EXT[ext]
    try:
        with Image.open(BytesIO(data)) as img:
            if (img.format or "").upper() != expected_format:
                raise ManagerError("La foto debe ser una imagen PNG, JPG o WebP válida.")
            width, height = img.size
            if width < 1 or height < 1 or width * height > MAX_PHOTO_PIXELS:
                raise ManagerError("La foto supera el límite permitido de píxeles.")
            img.load()
    except ManagerError:
        raise
    except (Image.DecompressionBombError, Image.DecompressionBombWarning):
        raise ManagerError("La foto supera el límite permitido de píxeles.") from None
    except (UnidentifiedImageError, OSError, SyntaxError, ValueError):
        raise ManagerError("La foto está dañada, truncada o no es una imagen válida.") from None
    return ext


def _is_hex_sha256(value: object) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def _validate_photo_meta(photo: object) -> dict:
    if not isinstance(photo, dict) or set(photo) - _PHOTO_KEYS:
        raise ManagerError("Los metadatos de foto del CV no son válidos.")
    ext = photo.get("ext")
    sha256 = photo.get("sha256")
    size = photo.get("size")
    if ext not in _PHOTO_EXTS or not _is_hex_sha256(sha256) or type(size) is not int or not (1 <= size <= MAX_PHOTO_BYTES):
        raise ManagerError("Los metadatos de foto del CV no son válidos.")
    return {"ext": ext, "sha256": sha256, "size": size}


def _validate_source(source: object) -> dict:
    if not isinstance(source, dict) or set(source) - _SOURCE_KEYS:
        raise ManagerError("Los metadatos de origen del CV no son válidos.")
    kind = source.get("kind")
    if kind not in _SOURCE_KINDS:
        raise ManagerError("El tipo de origen del CV no es válido.")
    content_sha256 = source.get("content_sha256")
    if not _is_hex_sha256(content_sha256):
        raise ManagerError("La huella de contenido del origen es inválida.")
    text_sha256 = source.get("text_sha256", "")
    if text_sha256 != "" and not _is_hex_sha256(text_sha256):
        raise ManagerError("La huella de texto del origen es inválida.")
    catalog_ref = source.get("catalog_ref", "")
    if catalog_ref != "" and (not isinstance(catalog_ref, str) or not is_local_cv(catalog_ref)):
        raise ManagerError("La referencia del catálogo local es inválida.")
    review_status = source.get("review_status", "needs_review")
    if review_status not in _SOURCE_REVIEW_STATES:
        raise ManagerError("El estado de revisión del origen no es válido.")
    import_version = source.get("import_version", 1)
    if type(import_version) is not int or import_version < 1:
        raise ManagerError("La versión de importación del origen no es válida.")
    cleaned: dict = {
        "kind": kind,
        "content_sha256": content_sha256,
        "text_sha256": text_sha256,
        "catalog_ref": catalog_ref,
        "review_status": review_status,
        "import_version": import_version,
    }
    for key in ("reasons", "warnings"):
        items = source.get(key, [])
        if (
            not isinstance(items, list)
            or len(items) > 50
            or any(
                not isinstance(item, str)
                or len(item) > 500
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in item)
                for item in items
            )
        ):
            raise ManagerError("Los avisos de origen del CV no son válidos.")
        cleaned[key] = list(items)
    return cleaned


def _validate_state(state: object) -> dict:
    if not isinstance(state, dict) or state.get("schema_version") != _SCHEMA_VERSION:
        raise ManagerError("El almacenamiento de CV tiene una versión no compatible.")
    if type(state.get("version")) is not int or state["version"] < 0:
        raise ManagerError("La versión del almacenamiento de CV es inválida.")
    contact = state.get("contact")
    records = state.get("profiles")
    default_id = state.get("default_id")
    if contact is not None and not isinstance(contact, dict):
        raise ManagerError("El perfil compartido del candidato está dañado.")
    if not isinstance(records, list) or len(records) > _MAX_RECORDS:
        raise ManagerError("La lista local de CV está dañada.")
    seen = set()
    active_ids = set()
    uses_shared_contact = False
    for record in records:
        if not isinstance(record, dict):
            raise ManagerError("Hay un CV local inválido.")
        record_id = record.get("id")
        if not isinstance(record_id, str) or not record_id or record_id in seen:
            raise ManagerError("Los identificadores de CV están dañados.")
        if type(record.get("version")) is not int or record["version"] < 1:
            raise ManagerError("La versión de un CV local es inválida.")
        if type(record.get("archived")) is not bool or not isinstance(record.get("profile"), dict):
            raise ManagerError("Los datos de un CV local están dañados.")
        own_contact = record.get("contact")
        if own_contact is not None and not isinstance(own_contact, dict):
            raise ManagerError("El contacto del CV es inválido.")
        source = record.get("source")
        if source is not None:
            _validate_source(source)
        photo = record.get("photo")
        if photo is not None:
            _validate_photo_meta(photo)
        uses_shared_contact |= own_contact is None
        _safe_name(record.get("name"))
        seen.add(record_id)
        if not record["archived"]:
            active_ids.add(record_id)
    if default_id is not None and (
        not isinstance(default_id, str) or (default_id not in active_ids and not is_local_cv(default_id))
    ):
        raise ManagerError("El CV predeterminado no está disponible.")
    if uses_shared_contact and contact is None:
        raise ManagerError("Faltan los datos compartidos de los CV configurados.")
    return state


class ProfileManager:
    """Manage configured CVs in one private, versioned local JSON store.

    ``path`` must point to a new file or a private existing store. Reads of a
    missing store return an empty snapshot and do not create files. Mutations
    require the current store-level ``expected_version`` and use a private lock
    plus an atomic replace so editors cannot silently overwrite newer work.
    """

    def __init__(self, path: Path | str):
        self.path = Path(path).expanduser().absolute()
        if self.path.name in ("", ".", ".."):
            raise ManagerError("Elegí una ruta de archivo para el almacenamiento de CV.")

    def _check_directory(self, *, create: bool) -> None:
        parent = self.path.parent
        if create:
            parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            info = parent.lstat()
        except OSError as exc:
            raise ManagerError("No se pudo acceder al directorio privado de CV.") from exc
        if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode) or not _private_mode(info.st_mode):
            raise ManagerError("El directorio del almacenamiento de CV debe ser privado.")

    @contextmanager
    def _writer_lock(self) -> Iterator[None]:
        self._check_directory(create=True)
        lock_path = self.path.with_name(self.path.name + ".lock")
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
        try:
            descriptor = os.open(lock_path, flags, 0o600)
            info = os.fstat(descriptor)
            if not stat.S_ISREG(info.st_mode) or not _private_mode(info.st_mode):
                raise ManagerError("El bloqueo del almacenamiento de CV debe ser un archivo privado.")
            fcntl.flock(descriptor, fcntl.LOCK_EX)
            yield
        except OSError as exc:
            raise ManagerError("No se pudo bloquear el almacenamiento privado de CV.") from exc
        finally:
            if "descriptor" in locals():
                try:
                    fcntl.flock(descriptor, fcntl.LOCK_UN)
                finally:
                    os.close(descriptor)

    def _read_unlocked(self) -> dict:
        if not self.path.parent.exists():
            return _empty_state()
        self._check_directory(create=False)
        try:
            descriptor = os.open(self.path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        except FileNotFoundError:
            return _empty_state()
        except OSError as exc:
            raise ManagerError("No se pudo abrir el almacenamiento privado de CV.") from exc
        try:
            info = os.fstat(descriptor)
            if not stat.S_ISREG(info.st_mode) or not _private_mode(info.st_mode):
                raise ManagerError("El almacenamiento de CV debe ser un archivo privado.")
            with os.fdopen(descriptor, "rb", closefd=False) as handle:
                raw = handle.read(_MAX_STORE_BYTES + 1)
            if len(raw) > _MAX_STORE_BYTES:
                raise ManagerError("El almacenamiento de CV supera el límite permitido.")
            try:
                return _validate_state(json.loads(raw))
            except (UnicodeError, json.JSONDecodeError) as exc:
                raise ManagerError("El almacenamiento privado de CV no contiene JSON válido.") from exc
        finally:
            os.close(descriptor)

    def snapshot(self) -> dict:
        """Return a detached copy of the current state without creating files."""
        return deepcopy(self._read_unlocked())

    def _write_unlocked(self, state: dict) -> None:
        raw = json.dumps(state, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        if len(raw) > _MAX_STORE_BYTES:
            raise ManagerError("El almacenamiento de CV supera el límite permitido.")
        descriptor, temp_name = tempfile.mkstemp(prefix=f".{self.path.name}.", suffix=".tmp", dir=self.path.parent)
        try:
            os.fchmod(descriptor, 0o600)
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_name, self.path)
            directory_fd = os.open(self.path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except OSError as exc:
            try:
                os.unlink(temp_name)
            except FileNotFoundError:
                pass
            raise ManagerError("No se pudo guardar el almacenamiento privado de CV.") from exc

    @contextmanager
    def hold_revision(self, expected_version: int) -> Iterator[None]:
        """Prevent edits while a reviewed version is committed to the application queue."""
        with self._writer_lock():
            if self._read_unlocked()["version"] != expected_version:
                raise VersionConflict("El CV cambió. Volvé a preparar el correo.")
            yield

    @contextmanager
    def _reader_lock(self) -> Iterator[None]:
        if not self.path.parent.exists():
            yield
            return
        lock_path = self.path.with_name(self.path.name + ".lock")
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        try:
            descriptor = os.open(lock_path, flags)
        except FileNotFoundError:
            yield
            return
        except OSError:
            yield
            return
        try:
            info = os.fstat(descriptor)
            if not stat.S_ISREG(info.st_mode) or not _private_mode(info.st_mode):
                raise ManagerError("El bloqueo del almacenamiento de CV debe ser un archivo privado.")
            fcntl.flock(descriptor, fcntl.LOCK_SH)
            yield
        finally:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            finally:
                os.close(descriptor)

    def _change(self, expected_version: int, callback, *, after_commit=None):
        if type(expected_version) is not int or expected_version < 0:
            raise ManagerError("La versión del editor es inválida.")
        with self._writer_lock():
            state = self._read_unlocked()
            if state["version"] != expected_version:
                raise VersionConflict("Los CV cambiaron. Recargá antes de guardar.")
            changed, result = callback(state)
            if changed:
                state["version"] += 1
                self._write_unlocked(state)
                if after_commit is not None:
                    # Best-effort cleanup after commit must never roll back or fail the write.
                    try:
                        after_commit(state)
                    except OSError:
                        pass
            return deepcopy(result), state["version"]

    def set_shared_contact(self, contact: dict, *, expected_version: int) -> dict:
        """Create or edit the shared candidate contact, validated by profiles.py."""
        def apply(state):
            normalized, _, _ = _validate_payload(contact)
            state["contact"] = normalized
            return True, normalized

        result, version = self._change(expected_version, apply)
        return {"contact": result, "version": version}

    def create_profile(
        self, name: str, profile: dict, *, expected_version: int,
        contact: dict | None = None, independent_contact: dict | None = None,
        source: dict | None = None,
    ) -> dict:
        """Add a configured CV profile; demo catalog entries are never imported."""
        name = _safe_name(name)
        validated_source = _validate_source(source) if source is not None else None

        def apply(state):
            if len(state["profiles"]) >= _MAX_RECORDS:
                raise ManagerError("Se alcanzó el límite local de CV.")
            own_contact = None
            if independent_contact is not None:
                own_contact, _, _ = _validate_payload(independent_contact)
            elif state["contact"] is None:
                if contact is None:
                    raise ManagerError("Configurá primero el perfil compartido del candidato.")
                shared, _, _ = _validate_payload(contact, profile)
                state["contact"] = shared
            elif contact is not None:
                raise ManagerError("El contacto es compartido. Editalo por separado.")
            if validated_source is not None:
                target_sha = validated_source["content_sha256"]
                for existing in state["profiles"]:
                    existing_source = existing.get("source")
                    if isinstance(existing_source, dict) and existing_source.get("content_sha256") == target_sha:
                        raise ManagerError("Ya existe un CV vinculado a esa huella de origen.")
            _, canonical, _ = _validate_payload(own_contact or state["contact"], profile)
            record = {
                "id": secrets.token_urlsafe(18),
                "name": name,
                "version": 1,
                "archived": False,
                "profile": canonical,
            }
            if own_contact is not None:
                record["contact"] = own_contact
            if validated_source is not None:
                record["source"] = validated_source
            state["profiles"].append(record)
            return True, record

        result, version = self._change(expected_version, apply)
        return {**result, "store_version": version}

    def set_profile_source(self, profile_id: str, source: dict, *, expected_version: int) -> dict:
        """Attach or update validated origin metadata without modifying profile content."""
        validated_source = _validate_source(source)

        def apply(state):
            record = self._find(state, profile_id)
            target_sha = validated_source["content_sha256"]
            for existing in state["profiles"]:
                if existing["id"] == profile_id:
                    continue
                existing_source = existing.get("source")
                if isinstance(existing_source, dict) and existing_source.get("content_sha256") == target_sha:
                    raise ManagerError("Ya existe otro CV vinculado a esa huella de origen.")
            if record.get("source") == validated_source:
                return False, record
            record["source"] = validated_source
            record["version"] += 1
            return True, record

        result, version = self._change(expected_version, apply)
        return {**result, "store_version": version}

    def _photos_dir(self) -> Path:
        return self.path.with_name(self.path.name + ".photos")

    @staticmethod
    def _safe_photo_id(profile_id: str) -> str:
        if not isinstance(profile_id, str) or not profile_id or any(
            not (ch.isalnum() or ch in "-_") for ch in profile_id
        ):
            raise ManagerError("Identificador de CV inválido para la foto.")
        return profile_id

    def _photo_path(self, profile_id: str, ext: str, sha256: str | None = None) -> Path:
        if ext not in _PHOTO_EXTS:
            raise ManagerError("Formato de foto no compatible.")
        safe_id = self._safe_photo_id(profile_id)
        if sha256 is not None:
            if not _is_hex_sha256(sha256):
                raise ManagerError("Huella de foto inválida.")
            return self._photos_dir() / f"{safe_id}.{sha256}.{ext}"
        return self._photos_dir() / f"{safe_id}.{ext}"

    def _check_photos_dir(self, *, create: bool) -> None:
        photos_dir = self._photos_dir()
        if create:
            photos_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            info = photos_dir.lstat()
        except OSError as exc:
            raise ManagerError("No se pudo acceder al directorio privado de fotos.") from exc
        if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode) or not _private_mode(info.st_mode):
            raise ManagerError("El directorio privado de fotos debe tener permisos seguros.")

    def _write_photo_unlocked(self, profile_id: str, ext: str, sha256: str, data: bytes) -> Path:
        self._check_directory(create=True)
        self._check_photos_dir(create=True)
        target = self._photo_path(profile_id, ext, sha256)
        if target.is_file() and not target.is_symlink():
            try:
                existing = target.read_bytes()
                if len(existing) == len(data) and hashlib.sha256(existing).hexdigest() == sha256:
                    return target
            except OSError:
                pass
        descriptor, temp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=target.parent)
        try:
            os.fchmod(descriptor, 0o600)
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_name, target)
            dir_fd = os.open(target.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError as exc:
            try:
                os.unlink(temp_name)
            except FileNotFoundError:
                pass
            raise ManagerError("No se pudo guardar la foto privada del CV.") from exc
        return target

    def _read_photo_unlocked(self, record: dict) -> tuple[bytes, str] | None:
        photo_meta = record.get("photo")
        if not isinstance(photo_meta, dict):
            return None
        meta = _validate_photo_meta(photo_meta)
        if not self._photos_dir().exists():
            return None
        self._check_photos_dir(create=False)
        candidates = (
            self._photo_path(record["id"], meta["ext"], meta["sha256"]),
            # Backwards compatibility with legacy <profile_id>.<ext> files written by d665d18.
            self._photo_path(record["id"], meta["ext"]),
        )
        descriptor = None
        for target in candidates:
            try:
                descriptor = os.open(target, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
                break
            except FileNotFoundError:
                continue
            except OSError as exc:
                raise ManagerError("No se pudo leer la foto privada del CV.") from exc
        if descriptor is None:
            return None
        try:
            info = os.fstat(descriptor)
            if not stat.S_ISREG(info.st_mode) or not _private_mode(info.st_mode):
                raise ManagerError("La foto privada del CV debe tener permisos seguros.")
            with os.fdopen(descriptor, "rb", closefd=False) as handle:
                raw = handle.read(MAX_PHOTO_BYTES + 1)
        finally:
            os.close(descriptor)
        if len(raw) != meta["size"] or hashlib.sha256(raw).hexdigest() != meta["sha256"]:
            raise ManagerError("La foto privada del CV no coincide con su huella registrada.")
        return raw, meta["ext"]

    def _cleanup_unreferenced_photos_unlocked(self, state: dict, profile_id: str) -> None:
        """Delete stale photo files for ``profile_id`` while holding ``_writer_lock``."""
        photos_dir = self._photos_dir()
        if not photos_dir.is_dir() or photos_dir.is_symlink():
            return
        safe_id = self._safe_photo_id(profile_id)
        keep_names: set[str] = set()
        for rec in state["profiles"]:
            if rec.get("id") != safe_id:
                continue
            meta = rec.get("photo")
            if isinstance(meta, dict):
                ext = meta.get("ext")
                sha = meta.get("sha256")
                if ext in _PHOTO_EXTS and _is_hex_sha256(sha):
                    keep_names.add(f"{safe_id}.{sha}.{ext}")
                    # Keep legacy filename only if no content-addressed file exists for this hash.
                    if not (photos_dir / f"{safe_id}.{sha}.{ext}").is_file():
                        keep_names.add(f"{safe_id}.{ext}")
        for entry in photos_dir.iterdir():
            name = entry.name
            if name in keep_names:
                continue
            is_legacy = any(name == f"{safe_id}.{ext}" for ext in _PHOTO_EXTS)
            is_hashed = (
                name.startswith(f"{safe_id}.")
                and len(parts := name[len(safe_id) + 1:].split(".")) == 2
                and _is_hex_sha256(parts[0])
                and parts[1] in _PHOTO_EXTS
            )
            if is_legacy or is_hashed:
                try:
                    entry.unlink(missing_ok=True)
                except OSError:
                    pass

    def set_profile_photo(self, profile_id: str, data: bytes, *, expected_version: int) -> dict:
        """Store or replace a private raster photo for one managed CV profile."""
        ext = validate_photo_bytes(data)
        digest = hashlib.sha256(data).hexdigest()
        meta = {"ext": ext, "sha256": digest, "size": len(data)}
        def apply(state):
            record = self._find(state, profile_id)
            if record["archived"]:
                raise ManagerError("No se puede cambiar la foto de un CV archivado.")
            previous = record.get("photo")
            if isinstance(previous, dict) and previous == meta:
                return False, record
            target = self._photo_path(profile_id, ext, digest)
            if not target.exists():
                self._write_photo_unlocked(profile_id, ext, digest, data)
            record["photo"] = meta
            record["version"] += 1
            return True, record

        def after_commit(state):
            self._cleanup_unreferenced_photos_unlocked(state, profile_id)

        # Never unlink newly written photo files outside _writer_lock on failure:
        # os.replace may already have committed the JSON or another writer may reference the hash.
        result, version = self._change(expected_version, apply, after_commit=after_commit)
        return {**result, "store_version": version}

    def remove_profile_photo(self, profile_id: str, *, expected_version: int) -> dict:
        """Remove a profile's private photo metadata and delete its unreferenced files."""
        def apply(state):
            record = self._find(state, profile_id)
            if record["archived"]:
                raise ManagerError("No se puede quitar la foto de un CV archivado.")
            previous = record.pop("photo", None)
            if previous is None:
                return False, record
            record["version"] += 1
            return True, record

        def after_commit(state):
            self._cleanup_unreferenced_photos_unlocked(state, profile_id)

        result, version = self._change(expected_version, apply, after_commit=after_commit)
        return {**result, "store_version": version}

    def get_profile_photo(self, profile_id: str) -> tuple[bytes, str] | None:
        """Return ``(bytes, ext)`` for a profile's verified private photo, or None."""
        with self._reader_lock():
            record = self._find(self._read_unlocked(), profile_id)
            return self._read_photo_unlocked(record)

    def duplicate_profile(self, profile_id: str, name: str | None = None, *, expected_version: int) -> dict:
        def apply(state):
            original = self._find(state, profile_id)
            if original["archived"]:
                raise ManagerError("No se puede duplicar un CV archivado.")
            if len(state["profiles"]) >= _MAX_RECORDS:
                raise ManagerError("Se alcanzó el límite local de CV.")
            new_id = secrets.token_urlsafe(18)
            copy_record = {
                "id": new_id,
                "name": _safe_name(name if name is not None else f"{original['name']} (copia)"),
                "version": 1,
                "archived": False,
                "profile": deepcopy(original["profile"]),
            }
            if "contact" in original:
                copy_record["contact"] = deepcopy(original["contact"])
            if isinstance(original.get("photo"), dict):
                loaded = self._read_photo_unlocked(original)
                if loaded is not None:
                    raw_photo, photo_ext = loaded
                    self._write_photo_unlocked(new_id, photo_ext, original["photo"]["sha256"], raw_photo)
                    copy_record["photo"] = deepcopy(original["photo"])
            state["profiles"].append(copy_record)
            return True, copy_record

        result, version = self._change(expected_version, apply)
        return {**result, "store_version": version}

    def edit_profile(
        self, profile_id: str, profile: dict, *, expected_version: int, name: str | None = None,
        independent_contact: dict | None = None, use_shared_contact: bool = False,
    ) -> dict:
        validated_name = _safe_name(name) if name is not None else None

        def apply(state):
            record = self._find(state, profile_id)
            if record["archived"]:
                raise ManagerError("No se puede editar un CV archivado.")
            own_contact = record.get("contact")
            if independent_contact is not None:
                own_contact, _, _ = _validate_payload(independent_contact)
            elif use_shared_contact:
                own_contact = None
            contact = own_contact or state["contact"]
            if contact is None:
                raise ManagerError("Configurá un contacto para este CV.")
            _, canonical, _ = _validate_payload(contact, profile)
            if own_contact is None:
                record.pop("contact", None)
            else:
                record["contact"] = own_contact
            if validated_name is not None:
                record["name"] = validated_name
            record["profile"] = canonical
            record["version"] += 1
            return True, record

        result, version = self._change(expected_version, apply)
        return {**result, "store_version": version}

    def rename_profile(self, profile_id: str, name: str, *, expected_version: int) -> dict:
        name = _safe_name(name)

        def apply(state):
            record = self._find(state, profile_id)
            if record["name"] == name:
                return False, record
            record["name"] = name
            record["version"] += 1
            return True, record

        result, version = self._change(expected_version, apply)
        return {**result, "store_version": version}

    def set_default(self, profile_id: str, *, expected_version: int) -> dict:
        def apply(state):
            record = self._find(state, profile_id)
            if record["archived"]:
                raise ManagerError("Un CV archivado no puede quedar predeterminado.")
            if state["default_id"] == profile_id:
                return False, record
            state["default_id"] = profile_id
            return True, record

        record, version = self._change(expected_version, apply)
        return {"default_id": profile_id, "profile": record, "version": version}

    def set_local_default(self, ref: str, *, expected_version: int) -> None:
        """Persist a catalog ref previously verified by the local catalog."""
        if not is_local_cv(ref):
            raise ManagerError("La referencia del CV local es inválida.")

        def apply(state):
            changed = state["default_id"] != ref
            state["default_id"] = ref
            return changed, None

        self._change(expected_version, apply)

    def archive_profile(self, profile_id: str, *, expected_version: int) -> dict:
        def apply(state):
            record = self._find(state, profile_id)
            if record["archived"]:
                return False, record
            record["archived"] = True
            record["version"] += 1
            if state["default_id"] == profile_id:
                state["default_id"] = None
            return True, record

        result, version = self._change(expected_version, apply)
        return {**result, "store_version": version}

    def restore_profile(self, profile_id: str, *, expected_version: int) -> dict:
        def apply(state):
            record = self._find(state, profile_id)
            if not record["archived"]:
                return False, record
            record["archived"] = False
            record["version"] += 1
            return True, record

        result, version = self._change(expected_version, apply)
        return {**result, "store_version": version}

    def list_profiles(self, *, include_archived: bool = False) -> list[dict]:
        state = self._read_unlocked()
        records = state["profiles"] if include_archived else [r for r in state["profiles"] if not r["archived"]]
        return deepcopy(records)

    def get_profile(self, profile_id: str) -> dict:
        return deepcopy(self._find(self._read_unlocked(), profile_id))

    def get_render_data(self, profile_id: str) -> dict:
        """Return isolated contact + validated CVProfile for a local Typst adapter."""
        with self._reader_lock():
            state = self._read_unlocked()
            record = self._find(state, profile_id)
            if record["archived"]:
                raise ManagerError("Un CV archivado no se puede usar para una nueva preparación.")
            contact, _, profile = _validate_payload(record.get("contact") or state["contact"], record["profile"])
            result = {
                "id": record["id"],
                "name": record["name"],
                "version": record["version"],
                "store_version": state["version"],
                "contact": contact,
                "profile": profile,
            }
            if profile.show_photo and isinstance(record.get("photo"), dict):
                loaded_photo = self._read_photo_unlocked(record)
                if loaded_photo is not None:
                    result["photo"] = loaded_photo
            return result

    def default_profile(self) -> dict | None:
        state = self._read_unlocked()
        default_id = state["default_id"]
        return deepcopy(self._find(state, default_id)) if default_id and not is_local_cv(default_id) else None

    @staticmethod
    def _find(state: dict, profile_id: str) -> dict:
        if not isinstance(profile_id, str) or not profile_id:
            raise ManagerError("Falta el identificador local del CV.")
        for record in state["profiles"]:
            if record["id"] == profile_id:
                return record
        raise ManagerError("No existe ese CV local.")
