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


def _is_hex_sha256(value: object) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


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

    def _change(self, expected_version: int, callback):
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

    def duplicate_profile(self, profile_id: str, name: str | None = None, *, expected_version: int) -> dict:
        def apply(state):
            original = self._find(state, profile_id)
            if original["archived"]:
                raise ManagerError("No se puede duplicar un CV archivado.")
            if len(state["profiles"]) >= _MAX_RECORDS:
                raise ManagerError("Se alcanzó el límite local de CV.")
            copy_record = {
                "id": secrets.token_urlsafe(18),
                "name": _safe_name(name if name is not None else f"{original['name']} (copia)"),
                "version": 1,
                "archived": False,
                "profile": deepcopy(original["profile"]),
            }
            if "contact" in original:
                copy_record["contact"] = deepcopy(original["contact"])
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
        state = self._read_unlocked()
        record = self._find(state, profile_id)
        if record["archived"]:
            raise ManagerError("Un CV archivado no se puede usar para una nueva preparación.")
        contact, _, profile = _validate_payload(record.get("contact") or state["contact"], record["profile"])
        return {
            "id": record["id"],
            "name": record["name"],
            "version": record["version"],
            "store_version": state["version"],
            "contact": contact,
            "profile": profile,
        }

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
