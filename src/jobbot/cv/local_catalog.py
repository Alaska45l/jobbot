"""Private links to existing CVs, inventoried without reading document contents."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import secrets
import stat
import tempfile

_REF = re.compile(r"local-[a-f0-9]{24}")
_ORIGINAL_NAME = re.compile(r"CV_[^/]+\.pdf")
_LINKED_PROFILE_REF = re.compile(r"^(?:pm-[A-Za-z0-9_-]{1,64}|[A-Za-z0-9_-]{1,80})$")
_METADATA_KEYS = frozenset({"alias", "linked_profile_ref"})
_DIR = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_MAX_PDF = 25 * 1024 * 1024
_MAX_INVENTORY = 4 * 1024 * 1024
_SKIP_ROOT = {"src", "tests", "docs", "build", "dist"}
_SKIP_DIR = {".git", ".venv", "__pycache__", "node_modules", ".pytest_cache"}


class CatalogError(ValueError):
    """A public error message that contains no private paths."""


def is_local_cv(ref: str) -> bool:
    return bool(_REF.fullmatch(ref))


def _clean_alias(value: str) -> str:
    if not isinstance(value, str):
        raise CatalogError("El nombre del CV local debe tener entre 1 y 120 caracteres válidos.")
    cleaned = value.strip()
    if not cleaned or len(cleaned) > 120 or any(ord(char) < 32 or ord(char) == 127 for char in cleaned):
        raise CatalogError("El nombre del CV local debe tener entre 1 y 120 caracteres válidos.")
    return cleaned


def _clean_linked_profile_ref(value: str) -> str:
    if not isinstance(value, str):
        raise CatalogError("El perfil asociado no es válido.")
    cleaned = value.strip()
    if not cleaned:
        return ""
    if any(ord(char) < 32 or ord(char) == 127 for char in cleaned) or not _LINKED_PROFILE_REF.fullmatch(cleaned):
        raise CatalogError("El perfil asociado no es válido.")
    return cleaned


def _parts(relative: str, suffix: str) -> tuple[str, ...]:
    path = PurePosixPath(relative)
    if (
        not relative or path.is_absolute() or ".." in path.parts
        or path.suffix.lower() != suffix or len(relative) > 4096
        or any(ord(char) < 32 or ord(char) == 127 for char in relative)
        or path.parts[0] in _SKIP_ROOT
        or any(_skip_directory(part) for part in path.parts[:-1])
    ):
        raise CatalogError("Indicá archivos .typ y .pdf dentro del proyecto.")
    return path.parts


def _skip_directory(name: str) -> bool:
    name = name.lower()
    return name in _SKIP_DIR or "preview" in name or "vista-previa" in name


def _private(info, file_type) -> bool:
    return file_type(info.st_mode) and not info.st_mode & 0o077 and info.st_uid == os.geteuid()


def _absolute_parts(path: str, suffix: str) -> tuple[str, ...]:
    location = PurePosixPath(path)
    if (
        location.anchor != "/" or ".." in location.parts or str(location) != path
        or location.suffix != suffix or len(path) > 4096
        or any(ord(char) < 32 or ord(char) == 127 for char in path)
    ):
        raise CatalogError("La ubicación local autorizada no es válida.")
    return location.parts[1:]


@contextmanager
def _absolute_directory(parts: tuple[str, ...]):
    fd = os.open("/", _DIR)
    try:
        for part in parts:
            child = os.open(part, _DIR, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def _file_status(parent, parts: tuple[str, ...], suffix: str, *, original: bool = False) -> str:
    try:
        with parent(parts[:-1]) as fd:
            info = os.stat(parts[-1], dir_fd=fd, follow_symlinks=False)
            regular = stat.S_ISREG(info.st_mode) and (not original or info.st_nlink == 1)
            readable = os.access(parts[-1], os.R_OK, dir_fd=fd, effective_ids=True, follow_symlinks=False)
            size_ok = 0 < info.st_size and (suffix != ".pdf" or info.st_size <= _MAX_PDF)
            return "available" if regular and readable and size_ok else "inaccessible"
    except FileNotFoundError:
        return "absent"
    except (CatalogError, OSError):
        return "inaccessible"


class LocalCatalog:
    def __init__(self, root: Path, inventory: Path):
        self.root = root.resolve(strict=True)
        self.inventory = inventory.absolute()
        if self.inventory.parent.resolve().is_relative_to(self.root):
            raise CatalogError("El inventario privado debe quedar fuera del proyecto.")

    @classmethod
    def for_checkout(cls, root: Path) -> LocalCatalog:
        root = root.resolve(strict=True)
        state_home = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state")
        checkout = hashlib.sha256(os.fsencode(root)).hexdigest()[:24]
        return cls(root, state_home / "jobbot" / "cv-catalog" / f"{checkout}.json")

    @contextmanager
    def _parent(self, parts: tuple[str, ...]):
        fd = os.open(self.root, _DIR)
        try:
            for part in parts:
                child = os.open(part, _DIR, dir_fd=fd)
                os.close(fd)
                fd = child
                try:
                    os.stat(".git", dir_fd=fd, follow_symlinks=False)
                except FileNotFoundError:
                    continue
                raise CatalogError("La ubicación pertenece a otra copia del proyecto.")
            yield fd
        finally:
            os.close(fd)

    def _status(self, relative: str, suffix: str) -> str:
        try:
            parts = _parts(relative, suffix)
        except CatalogError:
            return "inaccessible"
        return _file_status(self._parent, parts, suffix)

    def _read(self) -> dict:
        try:
            parent = self.inventory.parent.lstat()
            if not _private(parent, stat.S_ISDIR):
                raise CatalogError("El directorio del inventario debe ser privado.")
            fd = os.open(self.inventory, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            return {"pairs": {}, "inaccessible": []}
        with os.fdopen(fd, "rb") as handle:
            if not _private(os.fstat(handle.fileno()), stat.S_ISREG):
                raise CatalogError("El archivo del inventario debe ser privado.")
            raw = handle.read(_MAX_INVENTORY + 1)
        try:
            if len(raw) > _MAX_INVENTORY:
                raise ValueError
            state = json.loads(raw)
            if (
                not isinstance(state["pairs"], dict)
                or not isinstance(state["inaccessible"], list)
                or not isinstance(state.get("status", {}), dict)
                or any(not isinstance(status, dict) for status in state.get("status", {}).values())
                or not isinstance(state.get("confirmed", []), list)
                or any(not isinstance(ref, str) or not is_local_cv(ref) for ref in state.get("confirmed", []))
                or any(
                    not is_local_cv(ref)
                    or not isinstance(pair, dict)
                    or not all(isinstance(pair.get(key), str) for key in ("typ", "pdf"))
                    for ref, pair in state["pairs"].items()
                )
            ):
                raise ValueError
            originals = state.get("originals", {})
            if not isinstance(originals, dict) or originals.keys() & state["pairs"].keys():
                raise ValueError
            directories = set()
            for ref, path in originals.items():
                if not is_local_cv(ref) or not isinstance(path, str):
                    raise ValueError
                parts = _absolute_parts(path, ".pdf")
                if not _ORIGINAL_NAME.fullmatch(parts[-1]):
                    raise ValueError
                directories.add(parts[:-1])
            if len(directories) > 1 or len(set(originals.values())) != len(originals):
                raise ValueError
            if "shared_typ" in state:
                _absolute_parts(state["shared_typ"], ".typ")
            metadata = state.get("metadata", {})
            if not isinstance(metadata, dict):
                raise ValueError
            for ref, entry in metadata.items():
                if not is_local_cv(ref) or not isinstance(entry, dict) or set(entry) - _METADATA_KEYS:
                    raise ValueError
                if "alias" in entry and entry["alias"] != "":
                    _clean_alias(entry["alias"])
                if "linked_profile_ref" in entry:
                    _clean_linked_profile_ref(entry["linked_profile_ref"])
            return state
        except (ValueError, KeyError, TypeError) as exc:
            raise CatalogError("El inventario privado no es válido.") from exc

    @contextmanager
    def _locked(self):
        self.inventory.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not _private(self.inventory.parent.lstat(), stat.S_ISDIR):
            raise CatalogError("El directorio del inventario debe ser privado.")
        lock = self.inventory.with_suffix(".lock")
        fd = os.open(lock, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            if not _private(os.fstat(fd), stat.S_ISREG):
                raise CatalogError("El bloqueo del inventario debe ser privado.")
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            os.close(fd)

    def _write(self, state: dict) -> None:
        raw = json.dumps(state, ensure_ascii=True).encode()
        if len(raw) > _MAX_INVENTORY:
            raise CatalogError("El inventario excede el tamaño permitido.")
        with tempfile.NamedTemporaryFile(dir=self.inventory.parent, delete=False) as handle:
            try:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
                os.replace(handle.name, self.inventory)
            finally:
                Path(handle.name).unlink(missing_ok=True)

    def _scan(self) -> tuple[dict, list[str]]:
        groups = {}
        inaccessible = []

        def record_error(error: OSError) -> None:
            inaccessible.append(str(Path(error.filename).relative_to(self.root)))

        for dirname, dirs, files, fd in os.fwalk(self.root, onerror=record_error, follow_symlinks=False):
            relative = Path(dirname).relative_to(self.root)
            if relative.parts and (".git" in dirs or ".git" in files):
                dirs.clear()
                continue
            allowed = []
            for name in sorted(dirs):
                if _skip_directory(name) or (not relative.parts and name in _SKIP_ROOT):
                    continue
                try:
                    info = os.stat(name, dir_fd=fd, follow_symlinks=False)
                except FileNotFoundError:
                    continue
                except OSError:
                    inaccessible.append(str(relative / name))
                    continue
                if stat.S_ISDIR(info.st_mode) and os.access(
                    name, os.X_OK | os.R_OK, dir_fd=fd, effective_ids=True, follow_symlinks=False,
                ):
                    allowed.append(name)
                else:
                    inaccessible.append(str(relative / name))
            dirs[:] = allowed
            for name in sorted(files):
                file = relative / name
                suffix = file.suffix.lower()
                if suffix in {".typ", ".pdf"}:
                    groups.setdefault(file.stem.casefold(), {".typ": [], ".pdf": []})[suffix].append(str(file))
        return groups, inaccessible

    @staticmethod
    def _confirmed(state: dict) -> set[str]:
        confirmed = set(state.get("confirmed", []))
        for ref, pair in state["pairs"].items():
            if not pair["typ"] or not pair["pdf"]:
                continue
            status = state.get("status", {}).get(ref, {})
            # Older manifests recorded successful and explicit links without a marker.
            if all(status.get(key) in {"available", "inaccessible"} for key in pair) or (
                PurePosixPath(pair["typ"]).stem.casefold() != PurePosixPath(pair["pdf"]).stem.casefold()
            ):
                confirmed.add(ref)
        return confirmed

    def _initialized_state(self) -> dict:
        state = self._read()
        if "confirmed" not in state:
            with self._locked():
                state = self._read()
                if "confirmed" not in state:
                    self._refresh(state)
        return state

    def refresh(self) -> dict[str, int]:
        """Inventory metadata, matching siblings before unique cross-directory names."""
        with self._locked():
            return self._refresh(self._read())

    def register_originals(self, pdf_paths: list[Path], *, shared_typ: Path | None = None) -> dict[str, int]:
        """Authorize exact standalone PDFs from one directory, from a local process only.

        The shared Typst path, if supplied, is inventoried once and never compiled.
        Repeating registration preserves references. Refresh never enrolls new paths.
        """
        paths = sorted({str(path) for path in pdf_paths})
        parts = [_absolute_parts(path, ".pdf") for path in paths]
        if (
            not parts or len({item[:-1] for item in parts}) != 1
            or any(not _ORIGINAL_NAME.fullmatch(item[-1]) for item in parts)
        ):
            raise CatalogError("Indicá PDF existentes CV_*.pdf de una sola carpeta.")
        template = str(shared_typ) if shared_typ is not None else None
        if template is not None:
            _absolute_parts(template, ".typ")
        with self._locked():
            state = self._read()
            originals = state.setdefault("originals", {})
            if originals and (
                PurePosixPath(next(iter(originals.values()))).parent != PurePosixPath(paths[0]).parent
                or (template is not None and state.get("shared_typ") not in (None, template))
            ):
                raise CatalogError("La fuente local ya registrada no coincide.")
            if template is not None:
                state["shared_typ"] = template
            known = set(originals.values())
            for path in paths:
                if path not in known:
                    ref = f"local-{secrets.token_hex(12)}"
                    while ref in originals or ref in state["pairs"]:
                        ref = f"local-{secrets.token_hex(12)}"
                    originals[ref] = path
            counts = self._inventory_originals(state)
            self._write(state)
            return counts

    def _original_entries(self, state: dict):
        for ref, path in state.get("originals", {}).items():
            status = _file_status(_absolute_directory, _absolute_parts(path, ".pdf"), ".pdf", original=True)
            yield ref, status

    def _inventory_originals(self, state: dict) -> dict[str, int]:
        counts = dict(pdfs_available=0, pdfs_absent=0, pdfs_inaccessible=0)
        state["original_status"] = dict(self._original_entries(state))
        for status in state["original_status"].values():
            counts[f"pdfs_{status}"] += 1
        if "shared_typ" in state:
            status = _file_status(_absolute_directory, _absolute_parts(state["shared_typ"], ".typ"), ".typ", original=True)
            state["shared_typ_status"] = status
            counts.update({f"templates_{key}": int(key == status) for key in ("available", "absent", "inaccessible")})
        return counts

    def _refresh(self, state: dict) -> dict[str, int]:
        groups, inaccessible = self._scan()
        confirmed = self._confirmed(state)
        previous = state["pairs"]
        pairs = {ref: pair for ref, pair in previous.items() if ref in confirmed}
        reserved = {path for pair in pairs.values() for path in pair.values()}
        by_path = {"typ": {}, "pdf": {}}
        for ref, pair in previous.items():
            if ref not in confirmed:
                for key, path in pair.items():
                    if path and state.get("status", {}).get(ref, {}).get(key) != "absent":
                        by_path[key][path] = ref

        seen = set()

        def remember(typ: str, pdf: str, *, matched: bool = False) -> None:
            ref = by_path["pdf"].get(pdf) or by_path["typ"].get(typ)
            if ref is None or ref in pairs:
                ref = f"local-{secrets.token_hex(12)}"
            pairs[ref] = {"typ": typ, "pdf": pdf}
            if matched:
                confirmed.add(ref)

        for group in groups.values():
            remaining = {suffix: set(files) - reserved for suffix, files in group.items()}
            seen.update(set().union(*group.values()))
            siblings = {}
            for suffix, files in remaining.items():
                for path in sorted(files):
                    sibling = siblings.setdefault(PurePosixPath(path).parent, {".typ": [], ".pdf": []})
                    sibling[suffix].append(path)
            for sibling in siblings.values():
                if len(sibling[".typ"]) == len(sibling[".pdf"]) == 1:
                    typ, pdf = sibling[".typ"][0], sibling[".pdf"][0]
                    remember(typ, pdf, matched=True)
                    remaining[".typ"].remove(typ)
                    remaining[".pdf"].remove(pdf)
            sources, pdfs = remaining[".typ"], remaining[".pdf"]
            if len(sources) == len(pdfs) == 1:
                remember(next(iter(sources)), next(iter(pdfs)), matched=True)
                continue
            for suffix, files in remaining.items():
                other = ".pdf" if suffix == ".typ" else ".typ"
                for path in sorted(files):
                    inferred = ""
                    if len(files) == 1 and not remaining[other]:
                        candidate = str(PurePosixPath(path).with_suffix(other))
                        if candidate not in reserved and candidate not in group[other]:
                            inferred = candidate
                    if suffix == ".typ":
                        remember(path, inferred)
                    else:
                        remember(inferred, path)

        # Keep reports for originals that disappeared or became inaccessible after inventorying.
        for ref, pair in previous.items():
            if ref not in pairs and not seen.intersection(pair.values()):
                pairs[ref] = pair
        state["pairs"] = {ref: pairs[ref] for ref in previous if ref in pairs}
        state["pairs"].update(pairs)
        state["confirmed"] = sorted(confirmed.intersection(pairs))
        state["inaccessible"] = inaccessible
        return self._save(state)

    def link(self, typ: str, pdf: str) -> str:
        """Import by reference, with explicit paths relative to the checkout."""
        typ = "/".join(_parts(typ, ".typ"))
        pdf = "/".join(_parts(pdf, ".pdf"))
        with self._locked():
            if self._status(typ, ".typ") != "available" or self._status(pdf, ".pdf") != "available":
                raise CatalogError("La fuente o el PDF están ausentes o son inaccesibles.")
            state = self._read()
            pair = {"typ": typ, "pdf": pdf}
            pairs = state["pairs"]
            confirmed = self._confirmed(state)
            ref = next((ref for ref, old in pairs.items() if old["pdf"] == pdf), None)
            for key, old in list(pairs.items()):
                if key == ref or old["typ"] != typ:
                    continue
                if key in confirmed or self._status(old["pdf"], ".pdf") == "available":
                    raise CatalogError("La fuente ya está vinculada a otro PDF.")
                del pairs[key]
            if ref is None:
                ref = f"local-{secrets.token_hex(12)}"
            pairs[ref] = pair
            state["confirmed"] = sorted(confirmed | {ref})
            self._save(state)
            return ref

    def rename(self, ref: str, alias: str) -> str:
        """Persist a human-readable alias for a linked CV or standalone original without touching files."""
        cleaned = _clean_alias(alias)
        with self._locked():
            state = self._read()
            if ref not in state["pairs"] and ref not in state.get("originals", {}):
                raise CatalogError("El CV local indicado no existe.")
            meta = state.setdefault("metadata", {}).setdefault(ref, {})
            meta["alias"] = cleaned
            self._write(state)
            return cleaned

    def associate_profile(self, ref: str, linked_profile_ref: str) -> str:
        """Explicitly associate (or unlink with '') a local CV with a base or managed profile."""
        cleaned = _clean_linked_profile_ref(linked_profile_ref)
        with self._locked():
            state = self._read()
            if ref not in state["pairs"] and ref not in state.get("originals", {}):
                raise CatalogError("El CV local indicado no existe.")
            metadata = state.setdefault("metadata", {})
            entry = metadata.setdefault(ref, {})
            if cleaned:
                entry["linked_profile_ref"] = cleaned
            else:
                entry.pop("linked_profile_ref", None)
                if not entry:
                    metadata.pop(ref, None)
            self._write(state)
            return cleaned

    def _entries(self, state: dict):
        for ref, pair in state["pairs"].items():
            statuses = {
                key: self._status(pair[key], f".{key}") if pair[key] else "ambiguous"
                for key in ("typ", "pdf")
            }
            yield ref, pair, statuses

    def _save(self, state: dict) -> dict[str, int]:
        counts = dict(pairs=0, absent=0, inaccessible=0, ambiguous=0, inaccessible_directories=len(state["inaccessible"]))
        state["status"] = {}
        for ref, _, statuses in self._entries(state):
            state["status"][ref] = statuses
            if all(status == "available" for status in statuses.values()):
                counts["pairs"] += 1
            for status in statuses.values():
                if status != "available":
                    counts[status] += 1
        if state.get("originals"):
            counts.update(self._inventory_originals(state))
        self._write(state)
        return counts

    def options(self) -> dict[str, dict]:
        state = self._initialized_state()
        metadata = state.get("metadata", {})
        options = {}
        for index, (ref, _, statuses) in enumerate(self._entries(state), 1):
            meta = metadata.get(ref, {})
            default_name = f"CV local {index}"
            alias = meta.get("alias", "")
            options[ref] = {
                "ref": ref,
                "name": alias or default_name,
                "alias": alias,
                "default_name": default_name,
                "kind_label": "Par .typ + .pdf",
                "linked_profile_ref": meta.get("linked_profile_ref", ""),
                "available": statuses["pdf"] == "available",
                "typ_status": statuses["typ"],
                "pdf_status": statuses["pdf"],
            }
        for index, (ref, status) in enumerate(self._original_entries(state), 1):
            meta = metadata.get(ref, {})
            default_name = f"PDF original {index}"
            alias = meta.get("alias", "")
            options[ref] = {
                "ref": ref,
                "name": alias or default_name,
                "alias": alias,
                "default_name": default_name,
                "kind_label": "PDF original",
                "linked_profile_ref": meta.get("linked_profile_ref", ""),
                "available": status == "available",
                "pdf_status": status,
                "standalone": True,
            }
        return options

    def pdf(self, ref: str, *, allow_original: bool = False) -> bytes:
        state = self._read()
        original = state.get("originals", {}).get(ref)
        if original:
            if not allow_original:
                raise FileNotFoundError
            parts = _absolute_parts(original, ".pdf")
            parent = _absolute_directory
        else:
            pair = state["pairs"].get(ref)
            if not pair or not pair["pdf"]:
                raise FileNotFoundError
            parts = _parts(pair["pdf"], ".pdf")
            parent = self._parent
        with parent(parts[:-1]) as fd:
            pdf_fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        with os.fdopen(pdf_fd, "rb") as handle:
            info = os.fstat(handle.fileno())
            if not stat.S_ISREG(info.st_mode) or (original and info.st_nlink != 1) or not 0 < info.st_size <= _MAX_PDF:
                raise CatalogError("El PDF vinculado es inaccesible.")
            content = handle.read(_MAX_PDF + 1)
        if len(content) > _MAX_PDF or not content.startswith(b"%PDF-"):
            raise CatalogError("El documento vinculado no es un PDF compatible.")
        return content


def main() -> None:
    parser = argparse.ArgumentParser(description="Inventariar metadatos de CV locales.")
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    try:
        catalog = LocalCatalog.for_checkout(args.root)
        print(json.dumps(catalog.refresh()))
    except (CatalogError, OSError):
        parser.exit(1, "No se pudo actualizar el inventario privado de CV.\n")


if __name__ == "__main__":
    main()
