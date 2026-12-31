"""Local search profile and application tracking, independent of delivery."""

from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
from uuid import uuid4

from ..matching import fold
from ..ranking import normalize_profile

STATES = (
    "nueva", "revisada", "guardada", "por_preparar", "postulada",
    "entrevista", "rechazada", "contratada", "archivada",
)
KINDS = ("vinculada", "espontanea")
DISCARD_UNDO_SECONDS = 30
_APPLIED = {"postulada", "entrevista", "rechazada", "contratada"}
_FIELDS = {
    "employer": 250, "role": 250, "notes": 8000, "next_action": 1000,
    "channel": 120, "cv": 250,
}
_DATES = ("applied_on", "reminder")
_DDL = (
    """CREATE TABLE IF NOT EXISTS jobbot_profile (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        data TEXT NOT NULL
    ) STRICT""",
    """CREATE TABLE IF NOT EXISTS jobbot_tracking (
        target_id TEXT PRIMARY KEY,
        kind TEXT NOT NULL CHECK (kind IN ('vinculada', 'espontanea')),
        manual_key TEXT UNIQUE,
        data TEXT NOT NULL,
        version INTEGER NOT NULL CHECK (version > 0)
    ) STRICT""",
    """CREATE TABLE IF NOT EXISTS jobbot_tracking_history (
        id INTEGER PRIMARY KEY,
        operation_id TEXT NOT NULL UNIQUE,
        target_id TEXT NOT NULL REFERENCES jobbot_tracking(target_id),
        created_at TEXT NOT NULL,
        request TEXT NOT NULL,
        snapshot TEXT NOT NULL
    ) STRICT""",
    """CREATE INDEX IF NOT EXISTS jobbot_tracking_history_target
       ON jobbot_tracking_history(target_id, id)""",
    """CREATE TABLE IF NOT EXISTS jobbot_discards (
        target_id TEXT PRIMARY KEY,
        discarded INTEGER NOT NULL CHECK (discarded IN (0, 1)),
        version INTEGER NOT NULL CHECK (version > 0),
        changed_at TEXT NOT NULL,
        discard_operation_id TEXT,
        undo_until TEXT,
        CHECK (
            (discarded = 0 AND discard_operation_id IS NULL AND undo_until IS NULL)
            OR (discarded = 1 AND discard_operation_id IS NOT NULL AND undo_until IS NOT NULL)
        )
    ) STRICT""",
    """CREATE TABLE IF NOT EXISTS jobbot_discard_ops (
        operation_id TEXT PRIMARY KEY,
        target_id TEXT NOT NULL REFERENCES jobbot_discards(target_id),
        request TEXT NOT NULL,
        snapshot TEXT NOT NULL
    ) STRICT""",
    """CREATE TABLE IF NOT EXISTS jobbot_overrides (
        target_id TEXT PRIMARY KEY,
        data TEXT NOT NULL,
        version INTEGER NOT NULL CHECK (version > 0),
        updated_at TEXT NOT NULL
    ) STRICT""",
    """CREATE TABLE IF NOT EXISTS jobbot_override_ops (
        operation_id TEXT PRIMARY KEY,
        target_id TEXT NOT NULL REFERENCES jobbot_overrides(target_id),
        request TEXT NOT NULL,
        snapshot TEXT NOT NULL
    ) STRICT""",
)


def init_tracking(conn: sqlite3.Connection) -> None:
    """Apply this additive schema inside the caller's SQLite transaction."""
    for statement in _DDL:
        conn.execute(statement)


def _path(db_path: Path | None) -> Path:
    from ..search import _WORKSPACE_PATHS, paths

    if (scoped := _WORKSPACE_PATHS.get()) is not None:
        catalog = scoped[1]
        if db_path is not None and Path(db_path) != catalog:
            raise ValueError("La ruta de seguimiento debe pertenecer al espacio activo.")
        return catalog
    if db_path is not None:
        return db_path
    return paths()[1]


@contextmanager
def _writer(db_path: Path | None):
    from .manager import get_connection

    path = _path(db_path)
    descriptor = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    os.close(descriptor)
    with get_connection(path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        init_tracking(conn)
        yield conn


@contextmanager
def _reader(
    db_path: Path | None, *, table: str = "jobbot_profile", snapshot: bool = False,
):
    from ..search import connect

    path = _path(db_path)
    if not path.is_file():
        yield None
        return
    with closing(connect(path)) as conn:
        if snapshot:
            conn.execute("BEGIN")
        initialized = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (table,),
        ).fetchone()
        yield conn if initialized else None


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _read_profile(conn: sqlite3.Connection | None) -> dict:
    row = conn.execute("SELECT data FROM jobbot_profile WHERE id=1").fetchone() if conn else None
    return normalize_profile(json.loads(row[0]) if row else {})


def get_profile(*, db_path: Path | None = None) -> dict:
    with _reader(db_path) as conn:
        return _read_profile(conn)


def save_profile(data: dict, *, db_path: Path | None = None) -> dict:
    with _writer(db_path) as conn:
        row = conn.execute("SELECT data FROM jobbot_profile WHERE id=1").fetchone()
        profile = normalize_profile(data, previous=json.loads(row[0]) if row else None)
        conn.execute(
            """INSERT INTO jobbot_profile VALUES (1, ?)
               ON CONFLICT(id) DO UPDATE SET data=excluded.data""",
            (_json(profile),),
        )
    return profile


def _read_tracking(conn: sqlite3.Connection | None) -> list[dict]:
    if conn is None:
        return []
    return [
        json.loads(row[0]) for row in conn.execute(
            "SELECT data FROM jobbot_tracking ORDER BY target_id"
        )
    ]


def list_tracking(*, db_path: Path | None = None) -> list[dict]:
    with _reader(db_path) as conn:
        return _read_tracking(conn)


def _history_event(created_at: str, operation_id: str, snapshot: str) -> dict:
    return dict(json.loads(snapshot), created_at=created_at, operation_id=operation_id)


def _read_history(conn: sqlite3.Connection | None, target_id: str) -> list[dict]:
    if conn is None:
        return []
    return [
        _history_event(*row) for row in conn.execute(
            """SELECT created_at, operation_id, snapshot FROM jobbot_tracking_history
               WHERE target_id=? ORDER BY id""",
            (target_id,),
        )
    ]


def history(target_id: str, *, db_path: Path | None = None) -> list[dict]:
    with _reader(db_path) as conn:
        return _read_history(conn, target_id)


def read_tracking_snapshot(target_id: str) -> dict:
    """Read profile, tracked records and target history from one SQLite snapshot."""
    with _reader(None, snapshot=True) as conn:
        return {
            "profile": _read_profile(conn),
            "tracking": _read_tracking(conn),
            "history": _read_history(conn, target_id),
        }


def read_tracking_target_snapshot(target_id: str) -> dict:
    """Read a single tracking record and its history from one SQLite snapshot."""
    with _reader(None, table="jobbot_tracking", snapshot=True) as conn:
        if conn is None:
            return {"tracking": None, "history": []}
        row = conn.execute(
            "SELECT data FROM jobbot_tracking WHERE target_id=?", (target_id,),
        ).fetchone()
        if row is None:
            return {"tracking": None, "history": []}
        return {"tracking": json.loads(row[0]), "history": _read_history(conn, target_id)}


def read_tracking_state(target_id: str) -> str | None:
    """Read only the current state of one target."""
    with _reader(None, table="jobbot_tracking", snapshot=True) as conn:
        if conn is None:
            return None
        row = conn.execute(
            "SELECT json_extract(data, '$.state') FROM jobbot_tracking WHERE target_id=?",
            (target_id,),
        ).fetchone()
        return row[0] if row is not None else None


def read_tracking_page(*, limit: int, after: str | None = None) -> dict:
    """Read a bounded page in target_id order with an exclusive cursor."""
    return _read_tracking_page(limit=limit, after=after, states_only=False)


def read_tracking_states_page(*, limit: int, after: str | None = None) -> dict:
    """Read a bounded page containing only target identifiers and states."""
    return _read_tracking_page(limit=limit, after=after, states_only=True)


def _read_tracking_page(*, limit: int, after: str | None, states_only: bool) -> dict:
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("El límite de seguimiento debe ser un entero entre 1 y 100.")
    if after is not None and not isinstance(after, str):
        raise ValueError("El cursor de seguimiento debe ser texto.")

    with _reader(None, table="jobbot_tracking", snapshot=True) as conn:
        if conn is None:
            return {"tracking": [], "next_cursor": None}
        projection = "json_extract(data, '$.state')" if states_only else "data"
        where = "" if after is None else "WHERE target_id > ?"
        params = (limit + 1,) if after is None else (after, limit + 1)
        rows = conn.execute(
            f"SELECT target_id, {projection} FROM jobbot_tracking {where} ORDER BY target_id LIMIT ?",
            params,
        ).fetchall()
        page = rows[:limit]
        records = (
            [{"target_id": target_id, "state": state} for target_id, state in page]
            if states_only
            else [json.loads(data) for _, data in page]
        )
        return {
            "tracking": records,
            "next_cursor": rows[limit - 1][0] if len(rows) > limit else None,
        }


def read_tracking_history_page(
    target_id: str, *, limit: int, after: int | None = None,
) -> dict:
    """Read history in ascending row ID order with an exclusive cursor."""
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("El límite del historial debe ser un entero entre 1 y 100.")
    if after is not None and (type(after) is not int or not -(2**63) <= after < 2**63):
        raise ValueError("El cursor del historial debe ser un entero de 64 bits.")

    with _reader(None, table="jobbot_tracking_history", snapshot=True) as conn:
        if conn is None:
            return {"history": [], "next_cursor": None}
        if after is None:
            rows = conn.execute(
                """SELECT id, created_at, operation_id, snapshot FROM jobbot_tracking_history
                   WHERE target_id = ? ORDER BY id LIMIT ?""",
                (target_id, limit + 1),
            ).fetchall()
        else:
            rows = conn.execute(
                """SELECT id, created_at, operation_id, snapshot FROM jobbot_tracking_history
                   WHERE target_id = ? AND id > ? ORDER BY id LIMIT ?""",
                (target_id, after, limit + 1),
            ).fetchall()
        return {
            "history": [_history_event(*row[1:]) for row in rows[:limit]],
            "next_cursor": rows[limit - 1][0] if len(rows) > limit else None,
        }


def _text(value, limit: int) -> str:
    if not isinstance(value, str) or len(value) > limit or any(
        not (char.isprintable() or char in "\n\t") for char in value
    ):
        raise ValueError("Texto de seguimiento inválido.")
    return value.strip()


def _date(value) -> str:
    if value in (None, ""):
        return ""
    if not isinstance(value, str):
        raise ValueError("Usá una fecha ISO (AAAA-MM-DD).")
    if date.fromisoformat(value).isoformat() != value:
        raise ValueError("Usá una fecha ISO (AAAA-MM-DD).")
    return value


def _patch(data: dict) -> tuple[str, int | None, dict]:
    if not isinstance(data, dict) or data.keys() - {
        *_FIELDS, *_DATES, "kind", "state", "favorite", "version", "operation_id",
    }:
        raise ValueError("Campos de seguimiento inválidos.")
    operation = _text(data.get("operation_id", ""), 160)
    version = data.get("version")
    if not operation or (version is not None and (type(version) is not int or version < 0)):
        raise ValueError("Se requiere operation_id y una versión válida.")
    patch = {key: _text(data[key], limit) for key, limit in _FIELDS.items() if key in data}
    patch.update({key: _date(data[key]) for key in _DATES if key in data})
    for key, allowed in (("kind", KINDS), ("state", STATES)):
        if key in data:
            if data[key] not in allowed:
                raise ValueError("Tipo o estado de seguimiento inválido.")
            patch[key] = data[key]
    if "favorite" in data:
        if type(data["favorite"]) is not bool:
            raise ValueError("Favorito debe ser verdadero o falso.")
        patch["favorite"] = data["favorite"]
    return operation, version, patch


def save_tracking(target_id: str, data: dict, *, db_path: Path | None = None) -> dict:
    """Create or update a record and append its history atomically."""
    target_id = _text(target_id, 200)
    operation, version, patch = _patch(data)
    request = _json([target_id, version, patch])
    with _writer(db_path) as conn:
        replay = conn.execute(
            "SELECT request, snapshot FROM jobbot_tracking_history WHERE operation_id=?",
            (operation,),
        ).fetchone()
        if replay:
            if replay[0] != request:
                raise RuntimeError("La operación ya se usó con otros datos.")
            return json.loads(replay[1])

        row = conn.execute(
            "SELECT data, version, manual_key FROM jobbot_tracking WHERE target_id=?",
            (target_id,),
        ).fetchone()
        if (row and version != row[1]) or (not row and version not in (None, 0)):
            raise RuntimeError("El seguimiento cambió. Volvé a cargarlo.")

        if row:
            record = json.loads(row[0])
            if patch.get("kind", record["kind"]) != record["kind"]:
                raise ValueError("El tipo de seguimiento es fijo.")
        else:
            record = dict.fromkeys((*_FIELDS, *_DATES), "")
            record.update(
                target_id=target_id or "manual-" + uuid4().hex,
                kind=patch.get("kind", "vinculada"), state="nueva", favorite=False,
            )

        record.update(patch, version=(row[1] if row else 0) + 1)
        if record["kind"] == "espontanea" and (not record["employer"] or record["role"]):
            raise ValueError("Una espontánea requiere empresa y se registra sin vacante.")
        if record["kind"] == "vinculada" and record["target_id"].startswith("manual-") and (
            not record["role"] or not record["employer"]
        ):
            raise ValueError("Una vacante manual requiere empresa y puesto.")
        if (record["state"] in _APPLIED or record["applied_on"]) and (
            not record["applied_on"] or not record["channel"]
        ):
            raise ValueError("Registrá la fecha y el canal de postulación.")

        manual_key = None
        if record["target_id"].startswith("manual-"):
            manual_key = _json([record["kind"], fold(record["employer"]), fold(record["role"])])
        elif record["kind"] == "espontanea" and record["target_id"].startswith("vac-"):
            raise ValueError("Una espontánea se vincula con una empresa.")
        elif record["kind"] == "vinculada" and record["target_id"].startswith("emp-"):
            raise ValueError("El seguimiento vinculado requiere una vacante.")

        existing_id = conn.execute(
            "SELECT target_id FROM jobbot_tracking WHERE manual_key=?", (manual_key,),
        ).fetchone()
        if existing_id and existing_id[0] != record["target_id"]:
            raise RuntimeError("Ya existe un seguimiento manual para ese destino.")

        snapshot = _json(record)
        if row:
            conn.execute(
                "UPDATE jobbot_tracking SET manual_key=?, data=?, version=? WHERE target_id=?",
                (manual_key, snapshot, record["version"], record["target_id"]),
            )
        else:
            conn.execute(
                "INSERT INTO jobbot_tracking VALUES (?, ?, ?, ?, ?)",
                (record["target_id"], record["kind"], manual_key, snapshot, record["version"]),
            )
        conn.execute(
            """INSERT INTO jobbot_tracking_history
               (operation_id,target_id,created_at,request,snapshot) VALUES (?,?,?,?,?)""",
            (operation, record["target_id"], datetime.now(timezone.utc).isoformat(), request, snapshot),
        )
    return record


def _discard_record(row: sqlite3.Row) -> dict:
    record = dict(row)
    record["discarded"] = bool(record["discarded"])
    return record


def list_discards(*, db_path: Path | None = None) -> dict[str, dict]:
    """Read explicit decisions by identity, including restorations, without migrating."""
    with _reader(db_path, table="jobbot_discards") as conn:
        if conn is None:
            return {}
        return {
            row["target_id"]: _discard_record(row)
            for row in conn.execute("SELECT * FROM jobbot_discards")
        }


def _discard_now() -> datetime:
    return datetime.now(timezone.utc)


def _discard_key(value: str, limit: int) -> str:
    key = _text(value, limit)
    if not key or not key.isprintable():
        raise ValueError("Identificador de descarte inválido.")
    return key


def _apply_discard(
    target_id: str,
    discarded: bool,
    *,
    operation_id: str,
    version: int,
    undo_of: str | None,
    db_path: Path | None,
) -> dict:
    target_id = _discard_key(target_id, 200)
    operation_id = _discard_key(operation_id, 160)
    if type(discarded) is not bool or type(version) is not int or version < 0:
        raise ValueError("Estado o versión de descarte inválidos.")
    request = _json([target_id, discarded, version, undo_of])

    with _writer(db_path) as conn:
        replay = conn.execute(
            "SELECT request, snapshot FROM jobbot_discard_ops WHERE operation_id=?",
            (operation_id,),
        ).fetchone()
        if replay is not None:
            if replay["request"] != request:
                raise RuntimeError("La operación de descarte ya se usó con otros datos.")
            return json.loads(replay["snapshot"])

        row = conn.execute(
            "SELECT * FROM jobbot_discards WHERE target_id=?", (target_id,)
        ).fetchone()
        if version != (row["version"] if row is not None else 0):
            raise RuntimeError("El descarte cambió. Volvé a cargarlo.")

        now = _discard_now()
        if undo_of is not None:
            if row is None or row["discard_operation_id"] != undo_of:
                raise RuntimeError("El descarte ya cambió o se restauró.")
            changed_at = datetime.fromisoformat(row["changed_at"])
            undo_until = datetime.fromisoformat(row["undo_until"])
            if not changed_at <= now < undo_until:
                raise RuntimeError("Venció el plazo para deshacer. Podés restaurar el aviso.")

        if row is not None and bool(row["discarded"]) == discarded:
            # The desired state was already set. A repeated click must not reopen the undo window.
            result = _discard_record(row)
        else:
            result = {
                "target_id": target_id,
                "discarded": discarded,
                "version": version + 1,
                "changed_at": now.isoformat(),
                "discard_operation_id": operation_id if discarded else None,
                "undo_until": (
                    (now + timedelta(seconds=DISCARD_UNDO_SECONDS)).isoformat()
                    if discarded else None
                ),
            }
            conn.execute(
                """INSERT INTO jobbot_discards
                   (target_id, discarded, version, changed_at, discard_operation_id, undo_until)
                   VALUES (:target_id, :discarded, :version, :changed_at, :discard_operation_id, :undo_until)
                   ON CONFLICT(target_id) DO UPDATE SET
                       discarded=excluded.discarded, version=excluded.version,
                       changed_at=excluded.changed_at, discard_operation_id=excluded.discard_operation_id,
                       undo_until=excluded.undo_until""",
                result,
            )
        conn.execute(
            """INSERT INTO jobbot_discard_ops (operation_id, target_id, request, snapshot)
               VALUES (?, ?, ?, ?)""",
            (operation_id, target_id, request, _json(result)),
        )
    return result


def set_discarded(
    target_id: str,
    discarded: bool,
    *,
    operation_id: str,
    version: int,
    db_path: Path | None = None,
) -> dict:
    """Store a discard or an explicit restoration, independent of application tracking.

    Use version 0 if there is no decision for the identity. A false decision remains
    available so it can override a legacy discard flag during search.
    """
    return _apply_discard(
        target_id, discarded, operation_id=operation_id, version=version,
        undo_of=None, db_path=db_path,
    )


def undo_discard(
    target_id: str,
    discard_operation_id: str,
    *,
    operation_id: str,
    version: int,
    db_path: Path | None = None,
) -> dict:
    """Restore only the specified current discard within its server-side undo window."""
    return _apply_discard(
        target_id, False, operation_id=operation_id, version=version,
        undo_of=_discard_key(discard_operation_id, 160), db_path=db_path,
    )


OVERRIDE_SHIFTS = ("Completa", "Parcial", "Rotativa")
OVERRIDE_CHANNELS = ("Formulario", "Correo", "WhatsApp", "Presencial", "Teléfono")
_OVERRIDE_TEXT_LIMITS = {
    "role": 250,
    "employer": 250,
    "location": 200,
    "modality": 120,
}


def _clean_override_fields(data: dict) -> dict:
    if not isinstance(data, dict) or data.keys() - {
        *_OVERRIDE_TEXT_LIMITS, "shift", "until", "channels", "requirements",
    }:
        raise ValueError("Campos de corrección inválidos.")
    cleaned: dict = {}
    for key, limit in _OVERRIDE_TEXT_LIMITS.items():
        if key in data:
            val = _text(data[key], limit)
            if val:
                cleaned[key] = val
    if "shift" in data:
        shift = _text(data["shift"], 40)
        if shift:
            if shift not in OVERRIDE_SHIFTS:
                raise ValueError("Jornada inválida.")
            cleaned["shift"] = shift
    if "until" in data:
        until = _date(data["until"])
        if until:
            cleaned["until"] = until
    if "channels" in data:
        raw_channels = data["channels"]
        if not isinstance(raw_channels, (list, tuple)):
            raise ValueError("Canales inválidos.")
        channels: list[str] = []
        for item in raw_channels:
            ch = _text(item, 60)
            if not ch:
                continue
            if ch not in OVERRIDE_CHANNELS:
                raise ValueError("Canal inválido.")
            if ch not in channels:
                channels.append(ch)
        if channels:
            cleaned["channels"] = channels
    if "requirements" in data:
        raw_reqs = data["requirements"]
        if not isinstance(raw_reqs, (list, tuple)) or len(raw_reqs) > 40:
            raise ValueError("Requisitos inválidos (máximo 40 líneas).")
        reqs: list[str] = []
        for item in raw_reqs:
            line = _text(item, 400)
            if line and line not in reqs:
                reqs.append(line)
        if reqs:
            cleaned["requirements"] = reqs
    return cleaned


def _override_record(row: sqlite3.Row) -> dict:
    return {
        "target_id": row["target_id"],
        "fields": json.loads(row["data"]),
        "version": row["version"],
        "updated_at": row["updated_at"],
    }


def list_overrides(*, db_path: Path | None = None) -> dict[str, dict]:
    """Read manual extracted-field overrides without creating or migrating storage."""
    with _reader(db_path, table="jobbot_overrides") as conn:
        if conn is None:
            return {}
        return {
            row["target_id"]: _override_record(row)
            for row in conn.execute("SELECT * FROM jobbot_overrides")
        }


def save_override(
    target_id: str,
    fields: dict,
    *,
    operation_id: str,
    version: int,
    migrate_from: str = "",
    migrate_version: int | None = None,
    conflict_ids: tuple[str, ...] = (),
    db_path: Path | None = None,
) -> dict:
    """Persist manual corrections for extracted fields without touching origin, tracking, or discards.

    When ``migrate_from`` is provided, atomically moves the override and its operation
    history from the historical alias to ``target_id`` while checking optimistic concurrency
    on both rows inside a single SQLite write transaction.
    """
    target_id = _discard_key(target_id, 200)
    operation_id = _discard_key(operation_id, 160)
    if type(version) is not int or version < 0:
        raise ValueError("Versión de corrección inválida.")
    if migrate_from:
        migrate_from = _discard_key(migrate_from, 200)
        if migrate_from == target_id or type(migrate_version) is not int or migrate_version < 1:
            raise ValueError("Alias de corrección inválido.")
    elif migrate_version is not None:
        raise ValueError("Alias de corrección inválido.")
    cleaned = _clean_override_fields(fields)
    request = (
        _json([target_id, cleaned, version, migrate_from, migrate_version])
        if migrate_from
        else _json([target_id, cleaned, version])
    )
    with _writer(db_path) as conn:
        replay = conn.execute(
            "SELECT request, snapshot FROM jobbot_override_ops WHERE operation_id=?",
            (operation_id,),
        ).fetchone()
        if replay is not None:
            if replay["request"] != request:
                raise RuntimeError("La operación de corrección ya se usó con otros datos.")
            return json.loads(replay["snapshot"])
        row = conn.execute(
            "SELECT * FROM jobbot_overrides WHERE target_id=?", (target_id,)
        ).fetchone()
        if version != (row["version"] if row is not None else 0):
            raise RuntimeError("La corrección cambió. Volvé a cargar la oportunidad.")
        now = datetime.now(timezone.utc).isoformat()
        if migrate_from:
            src_row = conn.execute(
                "SELECT * FROM jobbot_overrides WHERE target_id=?", (migrate_from,)
            ).fetchone()
            if src_row is None or src_row["version"] != migrate_version:
                raise RuntimeError("La corrección cambió. Volvé a cargar la oportunidad.")
            if row is not None:
                raise RuntimeError("Ya existe una corrección en el destino.")
            result = {
                "target_id": target_id,
                "fields": cleaned,
                "version": max(version, migrate_version) + 1,
                "updated_at": now,
            }
            conn.execute(
                """INSERT INTO jobbot_overrides (target_id, data, version, updated_at)
                   VALUES (?, ?, ?, ?)""",
                (target_id, _json(cleaned), result["version"], now),
            )
            conn.execute(
                "UPDATE jobbot_override_ops SET target_id=? WHERE target_id=?",
                (target_id, migrate_from),
            )
            conn.execute("DELETE FROM jobbot_overrides WHERE target_id=?", (migrate_from,))
        else:
            other_aliases = tuple(
                alias for alias in conflict_ids if isinstance(alias, str) and alias and alias != target_id
            )
            if other_aliases:
                placeholders = ",".join("?" for _ in other_aliases)
                existing_alias = conn.execute(
                    f"SELECT 1 FROM jobbot_overrides WHERE target_id IN ({placeholders}) LIMIT 1",
                    other_aliases,
                ).fetchone()
                if existing_alias is not None:
                    raise RuntimeError("La corrección cambió en un alias anterior. Recargá la oportunidad.")
            result = {
                "target_id": target_id,
                "fields": cleaned,
                "version": version + 1,
                "updated_at": now,
            }
            conn.execute(
                """INSERT INTO jobbot_overrides (target_id, data, version, updated_at)
                   VALUES (?, ?, ?, ?)
                   ON CONFLICT(target_id) DO UPDATE SET
                       data=excluded.data, version=excluded.version, updated_at=excluded.updated_at""",
                (target_id, _json(cleaned), result["version"], now),
            )
        conn.execute(
            """INSERT INTO jobbot_override_ops (operation_id, target_id, request, snapshot)
               VALUES (?, ?, ?, ?)""",
            (operation_id, target_id, request, _json(result)),
        )
    return result
