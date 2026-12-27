"""Local search profile and application tracking, independent of delivery."""

from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import date, datetime, timezone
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
)


def init_tracking(conn: sqlite3.Connection) -> None:
    """Apply this additive schema inside the caller's SQLite transaction."""
    for statement in _DDL:
        conn.execute(statement)


def _path(db_path: Path | None) -> Path:
    if db_path is not None:
        return db_path
    from ..search import paths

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
def _reader(db_path: Path | None):
    from ..search import connect

    path = _path(db_path)
    if not path.is_file():
        yield None
        return
    with closing(connect(path)) as conn:
        initialized = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='jobbot_profile'"
        ).fetchone()
        yield conn if initialized else None


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def get_profile(*, db_path: Path | None = None) -> dict:
    with _reader(db_path) as conn:
        row = conn.execute("SELECT data FROM jobbot_profile WHERE id=1").fetchone() if conn else None
        return normalize_profile(json.loads(row[0]) if row else {})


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


def list_tracking(*, db_path: Path | None = None) -> list[dict]:
    with _reader(db_path) as conn:
        if conn is None:
            return []
        return [
            json.loads(row[0]) for row in conn.execute(
                "SELECT data FROM jobbot_tracking ORDER BY target_id"
            )
        ]


def history(target_id: str, *, db_path: Path | None = None) -> list[dict]:
    with _reader(db_path) as conn:
        if conn is None:
            return []
        return [
            dict(json.loads(snapshot), created_at=created_at, operation_id=operation_id)
            for created_at, operation_id, snapshot in conn.execute(
                """SELECT created_at, operation_id, snapshot FROM jobbot_tracking_history
                   WHERE target_id=? ORDER BY id""",
                (target_id,),
            )
        ]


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
