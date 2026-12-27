"""Discard persistence with isolated SQLite data and a controlled UTC clock."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
import sqlite3

import pytest

from jobbot.db import manager, tracking


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    path = tmp_path / "synthetic.sqlite"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(path))
    return path


@pytest.fixture
def clock(monkeypatch):
    at = datetime(2026, 12, 27, 18, tzinfo=timezone.utc)
    calls = [at]
    monkeypatch.setattr(tracking, "_discard_now", lambda: calls[0])
    return calls


def test_empty_read_has_no_side_effects(catalog):
    assert tracking.list_discards() == {}
    assert not catalog.exists()
    catalog.touch()
    assert tracking.list_discards(db_path=catalog) == {}
    assert catalog.read_bytes() == b""


def test_discard_restore_and_reopen_preserve_tracking(catalog, clock):
    target = "vac-cit-caja"
    original = tracking.save_tracking(target, {
        "operation_id": "save-application", "state": "postulada",
        "employer": "Comercio Faro Demo", "role": "Caja", "favorite": True,
        "notes": "Notas locales", "channel": "Presencial", "applied_on": "2026-12-26",
        "reminder": "2026-12-30", "next_action": "Consultar", "cv": "CV_Demo",
    })
    events = tracking.history(target)
    hidden = tracking.set_discarded(target, True, operation_id="discard-1", version=0)
    assert hidden == {
        "target_id": target, "discarded": True, "version": 1,
        "changed_at": clock[0].isoformat(), "discard_operation_id": "discard-1",
        "undo_until": (clock[0] + timedelta(seconds=tracking.DISCARD_UNDO_SECONDS)).isoformat(),
    }
    assert tracking.list_discards(db_path=catalog) == {target: hidden}
    clock[0] += timedelta(minutes=5)
    restored = tracking.set_discarded(target, False, operation_id="restore-1", version=1)
    assert restored["version"] == 2 and not restored["discarded"]
    assert restored["discard_operation_id"] is None and restored["undo_until"] is None
    assert tracking.list_discards(db_path=catalog) == {target: restored}
    assert tracking.list_tracking(db_path=catalog) == [original]
    assert tracking.history(target, db_path=catalog) == events


def test_undo_expiration_retries_and_stale_origin(catalog, clock):
    target = "vac-demo"
    discard = tracking.set_discarded(target, True, operation_id="d1", version=0)
    clock[0] += timedelta(seconds=tracking.DISCARD_UNDO_SECONDS - 1)
    again = tracking.set_discarded(target, True, operation_id="already-discarded", version=1)
    assert again == discard
    with pytest.raises(RuntimeError, match="ya cambió"):
        tracking.undo_discard(target, "already-discarded", operation_id="undo-wrong", version=1)

    undo = tracking.undo_discard(target, "d1", operation_id="undo-1", version=1)
    assert undo["version"] == 2 and not undo["discarded"]
    new = tracking.set_discarded(target, True, operation_id="d2", version=2)
    clock[0] += timedelta(seconds=tracking.DISCARD_UNDO_SECONDS)
    assert tracking.undo_discard(target, "d1", operation_id="undo-1", version=1) == undo
    assert tracking.list_discards() == {target: new}
    with pytest.raises(RuntimeError, match="ya cambió"):
        tracking.undo_discard(target, "d1", operation_id="undo-stale", version=3)
    with pytest.raises(RuntimeError, match="Venció"):
        tracking.undo_discard(target, "d2", operation_id="undo-too-late", version=3)
    assert tracking.list_discards() == {target: new}


def test_independent_bulk_decisions_and_legacy_restore_marker(catalog):
    restored = tracking.set_discarded("vac-cit-before-32", False, operation_id="r", version=0)
    hidden = tracking.set_discarded("vac-web", True, operation_id="d", version=0)
    assert tracking.list_discards() == {"vac-cit-before-32": restored, "vac-web": hidden}
    assert not restored["discarded"] and restored["version"] == 1
    assert tracking.list_tracking() == []
    assert tracking.history("vac-web") == []
    with pytest.raises(RuntimeError, match="ya se usó"):
        tracking.set_discarded("vac-other", True, operation_id="d", version=0)
    with pytest.raises(RuntimeError, match="Volvé a cargarlo"):
        tracking.set_discarded("vac-web", False, operation_id="stale", version=0)
    assert tracking.list_discards() == {"vac-cit-before-32": restored, "vac-web": hidden}


def test_concurrent_retry_and_rollback(catalog):
    with ThreadPoolExecutor(2) as workers:
        results = list(workers.map(
            lambda _: tracking.set_discarded("vac-one", True, operation_id="same", version=0),
            range(2),
        ))
    assert results[0] == results[1]
    with closing(sqlite3.connect(catalog)) as conn, conn:
        assert conn.execute("SELECT count(*) FROM jobbot_discard_ops").fetchone() == (1,)
        conn.execute("""CREATE TRIGGER reject_operation BEFORE INSERT ON jobbot_discard_ops
                        BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        tracking.set_discarded("vac-one", False, operation_id="rollback", version=1)
    assert tracking.list_discards() == {"vac-one": results[0]}


def test_additive_legacy_migration_preserves_profile_and_history(catalog, monkeypatch):
    install = tracking.init_tracking

    def legacy_schema(conn):
        for statement in tracking._DDL:
            if "jobbot_discard" not in statement:
                conn.execute(statement)

    with monkeypatch.context() as patch:
        patch.setattr(tracking, "init_tracking", legacy_schema)
        manager.init_db(catalog)
        profile = tracking.save_profile({"city": "Miramar"})
        record = tracking.save_tracking("vac-old", {
            "operation_id": "legacy", "state": "guardada", "favorite": True, "notes": "Historial previo",
        })
    events = tracking.history("vac-old")
    prior_bytes = catalog.read_bytes()
    assert tracking.list_discards() == {}
    assert catalog.read_bytes() == prior_bytes
    assert tracking.init_tracking is install

    manager.init_db(catalog)
    hidden = tracking.set_discarded("vac-old", True, operation_id="new", version=0)
    manager.init_db(catalog)
    assert tracking.list_discards() == {"vac-old": hidden}
    assert tracking.get_profile() == profile
    assert tracking.list_tracking() == [record]
    assert tracking.history("vac-old") == events
    with closing(sqlite3.connect(catalog)) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []


@pytest.mark.parametrize("target, discarded, op, version", [
    ("", True, "op", 0), ("vac-x", "true", "op", 0),
    ("vac-x", True, "op", True), ("vac-x", True, "op", -1),
    ("vac-x", True, "", 0), ("vac-\ntarget", True, "op", 0),
])
def test_invalid_discard_input_fails_without_writes(catalog, target, discarded, op, version):
    with pytest.raises(ValueError):
        tracking.set_discarded(target, discarded, operation_id=op, version=version)
    assert not catalog.exists()
