"""Coverage for the internal workspace tracking entry point."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import sqlite3
from threading import Barrier

import pytest

from jobbot import search
from jobbot.db import tracking
from jobbot.search import paths, workspace_paths

TARGET = "vac-sintetica"


@pytest.fixture
def personal_catalog(tmp_path, monkeypatch):
    catalog = tmp_path / "personal.db"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    return catalog


def read_workspace(**kwargs):
    from jobbot.workspace_tracking import read_workspace_tracking

    return read_workspace_tracking(**kwargs)


def seed(root, name, city, state):
    folder = root / name
    folder.mkdir()
    with workspace_paths(root, name):
        profile = tracking.save_profile({"city": city})
        other = tracking.save_tracking("otra-vacante", {"operation_id": "otra", "state": "nueva"})
        record = tracking.save_tracking(TARGET, {"operation_id": "crear", "state": state})
    return profile, other, record


def test_workspace_tracking_isolates_concurrent_reads(tmp_path, personal_catalog, monkeypatch):
    expected = {
        "Norte": seed(tmp_path, "Norte", "Batán", "guardada"),
        "Sur": seed(tmp_path, "Sur", "Miramar", "revisada"),
    }
    barrier = Barrier(2, timeout=5)
    read_profile = tracking._read_profile

    def concurrent_profile(*args, **kwargs):
        barrier.wait()
        return read_profile(*args, **kwargs)

    monkeypatch.setattr(tracking, "_read_profile", concurrent_profile)
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = {
            name: executor.submit(read_workspace, root=tmp_path, workspace_id=name, target_id=TARGET)
            for name in expected
        }
        for name, future in futures.items():
            profile, other, record = expected[name]
            result = future.result()
            assert result["profile"] == profile
            assert result["tracking"] == [other, record]
            assert [(event["target_id"], event["state"]) for event in result["history"]] == [
                (TARGET, record["state"]),
            ]
    assert paths()[1] == personal_catalog
    assert not personal_catalog.exists()


def test_workspace_tracking_rejects_foreign_paths_before_reading(tmp_path, personal_catalog, monkeypatch):
    root = tmp_path / "espacios"
    root.mkdir()
    outside = tmp_path / "Fuera"
    outside.mkdir()
    (root / "Ajeno").symlink_to(outside, target_is_directory=True)
    (root / "Catalogo").mkdir()
    (root / "Catalogo" / "jobbot.db").symlink_to(personal_catalog)

    def unexpected_read(*args, **kwargs):
        pytest.fail("El espacio inválido no debe iniciar lecturas de seguimiento.")

    monkeypatch.setattr(tracking, "read_tracking_snapshot", unexpected_read)
    for name in ("Ajeno", "Catalogo", "../Fuera", "Ausente"):
        with pytest.raises(ValueError):
            read_workspace(root=root, workspace_id=name, target_id=TARGET)
        assert paths()[1] == personal_catalog
    assert not personal_catalog.exists()


def test_workspace_tracking_restores_caller_scope_after_read_error(
    tmp_path, personal_catalog, monkeypatch,
):
    (tmp_path / "Exterior").mkdir()
    seed(tmp_path, "Interior", "Batán", "guardada")
    opened = []

    def failing_history(conn, target_id):
        assert conn.in_transaction
        opened.append(conn)
        assert target_id == TARGET
        assert paths()[1] == tmp_path / "Interior" / "jobbot.db"
        raise RuntimeError("Falla sintética")

    monkeypatch.setattr(tracking, "_read_history", failing_history)
    with workspace_paths(tmp_path, "Exterior"):
        original = paths()
        with pytest.raises(RuntimeError, match="Falla sintética"):
            read_workspace(root=tmp_path, workspace_id="Interior", target_id=TARGET)
        assert paths() == original
        assert len(opened) == 1
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            opened[0].execute("SELECT 1")
    assert paths()[1] == personal_catalog


def test_workspace_tracking_preserves_existing_data_and_does_not_create_missing_catalog(
    tmp_path, personal_catalog,
):
    profile, other, record = seed(tmp_path, "Poblado", "Batán", "guardada")
    populated = tmp_path / "Poblado"
    before = {file.name: (file.read_bytes(), file.stat().st_mtime_ns) for file in populated.iterdir()}
    result = read_workspace(root=tmp_path, workspace_id="Poblado", target_id=TARGET)
    assert result["profile"] == profile
    assert result["tracking"] == [other, record]
    assert len(result["history"]) == 1
    assert {file.name: (file.read_bytes(), file.stat().st_mtime_ns) for file in populated.iterdir()} == before

    empty = tmp_path / "Vacio"
    empty.mkdir()
    result = read_workspace(root=tmp_path, workspace_id="Vacio", target_id=TARGET)
    assert result == {"profile": tracking.get_profile(), "tracking": [], "history": []}
    assert not list(empty.iterdir())
    assert not personal_catalog.exists()


def test_workspace_tracking_requires_explicit_root_workspace_and_target(tmp_path):
    from jobbot.workspace_tracking import read_workspace_tracking

    required = {"root": tmp_path, "workspace_id": "Espacio", "target_id": TARGET}
    for omitted in required:
        with pytest.raises(TypeError, match=omitted):
            read_workspace_tracking(**{k: v for k, v in required.items() if k != omitted})

    (tmp_path / "Espacio").mkdir()
    with pytest.raises(ValueError, match="objetivo"):
        read_workspace_tracking(root=tmp_path, workspace_id="Espacio", target_id=" ")


def test_workspace_tracking_reads_one_snapshot_during_wal_commit(tmp_path, monkeypatch):
    workspace_id = "Espacio"
    profile, other, record = seed(tmp_path, workspace_id, "Batán", "guardada")
    catalog = tmp_path / workspace_id / "jobbot.db"
    with closing(sqlite3.connect(catalog)) as conn:
        assert conn.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)

    update = {"operation_id": "actualizar", "version": record["version"], "state": "revisada"}
    committed = []
    connect = search.connect

    def before_history(statement):
        if "FROM jobbot_tracking_history" in statement and not committed:
            committed.append(tracking.save_tracking(TARGET, update))

    def connect_with_interleaving(path):
        conn = connect(path)
        conn.set_trace_callback(before_history)
        return conn

    monkeypatch.setattr(search, "connect", connect_with_interleaving)
    query = {"root": tmp_path, "workspace_id": workspace_id, "target_id": TARGET}
    first = read_workspace(**query)
    assert len(committed) == 1, "El escritor debe confirmar durante la primera lectura."
    assert first["profile"] == profile
    assert first["tracking"] == [other, record]
    assert [event["state"] for event in first["history"]] == ["guardada"]

    second = read_workspace(**query)
    assert second["tracking"] == [other, committed[0]]
    assert [event["state"] for event in second["history"]] == ["guardada", "revisada"]


def read_workspace_target(**kwargs):
    from jobbot.workspace_tracking import read_workspace_tracking_target

    return read_workspace_tracking_target(**kwargs)


def test_workspace_target_reads_only_the_requested_record(tmp_path):
    workspace_id = "Espacio"
    seed(tmp_path, workspace_id, "Batán", "guardada")
    target_id = "vac-d'abril"
    with workspace_paths(tmp_path, workspace_id):
        record = tracking.save_tracking(target_id, {"operation_id": "literal", "state": "revisada"})
        expected_history = tracking.history(target_id)
        catalog = paths()[1]
    with closing(sqlite3.connect(catalog)) as conn, conn:
        conn.execute("UPDATE jobbot_profile SET data='invalid'")
        conn.execute("UPDATE jobbot_tracking SET data='invalid' WHERE target_id=?", ("otra-vacante",))
        conn.execute(
            "UPDATE jobbot_tracking_history SET snapshot='invalid' WHERE target_id=?", ("otra-vacante",),
        )

    query = {"root": tmp_path, "workspace_id": workspace_id}
    assert read_workspace_target(**query, target_id=target_id) == {
        "tracking": record,
        "history": expected_history,
    }
    assert read_workspace_target(**query, target_id="ausente") == {"tracking": None, "history": []}


def test_workspace_target_does_not_create_missing_catalog(tmp_path, personal_catalog):
    empty = tmp_path / "Vacio"
    empty.mkdir()

    assert read_workspace_target(root=tmp_path, workspace_id="Vacio", target_id=TARGET) == {
        "tracking": None,
        "history": [],
    }
    assert not list(empty.iterdir())
    assert not personal_catalog.exists()


def test_workspace_target_isolates_concurrent_reads(tmp_path, personal_catalog, monkeypatch):
    records = {
        "Norte": seed(tmp_path, "Norte", "Batán", "guardada")[2],
        "Sur": seed(tmp_path, "Sur", "Miramar", "revisada")[2],
    }
    barrier = Barrier(2, timeout=5)
    read_history = tracking._read_history

    def concurrent_history(conn, target_id):
        assert conn.in_transaction
        barrier.wait()
        return read_history(conn, target_id)

    monkeypatch.setattr(tracking, "_read_history", concurrent_history)
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = {
            name: executor.submit(read_workspace_target, root=tmp_path, workspace_id=name, target_id=TARGET)
            for name in records
        }
        for name, future in futures.items():
            result = future.result()
            assert result["tracking"] == records[name]
            assert [event["state"] for event in result["history"]] == [records[name]["state"]]
    assert not personal_catalog.exists()


def read_workspace_page(**kwargs):
    from jobbot.workspace_tracking import read_workspace_tracking_page

    return read_workspace_tracking_page(**kwargs)


def test_workspace_page_uses_exclusive_key_cursor_and_reports_end(tmp_path):
    seed(tmp_path, "Espacio", "Batán", "guardada")
    with workspace_paths(tmp_path, "Espacio"):
        tracking.save_tracking("vac-d'abril", {"operation_id": "literal"})
        expected = tracking.list_tracking()

    query = {"root": tmp_path, "workspace_id": "Espacio"}
    first = read_workspace_page(**query, limit=2)
    assert first == {"tracking": expected[:2], "next_cursor": "vac-d'abril"}
    last = read_workspace_page(**query, limit=1, after=first["next_cursor"])
    assert last == {"tracking": expected[2:], "next_cursor": None}
    assert read_workspace_page(**query, limit=100, after=TARGET) == {
        "tracking": [], "next_cursor": None,
    }


def test_workspace_page_leaves_lookahead_and_unrelated_data_undecoded(tmp_path):
    _, first, _ = seed(tmp_path, "Espacio", "Batán", "guardada")
    catalog = tmp_path / "Espacio" / "jobbot.db"
    with closing(sqlite3.connect(catalog)) as conn, conn:
        conn.execute("UPDATE jobbot_profile SET data='invalid'")
        conn.execute("UPDATE jobbot_tracking_history SET snapshot='invalid'")
        conn.execute("UPDATE jobbot_tracking SET data='invalid' WHERE target_id=?", (TARGET,))

    assert read_workspace_page(root=tmp_path, workspace_id="Espacio", limit=1) == {
        "tracking": [first], "next_cursor": first["target_id"],
    }


def test_workspace_page_validates_limit_and_handles_missing_catalog(tmp_path, personal_catalog):
    empty = tmp_path / "Vacio"
    empty.mkdir()
    query = {"root": tmp_path, "workspace_id": "Vacio"}
    for invalid in (0, -1, 101, True, 1.0, "1", None):
        with pytest.raises(ValueError, match="límite"):
            read_workspace_page(**query, limit=invalid)
    with pytest.raises(ValueError, match="cursor"):
        read_workspace_page(**query, limit=1, after=0)
    for limit in (1, 100):
        assert read_workspace_page(**query, limit=limit) == {"tracking": [], "next_cursor": None}
    assert not list(empty.iterdir())
    assert not personal_catalog.exists()


def test_workspace_page_isolates_concurrent_reads(tmp_path, personal_catalog, monkeypatch):
    records = {
        "Norte": seed(tmp_path, "Norte", "Batán", "guardada")[2],
        "Sur": seed(tmp_path, "Sur", "Miramar", "revisada")[2],
    }
    barrier = Barrier(2, timeout=5)
    connect = search.connect

    def concurrent_connect(path):
        barrier.wait()
        return connect(path)

    monkeypatch.setattr(search, "connect", concurrent_connect)
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = {
            name: executor.submit(
                read_workspace_page, root=tmp_path, workspace_id=name, limit=1, after="otra-vacante",
            )
            for name in records
        }
        for name, future in futures.items():
            assert future.result() == {"tracking": [records[name]], "next_cursor": None}
    assert not personal_catalog.exists()


def read_workspace_history_page(**kwargs):
    from jobbot.workspace_tracking import read_workspace_tracking_history_page

    return read_workspace_tracking_history_page(**kwargs)


def test_workspace_history_page_follows_exclusive_ids_across_interleaved_targets(tmp_path):
    workspace_id = "Espacio"
    seed(tmp_path, workspace_id, "Batán", "guardada")
    target_id = "vac-d'abril"
    with workspace_paths(tmp_path, workspace_id):
        first_record = tracking.save_tracking(target_id, {"operation_id": "crear-literal"})
        tracking.save_tracking("intercalada", {"operation_id": "intercalar"})
        tracking.save_tracking(target_id, {
            "operation_id": "revisar-literal", "version": first_record["version"], "state": "revisada",
        })
        expected = tracking.history(target_id)
        with closing(sqlite3.connect(paths()[1])) as conn, conn:
            first_id, last_id = [
                row[0] for row in conn.execute(
                    "SELECT id FROM jobbot_tracking_history WHERE target_id=? ORDER BY id",
                    (target_id,),
                )
            ]
            assert last_id > first_id + 1
            conn.execute(
                "UPDATE jobbot_tracking_history SET snapshot='invalid' WHERE target_id<>?",
                (target_id,),
            )

    query = {"root": tmp_path, "workspace_id": workspace_id, "target_id": target_id}
    first = read_workspace_history_page(**query, limit=1)
    assert first == {"history": expected[:1], "next_cursor": first_id}
    assert read_workspace_history_page(**query, limit=1, after=first["next_cursor"]) == {
        "history": expected[1:], "next_cursor": None,
    }
    assert read_workspace_history_page(**query, limit=100, after=last_id) == {
        "history": [], "next_cursor": None,
    }
    assert read_workspace_history_page(**{**query, "target_id": "ausente"}, limit=1) == {
        "history": [], "next_cursor": None,
    }


def test_workspace_history_page_leaves_lookahead_undecoded(tmp_path):
    seed(tmp_path, "Espacio", "Batán", "guardada")
    with workspace_paths(tmp_path, "Espacio"):
        expected = tracking.history(TARGET)
        tracking.save_tracking(TARGET, {"operation_id": "actualizar", "version": 1, "state": "revisada"})
        with closing(sqlite3.connect(paths()[1])) as conn, conn:
            conn.execute("UPDATE jobbot_tracking_history SET snapshot='invalid' WHERE operation_id='actualizar'")

    page = read_workspace_history_page(root=tmp_path, workspace_id="Espacio", target_id=TARGET, limit=1)
    assert page["history"] == expected
    assert type(page["next_cursor"]) is int


def test_workspace_history_page_validates_bounds_without_creating_catalog(tmp_path, personal_catalog):
    empty = tmp_path / "Vacio"
    empty.mkdir()
    query = {"root": tmp_path, "workspace_id": "Vacio", "target_id": TARGET}
    for invalid in (0, -1, 101, True, 1.0, "1", None):
        with pytest.raises(ValueError, match="límite"):
            read_workspace_history_page(**query, limit=invalid)
    for invalid in (True, 1.0, "1", -(2**63) - 1, 2**63):
        with pytest.raises(ValueError, match="cursor"):
            read_workspace_history_page(**query, limit=1, after=invalid)
    for limit in (1, 100):
        assert read_workspace_history_page(**query, limit=limit) == {
            "history": [], "next_cursor": None,
        }
    assert not list(empty.iterdir())
    assert not personal_catalog.exists()


def test_workspace_history_page_isolates_concurrent_reads(tmp_path, personal_catalog, monkeypatch):
    states = {"Norte": "guardada", "Sur": "revisada"}
    for name, state in states.items():
        seed(tmp_path, name, "Batán", state)
    barrier = Barrier(2, timeout=5)
    connect = search.connect

    def concurrent_connect(path):
        barrier.wait()
        return connect(path)

    monkeypatch.setattr(search, "connect", concurrent_connect)
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = {
            name: executor.submit(
                read_workspace_history_page, root=tmp_path, workspace_id=name, target_id=TARGET, limit=1,
            )
            for name in states
        }
        for name, future in futures.items():
            page = future.result()
            assert [event["state"] for event in page["history"]] == [states[name]]
            assert page["next_cursor"] is None
    assert not personal_catalog.exists()
