"""Exercise the experimental authorization boundary with synthetic catalogs."""

import sqlite3
from pathlib import Path
from unittest.mock import Mock

import pytest

from jobbot import workspace_tracking
from jobbot.db import tracking
from jobbot.search import workspace_paths
from jobbot.workspace_access import WorkspaceHistoryAccess

TARGET = "objetivo-sintetico"


@pytest.fixture
def workspace_catalogs(tmp_path):
    for name, state in (("Norte", "guardada"), ("Norte-2", "revisada")):
        (tmp_path / name).mkdir()
        with workspace_paths(tmp_path, name):
            tracking.save_tracking(TARGET, {"operation_id": "crear", "state": state})
            tracking.save_tracking(TARGET, {"operation_id": "actualizar", "version": 1, "state": state})
    return tmp_path


def test_workspace_access_reads_authorized_history(workspace_catalogs):
    access = WorkspaceHistoryAccess(
        root=workspace_catalogs, principal_id="operadora", memberships={"operadora": frozenset({"Norte"})},
    )
    first = access.read_history_page(workspace_id="Norte", target_id=TARGET, limit=1)
    assert [(event["operation_id"], event["state"]) for event in first["history"]] == [
        ("crear", "guardada"),
    ]
    assert type(first["next_cursor"]) is int
    last = access.read_history_page(
        workspace_id="Norte", target_id=TARGET, limit=1, after=first["next_cursor"],
    )
    assert [(event["operation_id"], event["state"]) for event in last["history"]] == [
        ("actualizar", "guardada"),
    ]
    assert last["next_cursor"] is None


@pytest.mark.parametrize(("principal_id", "workspace_id"), [
    ("operadora", "Norte-2"),  # Existing catalog with the same target.
    ("operadora", "Ausente"),
    ("operadora", "norte"),
    ("operadora-ajena", "Norte"),
    (None, "Norte"),
])
def test_workspace_access_denies_before_path_or_storage(
    workspace_catalogs, monkeypatch, principal_id, workspace_id,
):
    def unexpected_access(*args, **kwargs):
        pytest.fail("Una solicitud denegada no debe resolver rutas ni abrir SQLite.")

    monkeypatch.setattr(workspace_tracking, "workspace_paths", unexpected_access)
    monkeypatch.setattr(sqlite3, "connect", unexpected_access)
    access = WorkspaceHistoryAccess(
        root=workspace_catalogs,
        principal_id=principal_id,
        memberships={"operadora": frozenset({"Norte", "Norte-*"})},
    )
    with pytest.raises(PermissionError) as denial:
        access.read_history_page(workspace_id=workspace_id, target_id=TARGET, limit=1)
    assert denial.value.args == ("Acceso al espacio denegado.",)


def test_workspace_access_reads_authorized_tracking_pages(workspace_catalogs):
    with workspace_paths(workspace_catalogs, "Norte"):
        second = tracking.save_tracking("segundo-propio", {"operation_id": "crear-segundo"})
    with workspace_paths(workspace_catalogs, "Norte-2"):
        tracking.save_tracking("otro-espacio", {"operation_id": "crear-ajeno"})

    access = WorkspaceHistoryAccess(
        root=workspace_catalogs, principal_id="operadora", memberships={"operadora": frozenset({"Norte"})},
    )
    first = access.read_tracking_page(workspace_id="Norte", limit=1)
    assert [(record["target_id"], record["state"]) for record in first["tracking"]] == [
        (TARGET, "guardada"),
    ]
    assert first["next_cursor"] == TARGET
    last = access.read_tracking_page(workspace_id="Norte", limit=1, after=first["next_cursor"])
    assert last == {"tracking": [second], "next_cursor": None}


@pytest.mark.parametrize("workspace_id", ["Norte-2", "Norte-Ausente"])
def test_workspace_access_denies_tracking_before_path_or_storage(
    workspace_catalogs, monkeypatch, workspace_id,
):
    def unexpected_access(*args, **kwargs):
        pytest.fail("Una solicitud denegada no debe resolver rutas ni abrir SQLite.")

    monkeypatch.setattr(workspace_tracking, "workspace_paths", unexpected_access)
    monkeypatch.setattr(sqlite3, "connect", unexpected_access)
    access = WorkspaceHistoryAccess(
        root=workspace_catalogs,
        principal_id="operadora",
        memberships={"operadora": frozenset({"Norte", "Norte-*"})},
    )
    with pytest.raises(PermissionError) as denial:
        access.read_tracking_page(workspace_id=workspace_id, limit=1)
    assert denial.value.args == ("Acceso al espacio denegado.",)


def test_workspace_access_reads_only_current_state(workspace_catalogs, monkeypatch):
    catalog = workspace_catalogs / "Norte" / "jobbot.db"
    with workspace_paths(workspace_catalogs, "Norte"):
        tracking.save_tracking(TARGET, {
            "operation_id": "cambiar-estado", "version": 2, "state": "archivada",
        })
        tracking.save_tracking("otro-objetivo", {"operation_id": "crear-otro"})
    with sqlite3.connect(catalog) as conn:
        conn.execute("UPDATE jobbot_tracking_history SET snapshot='ilegible'")
        conn.execute("UPDATE jobbot_tracking SET data='ilegible' WHERE target_id=?", ("otro-objetivo",))

    connect = sqlite3.connect

    def authorize(action, table, *_):
        if action == sqlite3.SQLITE_READ and table in {"jobbot_profile", "jobbot_tracking_history"}:
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    def restricted_connection(*args, **kwargs):
        conn = connect(*args, **kwargs)
        conn.set_authorizer(authorize)
        return conn

    monkeypatch.setattr(sqlite3, "connect", restricted_connection)
    access = WorkspaceHistoryAccess(
        root=workspace_catalogs, principal_id="operadora",
        memberships={"operadora": frozenset({"Norte", "Norte-2"})},
    )
    assert access.read_tracking_state(workspace_id="Norte", target_id=TARGET) == "archivada"
    assert access.read_tracking_state(workspace_id="Norte-2", target_id=TARGET) == "revisada"
    assert access.read_tracking_state(workspace_id="Norte", target_id="ausente") is None


def test_workspace_access_reads_missing_state_without_creating_catalog(tmp_path):
    workspace = tmp_path / "Vacio"
    workspace.mkdir()
    access = WorkspaceHistoryAccess(
        root=tmp_path, principal_id="operadora", memberships={"operadora": frozenset({"Vacio"})},
    )
    assert access.read_tracking_state(workspace_id="Vacio", target_id=TARGET) is None
    assert list(workspace.iterdir()) == []


@pytest.mark.parametrize("workspace_id", ["Norte-2", "Norte-Ausente"])
def test_workspace_access_denies_state_before_path_or_storage(
    workspace_catalogs, monkeypatch, workspace_id,
):
    def unexpected_access(*args, **kwargs):
        pytest.fail("Una solicitud denegada no debe resolver rutas ni abrir SQLite.")

    monkeypatch.setattr(workspace_tracking, "workspace_paths", unexpected_access)
    monkeypatch.setattr(sqlite3, "connect", unexpected_access)
    access = WorkspaceHistoryAccess(
        root=workspace_catalogs,
        principal_id="operadora",
        memberships={"operadora": frozenset({"Norte"})},
    )
    with pytest.raises(PermissionError) as denial:
        access.read_tracking_state(workspace_id=workspace_id, target_id=TARGET)
    assert denial.value.args == ("Acceso al espacio denegado.",)


def test_workspace_access_reads_only_state_pages(workspace_catalogs, monkeypatch):
    with workspace_paths(workspace_catalogs, "Norte"):
        tracking.save_tracking("segundo-propio", {
            "operation_id": "crear-segundo", "state": "archivada",
            "notes": "nota sintética", "cv": "referencia sintética",
        })
    with workspace_paths(workspace_catalogs, "Norte-2"):
        tracking.save_tracking("otro-espacio", {"operation_id": "crear-ajeno"})

    queries = []
    connect = sqlite3.connect

    def traced_connection(*args, **kwargs):
        conn = connect(*args, **kwargs)
        conn.set_trace_callback(queries.append)
        return conn

    monkeypatch.setattr(sqlite3, "connect", traced_connection)
    access = WorkspaceHistoryAccess(
        root=workspace_catalogs, principal_id="operadora",
        memberships={"operadora": frozenset({"Norte"})},
    )
    first = access.read_tracking_states_page(workspace_id="Norte", limit=1)
    assert first == {
        "tracking": [{"target_id": TARGET, "state": "guardada"}], "next_cursor": TARGET,
    }
    last = access.read_tracking_states_page(
        workspace_id="Norte", limit=2, after=first["next_cursor"],
    )
    assert last == {
        "tracking": [{"target_id": "segundo-propio", "state": "archivada"}],
        "next_cursor": None,
    }
    reads = [query for query in queries if "FROM jobbot_tracking" in query]
    assert len(reads) == 2
    assert all("SELECT target_id, json_extract(data, '$.state')" in query for query in reads)


def test_workspace_access_reads_missing_state_page_without_creating_catalog(tmp_path):
    workspace = tmp_path / "Vacio"
    workspace.mkdir()
    access = WorkspaceHistoryAccess(
        root=tmp_path, principal_id="operadora", memberships={"operadora": frozenset({"Vacio"})},
    )
    assert access.read_tracking_states_page(workspace_id="Vacio", limit=10) == {
        "tracking": [], "next_cursor": None,
    }
    assert list(workspace.iterdir()) == []


@pytest.mark.parametrize("workspace_id", ["Norte-2", "Norte-Ausente"])
def test_workspace_access_denies_state_page_before_path_or_storage(
    workspace_catalogs, monkeypatch, workspace_id,
):
    def unexpected_access(*args, **kwargs):
        pytest.fail("Una solicitud denegada no debe resolver rutas ni abrir SQLite.")

    monkeypatch.setattr(workspace_tracking, "workspace_paths", unexpected_access)
    monkeypatch.setattr(sqlite3, "connect", unexpected_access)
    access = WorkspaceHistoryAccess(
        root=workspace_catalogs, principal_id="operadora",
        memberships={"operadora": frozenset({"Norte", "Norte-*"})},
    )
    with pytest.raises(PermissionError) as denial:
        access.read_tracking_states_page(workspace_id=workspace_id, limit=1)
    assert denial.value.args == ("Acceso al espacio denegado.",)


@pytest.mark.parametrize("revocation", ["replace", "delete"])
@pytest.mark.parametrize(("method", "kwargs"), [
    ("read_history_page", {"target_id": TARGET, "limit": 1}),
    ("read_tracking_page", {"limit": 1}),
    ("read_tracking_states_page", {"limit": 1}),
    ("read_tracking_state", {"target_id": TARGET}),
])
def test_workspace_access_refreshes_membership_between_reads(
    workspace_catalogs, monkeypatch, method, kwargs, revocation,
):
    with workspace_paths(workspace_catalogs, "Norte"):
        tracking.save_tracking("segundo-propio", {"operation_id": "crear-segundo"})
    memberships = {"operadora": frozenset({"Norte"}), "otra": frozenset({"Norte"})}
    access = WorkspaceHistoryAccess(
        root=workspace_catalogs, principal_id="operadora", memberships=memberships,
    )
    read = getattr(access, method)
    first = read(workspace_id="Norte", **kwargs)
    if method == "read_tracking_state":
        assert first == "guardada"
    else:
        assert first["next_cursor"] is not None
        kwargs = {**kwargs, "after": first["next_cursor"]}

    if revocation == "replace":
        memberships["operadora"] = frozenset({"Norte-2", "Norte-*"})
    else:
        del memberships["operadora"]

    def unexpected_access(*args, **kwargs):
        pytest.fail("Una membresía revocada no debe resolver rutas ni abrir SQLite.")

    monkeypatch.setattr(workspace_tracking, "workspace_paths", unexpected_access)
    monkeypatch.setattr(sqlite3, "connect", unexpected_access)
    for workspace_id in ("Norte", "Norte-Ausente"):
        with pytest.raises(PermissionError) as denial:
            read(workspace_id=workspace_id, **kwargs)
        assert denial.value.args == ("Acceso al espacio denegado.",)


@pytest.fixture
def selection_root(monkeypatch):
    def unexpected_access(*args, **kwargs):
        pytest.fail("La selección y la lectura denegada no deben consultar almacenamiento.")

    monkeypatch.setattr(workspace_tracking, "workspace_paths", unexpected_access)
    monkeypatch.setattr(sqlite3, "connect", unexpected_access)
    root = Mock(spec=Path)
    yield root
    assert root.mock_calls == []


def test_workspace_selection_lists_only_valid_memberships(selection_root):
    long_valid_id = "A" * 64
    memberships = {
        "operadora": frozenset({
            "Norte-2", "Ausente", long_valid_id, "Sur_1",
            "../Norte", "Norte-*", "_Norte", "Norte\n", "Ámbito", "A" * 65, "", 42,
        }),
        "otra": frozenset({"Norte", "Norte-2"}),
    }
    own = WorkspaceHistoryAccess(root=selection_root, principal_id="operadora", memberships=memberships)
    other = WorkspaceHistoryAccess(root=selection_root, principal_id="otra", memberships=memberships)

    assert own.list_workspace_ids() == [long_valid_id, "Ausente", "Norte-2", "Sur_1"]
    assert other.list_workspace_ids() == ["Norte", "Norte-2"]


@pytest.mark.parametrize("principal_id", ["desconocida", None])
def test_workspace_selection_is_empty_without_known_identity(selection_root, principal_id):
    access = WorkspaceHistoryAccess(
        root=selection_root, principal_id=principal_id,
        memberships={"operadora": frozenset({"Norte"})},
    )
    assert access.list_workspace_ids() == []


@pytest.mark.parametrize("revocation", ["replace", "delete"])
def test_workspace_selection_refreshes_and_denies_previous_choice(selection_root, revocation):
    memberships = {"operadora": frozenset({"Norte"}), "otra": frozenset({"Norte"})}
    access = WorkspaceHistoryAccess(
        root=selection_root, principal_id="operadora", memberships=memberships,
    )
    selected, = access.list_workspace_ids()
    assert selected == "Norte"

    if revocation == "replace":
        memberships["operadora"] = frozenset({"Sur", "Este"})
        assert access.list_workspace_ids() == ["Este", "Sur"]
    else:
        del memberships["operadora"]
        assert access.list_workspace_ids() == []

    with pytest.raises(PermissionError, match="^Acceso al espacio denegado\\.$"):
        access.read_tracking_state(workspace_id=selected, target_id=TARGET)


@pytest.mark.parametrize(("method", "kwargs"), [
    ("read_history_page", {"target_id": TARGET, "limit": 1}),
    ("read_tracking_page", {"limit": 1}),
    ("read_tracking_states_page", {"limit": 1}),
    ("read_tracking_state", {"target_id": TARGET}),
])
def test_workspace_access_denies_malformed_membership_before_storage(selection_root, method, kwargs):
    invalid_ids = ("Norte-*", "_Norte", "Norte\n", "A" * 65, "", 42)
    access = WorkspaceHistoryAccess(
        root=selection_root, principal_id="operadora",
        memberships={"operadora": frozenset(("Norte", *invalid_ids))},
    )
    assert access.list_workspace_ids() == ["Norte"]

    read = getattr(access, method)
    for workspace_id in invalid_ids:
        with pytest.raises(PermissionError) as denial:
            read(workspace_id=workspace_id, **kwargs)
        assert denial.value.args == ("Acceso al espacio denegado.",)
