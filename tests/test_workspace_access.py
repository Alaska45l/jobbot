"""Exercise the experimental authorization boundary with synthetic catalogs."""

import sqlite3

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
