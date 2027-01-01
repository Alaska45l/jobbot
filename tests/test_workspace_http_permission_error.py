"""Distinguish internal permission errors from explicit workspace denial."""

import sqlite3
from unittest.mock import Mock

from jobbot.db import tracking
from jobbot.search import workspace_paths
from jobbot.workspace_http import create_workspace_read_app
from tests.test_workspace_http import TARGET, assert_response, client_for, forbid_storage, state_url


def test_membership_permission_error_is_generic_500_before_storage(tmp_path, monkeypatch):
    forbid_storage(monkeypatch)

    class UnavailableMemberships(dict):
        def get(self, principal, default=None):
            raise PermissionError(f"Fallo de permisos sintético: {tmp_path}")

    app = create_workspace_read_app(root=tmp_path, memberships=UnavailableMemberships())
    with client_for(app, "uno") as client:
        response = client.get(state_url())
    assert_response(response, 500, {"detail": "No se pudo leer el estado."})
    assert str(tmp_path) not in str(response.headers)


def test_authorized_sqlite_permission_error_is_generic_500(tmp_path, monkeypatch):
    (tmp_path / "Norte").mkdir()
    with workspace_paths(tmp_path, "Norte"):
        tracking.save_tracking(TARGET, {"operation_id": "crear", "state": "guardada"})

    connect = Mock(side_effect=PermissionError(f"SQLite sintético: {tmp_path}"))
    monkeypatch.setattr(sqlite3, "connect", connect)
    app = create_workspace_read_app(root=tmp_path, memberships={"uno": frozenset({"Norte"})})
    with client_for(app, "uno") as client:
        response = client.get(state_url())
    connect.assert_called_once()
    assert_response(response, 500, {"detail": "No se pudo leer el estado."})
    assert str(tmp_path) not in str(response.headers)


def test_explicit_denial_is_generic_403_before_storage(tmp_path, monkeypatch):
    forbid_storage(monkeypatch)
    app = create_workspace_read_app(root=tmp_path, memberships={"uno": frozenset({"Sur"})})
    with client_for(app, "uno") as client:
        response = client.get(state_url())
    assert_response(response, 403, {"detail": "Acceso al espacio denegado."})
