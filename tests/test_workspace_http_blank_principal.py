"""Reject blank trusted identities while preserving exact membership keys."""

import sqlite3
from unittest.mock import Mock

from jobbot import workspace_tracking
from jobbot.workspace_http import create_workspace_read_app
from tests.test_workspace_http import assert_response, boundary, client_for, state_url


def test_blank_principal_cannot_use_accidental_membership(boundary, monkeypatch):
    app, memberships, _ = boundary
    memberships["   "] = frozenset({"Norte"})
    resolve = Mock(wraps=workspace_tracking.workspace_paths)
    connect = Mock(wraps=sqlite3.connect)
    monkeypatch.setattr(workspace_tracking, "workspace_paths", resolve)
    monkeypatch.setattr(sqlite3, "connect", connect)

    with client_for(app, "   ") as client:
        response = client.get(state_url())

    assert_response(response, 403, {"detail": "Acceso al espacio denegado."})
    resolve.assert_not_called()
    connect.assert_not_called()


def test_nonblank_principal_preserves_exact_key(boundary):
    _, _, root = boundary
    app = create_workspace_read_app(root=root, memberships={
        " sintética ": frozenset({"Norte"}),
        "sintética": frozenset({"Sur"}),
    })
    with client_for(app, " sintética ") as client:
        assert_response(client.get(state_url()), 200, {"state": "guardada"})
