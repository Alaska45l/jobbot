"""Verify that a membership lookup failure cannot reuse previously granted access."""

import sqlite3
from unittest.mock import Mock

from fastapi.testclient import TestClient

from jobbot import workspace_tracking
from jobbot.db import tracking
from jobbot.search import workspace_paths
from jobbot.workspace_http import PRINCIPAL_SCOPE_KEY, create_workspace_read_app


def test_membership_failure_denies_before_storage_and_recovery_honors_revocation(
    tmp_path, monkeypatch,
):
    target = "objetivo-sintetico"
    sentinel = "detalle-sintetico-del-servicio-de-permisos"

    class Memberships(dict):
        lookup_unavailable = False

        def get(self, principal, default=None):
            if self.lookup_unavailable:
                raise RuntimeError(f"{sentinel}: {tmp_path}")
            return super().get(principal, default)

    for workspace, state in (("Norte", "guardada"), ("Sur", "revisada")):
        (tmp_path / workspace).mkdir()
        with workspace_paths(tmp_path, workspace):
            tracking.save_tracking(target, {"operation_id": "crear", "state": state})

    memberships = Memberships(uno=frozenset({"Norte"}), dos=frozenset({"Sur"}))
    app = create_workspace_read_app(root=tmp_path, memberships=memberships)
    north_url = f"/workspaces/Norte/targets/{target}/state"
    south_url = f"/workspaces/Sur/targets/{target}/state"

    def client_for(principal):
        async def with_identity(scope, receive, send):
            if scope["type"] == "http":
                scope = {**scope, PRINCIPAL_SCOPE_KEY: principal}
            await app(scope, receive, send)

        return TestClient(with_identity)

    def assert_response(response, status, body):
        assert response.status_code == status
        assert response.headers["cache-control"] == "no-store"
        assert response.json() == body
        assert sentinel not in str(response.headers)
        assert str(tmp_path) not in str(response.headers)

    with client_for("uno") as first, client_for("dos") as second:
        assert_response(first.get(north_url), 200, {"state": "guardada"})
        assert_response(second.get(south_url), 200, {"state": "revisada"})

        with monkeypatch.context() as blocked:
            resolve_paths = Mock(side_effect=AssertionError("Consultó rutas."))
            open_sqlite = Mock(side_effect=AssertionError("Abrió SQLite."))
            blocked.setattr(workspace_tracking, "workspace_paths", resolve_paths)
            blocked.setattr(sqlite3, "connect", open_sqlite)

            memberships.lookup_unavailable = True
            assert_response(
                first.get(north_url), 500, {"detail": "No se pudo leer el estado."},
            )
            resolve_paths.assert_not_called()
            open_sqlite.assert_not_called()

            del memberships["uno"]
            memberships.lookup_unavailable = False
            assert_response(
                first.get(north_url), 403, {"detail": "Acceso al espacio denegado."},
            )
            resolve_paths.assert_not_called()
            open_sqlite.assert_not_called()

        assert_response(second.get(south_url), 200, {"state": "revisada"})
