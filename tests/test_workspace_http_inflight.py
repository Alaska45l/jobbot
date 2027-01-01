"""Verify the HTTP revocation boundary while an authorized read is in flight."""

import asyncio
import sqlite3
from threading import Event
from unittest.mock import Mock

import httpx

from jobbot import workspace_access, workspace_tracking
from jobbot.db import tracking
from jobbot.search import workspace_paths
from jobbot.workspace_http import PRINCIPAL_SCOPE_KEY, create_workspace_read_app


def test_revocation_denies_new_request_while_authorized_read_is_pending(tmp_path, monkeypatch):
    target = "objetivo-sintetico"
    for workspace, state in (("Norte", "guardada"), ("Sur", "revisada")):
        (tmp_path / workspace).mkdir()
        with workspace_paths(tmp_path, workspace):
            tracking.save_tracking(target, {"operation_id": "crear", "state": state})

    memberships = {"uno": frozenset({"Norte"}), "dos": frozenset({"Sur"})}
    app = create_workspace_read_app(root=tmp_path, memberships=memberships)
    north_url = f"/workspaces/Norte/targets/{target}/state"
    south_url = f"/workspaces/Sur/targets/{target}/state"

    def client_for(principal):
        async def with_identity(scope, receive, send):
            await app({**scope, PRINCIPAL_SCOPE_KEY: principal}, receive, send)

        return httpx.AsyncClient(
            transport=httpx.ASGITransport(app=with_identity),
            base_url="http://testserver",
            trust_env=False,
        )

    def assert_response(response, status, body):
        assert response.status_code == status
        assert response.headers["cache-control"] == "no-store"
        assert response.json() == body

    async def exercise_concurrent_requests():
        loop = asyncio.get_running_loop()
        read_started = asyncio.Event()
        resume_read = Event()
        read_state = workspace_access.read_workspace_tracking_state

        def pause_after_authorization(*, root, workspace_id, target_id):
            # WorkspaceHistoryAccess delegates here only after checking membership.
            if workspace_id == "Norte":
                loop.call_soon_threadsafe(read_started.set)
                assert resume_read.wait(timeout=15), "La lectura no fue liberada."
            return read_state(root=root, workspace_id=workspace_id, target_id=target_id)

        monkeypatch.setattr(
            workspace_access, "read_workspace_tracking_state", pause_after_authorization,
        )

        async with client_for("uno") as north, client_for("dos") as south:
            in_flight = asyncio.create_task(north.get(north_url))
            try:
                await asyncio.wait_for(read_started.wait(), timeout=5)
                del memberships["uno"]

                # The original request is suspended, so neither storage hook should run.
                with monkeypatch.context() as blocked:
                    resolve_paths = Mock(side_effect=AssertionError("Consultó rutas."))
                    open_sqlite = Mock(side_effect=AssertionError("Abrió SQLite."))
                    blocked.setattr(workspace_tracking, "workspace_paths", resolve_paths)
                    blocked.setattr(sqlite3, "connect", open_sqlite)
                    denied = await asyncio.wait_for(north.get(north_url), timeout=5)
                    assert_response(denied, 403, {"detail": "Acceso al espacio denegado."})
                    resolve_paths.assert_not_called()
                    open_sqlite.assert_not_called()

                other_space = await asyncio.wait_for(south.get(south_url), timeout=5)
                assert_response(other_space, 200, {"state": "revisada"})
                assert not in_flight.done()
            finally:
                resume_read.set()
                original = await asyncio.wait_for(in_flight, timeout=5)

            assert_response(original, 200, {"state": "guardada"})

    asyncio.run(exercise_concurrent_requests())
