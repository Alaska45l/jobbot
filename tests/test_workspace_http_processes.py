"""Check the first read after an acknowledged revocation in two live ASGI workers."""

import asyncio
from contextlib import ExitStack, contextmanager
import multiprocessing
import os
import sqlite3
from unittest.mock import patch

import httpx

from jobbot import workspace_tracking
from jobbot.db import tracking
from jobbot.search import workspace_paths
from jobbot.workspace_http import PRINCIPAL_SCOPE_KEY, create_workspace_read_app


TARGET = "objetivo-sintetico"
DENIED = (403, {"detail": "Acceso al espacio denegado."}, "no-store", (0, 0))


def _serve(connection, root, memberships):
    app = create_workspace_read_app(root=root, memberships=memberships)

    async def serve_requests():
        principal = None

        async def trusted_server(scope, receive, send):
            # Identity arrives on the private control pipe, independently of HTTP.
            await app({**scope, PRINCIPAL_SCOPE_KEY: principal}, receive, send)

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=trusted_server),
            base_url="http://asgi.test",
            trust_env=False,
        ) as client:
            # Wrap the real storage calls. Check that the probes fire on success
            # and that neither probe fires when the request is denied.
            with (
                patch.object(workspace_tracking, "workspace_paths", wraps=workspace_paths) as paths,
                patch.object(sqlite3, "connect", wraps=sqlite3.connect) as connects,
            ):
                connection.send(os.getpid())
                while (command := connection.recv()) is not None:
                    principal, workspace, spoof = command
                    paths.reset_mock()
                    connects.reset_mock()
                    forged = {"principal_id": "uno", PRINCIPAL_SCOPE_KEY: "uno"} if spoof else {}
                    response = await client.request(
                        "GET",
                        f"/workspaces/{workspace}/targets/{TARGET}/state",
                        params=forged,
                        json=forged if spoof else None,
                        headers={
                            **forged, "Authorization": "Bearer uno", "Cookie": "principal_id=uno",
                        } if spoof else {},
                    )
                    connection.send((
                        response.status_code, response.json(), response.headers.get("cache-control"),
                        (paths.call_count, connects.call_count),
                    ))

    with connection:
        asyncio.run(serve_requests())


def _receive(connection):
    assert connection.poll(15), "El proceso ASGI no respondió por IPC."
    return connection.recv()


@contextmanager
def _worker(context, root, memberships):
    parent, child = context.Pipe()
    with parent, child:
        process = context.Process(target=_serve, args=(child, root, memberships))
        process.start()
        child.close()
        try:
            assert _receive(parent) == process.pid
            yield process, parent
            parent.send(None)
            process.join(5)
            assert process.exitcode == 0
        finally:
            if process.is_alive():
                process.terminate()
                process.join(5)
            process.close()


def _request(pipe, principal, workspace, *, spoof=False):
    pipe.send((principal, workspace, spoof))
    return _receive(pipe)


def _assert_allowed(response, state):
    assert response[:3] == (200, {"state": state}, "no-store")
    paths, connects = response[3]
    assert paths > 0 and connects > 0


def test_first_request_after_revocation_is_denied_in_both_live_workers(tmp_path):
    for workspace, state in (("Norte", "guardada"), ("Sur", "revisada")):
        (tmp_path / workspace).mkdir()
        with workspace_paths(tmp_path, workspace):
            tracking.save_tracking(TARGET, {
                "operation_id": "crear", "state": state,
                "notes": "nota-sintetica-privada", "cv": "cv-sintetico-privado.pdf",
            })

    context = multiprocessing.get_context("spawn")
    with context.Manager() as manager, ExitStack() as stack:
        memberships = manager.dict({"uno": frozenset({"Norte"}), "dos": frozenset({"Sur"})})
        first, second = [
            stack.enter_context(_worker(context, tmp_path, memberships)) for _ in range(2)
        ]
        workers = (first, second)
        assert len({os.getpid(), first[0].pid, second[0].pid}) == 3

        for _, pipe in workers:
            _assert_allowed(_request(pipe, "dos", "Sur"), "revisada")
            _assert_allowed(_request(pipe, "uno", "Norte"), "guardada")
            assert _request(pipe, None, "Norte") == DENIED
            assert _request(pipe, "dos", "Norte", spoof=True) == DENIED
            _assert_allowed(_request(pipe, "uno", "Norte"), "guardada")

        # The synchronous proxy call acknowledges the removal in the IPC manager.
        assert memberships.pop("uno") == frozenset({"Norte"})

        for process, pipe in workers:
            assert process.is_alive()
            assert _request(pipe, "uno", "Norte") == DENIED

        for _, pipe in workers:
            _assert_allowed(_request(pipe, "dos", "Sur"), "revisada")
