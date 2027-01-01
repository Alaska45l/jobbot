"""Read two authorized workspaces concurrently through the same ASGI app."""

import asyncio
from threading import Barrier

import httpx

from jobbot.db import tracking
from jobbot.search import paths, workspace_paths
from jobbot.workspace_http import PRINCIPAL_SCOPE_KEY, create_workspace_read_app
from tests.test_workspace_http import TARGET, assert_response, state_url


def test_simultaneous_http_reads_keep_workspace_context(tmp_path, monkeypatch):
    states = {"Norte": "guardada", "Sur": "revisada"}
    catalogues = set()
    for workspace, state in states.items():
        (tmp_path / workspace).mkdir()
        with workspace_paths(tmp_path, workspace):
            catalogues.add(paths()[1])
            tracking.save_tracking(TARGET, {"operation_id": "crear", "state": state})

    app = create_workspace_read_app(
        root=tmp_path,
        memberships={"uno": frozenset({"Norte"}), "dos": frozenset({"Sur"})},
    )
    ready = Barrier(2, timeout=5)
    read_state = tracking.read_tracking_state

    def read_with_overlap(target_id):
        catalog = paths()[1]
        assert catalog in catalogues
        ready.wait()
        assert paths()[1] == catalog
        return read_state(target_id)

    monkeypatch.setattr(tracking, "read_tracking_state", read_with_overlap)

    async def get(principal, workspace):
        async def with_identity(scope, receive, send):
            await app({**scope, PRINCIPAL_SCOPE_KEY: principal}, receive, send)

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=with_identity),
            base_url="http://testserver",
            trust_env=False,
        ) as client:
            return await client.get(state_url(workspace))

    async def check():
        north, south = await asyncio.wait_for(
            asyncio.gather(get("uno", "Norte"), get("dos", "Sur")), timeout=10,
        )
        assert_response(north, 200, {"state": states["Norte"]})
        assert_response(south, 200, {"state": states["Sur"]})

    asyncio.run(check())
