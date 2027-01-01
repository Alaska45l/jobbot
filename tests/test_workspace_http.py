"""Exercise the standalone ASGI boundary with synthetic catalogs and identities."""

from contextlib import closing
import sqlite3

import pytest
from fastapi.testclient import TestClient

from jobbot import workspace_tracking
from jobbot.db import tracking
from jobbot.search import workspace_paths
from jobbot.workspace_http import PRINCIPAL_SCOPE_KEY, create_workspace_read_app


TARGET = "objetivo-sintetico"
PRIVATE_VALUE = "dato-sintetico-que-no-debe-salir"


def state_url(workspace="Norte", target=TARGET):
    return f"/workspaces/{workspace}/targets/{target}/state"


@pytest.fixture
def boundary(tmp_path):
    for workspace, state in (("Norte", "guardada"), ("Sur", "revisada")):
        (tmp_path / workspace).mkdir()
        with workspace_paths(tmp_path, workspace):
            tracking.save_tracking(TARGET, {
                "operation_id": "crear", "state": state,
                "notes": PRIVATE_VALUE, "cv": f"{PRIVATE_VALUE}.pdf",
            })
    memberships = {"uno": frozenset({"Norte", "Norte.*"}), "dos": frozenset({"Sur"})}
    app = create_workspace_read_app(root=tmp_path, memberships=memberships)
    return app, memberships, tmp_path


def client_for(app, principal):
    async def with_identity(scope, receive, send):
        if scope["type"] == "http" and principal is not None:
            scope = {**scope, PRINCIPAL_SCOPE_KEY: principal}
        await app(scope, receive, send)

    return TestClient(with_identity)


def assert_response(response, status, body):
    assert response.status_code == status
    assert response.json() == body
    assert response.headers["cache-control"] == "no-store"


def forbid_storage(monkeypatch):
    def unexpected_access(*args, **kwargs):
        pytest.fail("La solicitud denegada llegó a rutas o SQLite.")

    monkeypatch.setattr(workspace_tracking, "workspace_paths", unexpected_access)
    monkeypatch.setattr(sqlite3, "connect", unexpected_access)


def test_same_target_reads_only_the_state_of_each_space(boundary):
    app, _, root = boundary
    with client_for(app, "uno") as first, client_for(app, "dos") as second:
        assert_response(first.get(state_url()), 200, {"state": "guardada"})
        assert_response(second.get(state_url("Sur")), 200, {"state": "revisada"})
        response = first.get(state_url(), params={"root": str(root / "Sur")})
        assert_response(response, 200, {"state": "guardada"})
        assert_response(first.get(state_url(target="ausente")), 200, {"state": None})


@pytest.mark.parametrize(("principal", "workspace"), [
    ("uno", "Sur"),
    ("dos", "Norte"),
    ("uno", "Ausente"),
    ("uno", "Norte.*"),
    ("desconocida", "Norte"),
    (None, "Norte"),
])
def test_http_denies_uniformly_before_paths_and_sqlite(boundary, monkeypatch, principal, workspace):
    app, _, _ = boundary
    forbid_storage(monkeypatch)
    with client_for(app, principal) as client:
        assert_response(
            client.get(state_url(workspace)), 403, {"detail": "Acceso al espacio denegado."},
        )


@pytest.mark.parametrize("principal", [None, "uno"])
def test_http_inputs_cannot_set_identity(boundary, monkeypatch, principal):
    app, _, _ = boundary
    forbid_storage(monkeypatch)
    with client_for(app, principal) as client:
        spoof = {"principal_id": "dos", PRINCIPAL_SCOPE_KEY: "dos"}
        client.cookies.update(spoof)
        response = client.request(
            "GET", state_url("Sur"), params=spoof, json=spoof,
            headers={**spoof, "X-Principal-Id": "dos", "Authorization": "Bearer dos"},
        )
        assert_response(response, 403, {"detail": "Acceso al espacio denegado."})


def test_revocation_applies_to_next_request_on_same_client(boundary, monkeypatch):
    app, memberships, _ = boundary
    with client_for(app, "uno") as client:
        assert_response(client.get(state_url()), 200, {"state": "guardada"})
        memberships["uno"] = frozenset()
        forbid_storage(monkeypatch)
        assert_response(
            client.get(state_url()), 403, {"detail": "Acceso al espacio denegado."},
        )


def test_does_not_return_an_unrecognized_value_stored_as_state(boundary):
    app, _, root = boundary
    with closing(sqlite3.connect(root / "Norte" / "jobbot.db")) as conn, conn:
        conn.execute(
            "UPDATE jobbot_tracking SET data=json_set(data, '$.state', ?) WHERE target_id=?",
            (PRIVATE_VALUE, TARGET),
        )
    with client_for(app, "uno") as client:
        assert_response(client.get(state_url()), 500, {"detail": "No se pudo leer el estado."})


def test_does_not_return_storage_exception_details(boundary, monkeypatch):
    app, _, root = boundary

    def fail_read(*args, **kwargs):
        raise sqlite3.OperationalError(f"{root}: {PRIVATE_VALUE}")

    monkeypatch.setattr(sqlite3, "connect", fail_read)
    with client_for(app, "uno") as client:
        assert_response(client.get(state_url()), 500, {"detail": "No se pudo leer el estado."})


def test_app_only_exposes_the_state_get(boundary):
    app, _, _ = boundary
    assert [(route.path, route.methods) for route in app.routes] == [
        (state_url("{workspace_id}", "{target_id}"), {"GET"}),
    ]
