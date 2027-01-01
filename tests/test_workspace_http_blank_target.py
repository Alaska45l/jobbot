"""Verify error precedence for a blank target at the HTTP boundary."""

import pytest

from jobbot import workspace_access
from jobbot.workspace_http import create_workspace_read_app
from tests.test_workspace_http import assert_response, client_for, forbid_storage, state_url


@pytest.mark.parametrize("principal, expected", [
    ("autorizada", 400),
    ("sin-permiso", 403),
    (None, 403),
])
def test_blank_target_is_checked_after_membership(tmp_path, monkeypatch, principal, expected):
    forbid_storage(monkeypatch)

    class Memberships(dict):
        lookups = 0

        def get(self, principal, default=None):
            self.lookups += 1
            return super().get(principal, default)

    memberships = Memberships(autorizada=frozenset({"Norte"}))
    app = create_workspace_read_app(root=tmp_path, memberships=memberships)
    with client_for(app, principal) as client:
        response = client.get(state_url(target="%20"))
    detail = "Objetivo inválido." if expected == 400 else "Acceso al espacio denegado."
    assert_response(response, expected, {"detail": detail})
    assert memberships.lookups == (1 if principal else 0)


@pytest.mark.parametrize("failure", ["membresía", "lectura"])
def test_internal_value_error_stays_generic_500_for_blank_target(tmp_path, monkeypatch, failure):
    forbid_storage(monkeypatch)

    def unavailable(*args, **kwargs):
        raise ValueError("El identificador de objetivo es obligatorio.")

    class Memberships(dict):
        def get(self, principal, default=None):
            if failure == "membresía":
                unavailable()
            return super().get(principal, default)

    if failure == "lectura":
        monkeypatch.setattr(workspace_access, "read_workspace_tracking_state", unavailable)
    app = create_workspace_read_app(
        root=tmp_path, memberships=Memberships(autorizada=frozenset({"Norte"})),
    )
    with client_for(app, "autorizada") as client:
        response = client.get(state_url(target="%20"))
    assert_response(response, 500, {"detail": "No se pudo leer el estado."})
