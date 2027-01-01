"""Verify that absent tracking records stay isolated across workspaces."""

from jobbot.db import tracking
from jobbot.search import workspace_paths
from jobbot.workspace_http import create_workspace_read_app
from tests.test_workspace_http import TARGET, assert_response, client_for, state_url


def test_authorized_get_never_finds_a_target_present_only_in_another_workspace(tmp_path):
    north_dir = tmp_path / "Norte"
    north_dir.mkdir()
    (tmp_path / "Sur").mkdir()
    other_target = "otro-objetivo-sintetico"
    with workspace_paths(tmp_path, "Sur"):
        tracking.save_tracking(TARGET, {"operation_id": "crear", "state": "revisada"})

    app = create_workspace_read_app(
        root=tmp_path,
        memberships={"uno": frozenset({"Norte"}), "dos": frozenset({"Sur"})},
    )
    with client_for(app, "uno") as north, client_for(app, "dos") as south:
        assert_response(north.get(state_url("Norte")), 200, {"state": None})
        assert not list(north_dir.iterdir()), "El GET no debe crear archivos en el espacio vacío."
        assert_response(south.get(state_url("Sur")), 200, {"state": "revisada"})

        with workspace_paths(tmp_path, "Norte"):
            tracking.save_tracking(other_target, {"operation_id": "crear", "state": "guardada"})
        assert_response(north.get(state_url("Norte", other_target)), 200, {"state": "guardada"})
        assert_response(north.get(state_url("Norte")), 200, {"state": None})
        assert_response(south.get(state_url("Sur")), 200, {"state": "revisada"})
