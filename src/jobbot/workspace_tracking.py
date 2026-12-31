"""Internal tracking queries for workspaces selected by trusted code."""

from pathlib import Path

from .db import tracking
from .search import workspace_paths


def read_workspace_tracking(*, root: Path, workspace_id: str, target_id: str) -> dict:
    """Read the workspace profile, tracked records and one target's history."""
    if not isinstance(target_id, str) or not target_id.strip():
        raise ValueError("El identificador de objetivo es obligatorio.")

    with workspace_paths(root, workspace_id):
        return {
            "profile": tracking.get_profile(),
            "tracking": tracking.list_tracking(),
            "history": tracking.history(target_id),
        }
