"""Internal tracking queries for workspaces selected by trusted code."""

from pathlib import Path

from .db import tracking
from .search import workspace_paths


class BlankTargetError(ValueError):
    """The requested target consists only of whitespace or is empty."""


def _require_target(target_id: str) -> None:
    if not isinstance(target_id, str):
        raise ValueError("El identificador de objetivo es obligatorio.")
    if not target_id.strip():
        raise BlankTargetError("El identificador de objetivo es obligatorio.")


def read_workspace_tracking(*, root: Path, workspace_id: str, target_id: str) -> dict:
    """Read the workspace profile, tracked records and one target's history."""
    _require_target(target_id)
    with workspace_paths(root, workspace_id):
        return tracking.read_tracking_snapshot(target_id)


def read_workspace_tracking_target(*, root: Path, workspace_id: str, target_id: str) -> dict:
    """Read one target and its history, returning None and [] if absent."""
    _require_target(target_id)
    with workspace_paths(root, workspace_id):
        return tracking.read_tracking_target_snapshot(target_id)


def read_workspace_tracking_state(*, root: Path, workspace_id: str, target_id: str) -> str | None:
    """Read the current state of one target in a trusted workspace."""
    _require_target(target_id)
    with workspace_paths(root, workspace_id):
        return tracking.read_tracking_state(target_id)


def read_workspace_tracking_page(
    *, root: Path, workspace_id: str, limit: int, after: str | None = None,
) -> dict:
    """Read a page and return its next cursor, or None at the end."""
    with workspace_paths(root, workspace_id):
        return tracking.read_tracking_page(limit=limit, after=after)


def read_workspace_tracking_states_page(
    *, root: Path, workspace_id: str, limit: int, after: str | None = None,
) -> dict:
    """Read a page of target identifiers and states in a trusted workspace."""
    with workspace_paths(root, workspace_id):
        return tracking.read_tracking_states_page(limit=limit, after=after)


def read_workspace_tracking_history_page(
    *, root: Path, workspace_id: str, target_id: str, limit: int, after: int | None = None,
) -> dict:
    """Read one target's history page and return its next cursor, or None at the end."""
    _require_target(target_id)
    with workspace_paths(root, workspace_id):
        return tracking.read_tracking_history_page(target_id, limit=limit, after=after)
