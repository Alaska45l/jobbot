"""Experimental authorization for workspace tracking reads.

Trusted application code constructs a reader with a local root, an already
established principal and an exact principal-to-workspace membership map.
The reader keeps the principal and mapping supplied at construction. Each operation
uses the current mapping entry, so replacing or deleting it affects subsequent
operations. A read already authorized may finish. The request may
supply only workspace and target identifiers and pagination parameters. This
module does not authenticate callers or protect direct calls to internal APIs.
"""

from collections.abc import Mapping
from pathlib import Path

from .search import _WORKSPACE_ID
from .workspace_tracking import (
    read_workspace_tracking_history_page,
    read_workspace_tracking_page,
    read_workspace_tracking_state,
    read_workspace_tracking_states_page,
)


def _is_valid_workspace_id(workspace_id: object) -> bool:
    return isinstance(workspace_id, str) and _WORKSPACE_ID.fullmatch(workspace_id) is not None


class WorkspaceAccessDenied(PermissionError):
    """The workspace membership policy explicitly denied access."""


class WorkspaceHistoryAccess:
    """Apply one workspace membership policy to tracking reads."""

    def __init__(
        self,
        *,
        root: Path,
        principal_id: str | None,
        memberships: Mapping[str, frozenset[str]],
    ) -> None:
        self._root = root
        self._principal_id = principal_id
        self._memberships = memberships

    def _allowed_workspaces(self) -> frozenset[str]:
        allowed = self._memberships.get(self._principal_id) if self._principal_id else None
        return allowed if isinstance(allowed, frozenset) else frozenset()

    def list_workspace_ids(self) -> list[str]:
        """List valid current memberships without checking storage existence."""
        return sorted(
            workspace_id
            for workspace_id in self._allowed_workspaces()
            if _is_valid_workspace_id(workspace_id)
        )

    def _require_workspace(self, workspace_id: str) -> None:
        if not _is_valid_workspace_id(workspace_id) or workspace_id not in self._allowed_workspaces():
            raise WorkspaceAccessDenied("Acceso al espacio denegado.")

    def read_tracking_state(self, *, workspace_id: str, target_id: str) -> str | None:
        """Read the target's current state after checking workspace membership."""
        self._require_workspace(workspace_id)
        return read_workspace_tracking_state(
            root=self._root, workspace_id=workspace_id, target_id=target_id,
        )

    def read_tracking_page(
        self, *, workspace_id: str, limit: int, after: str | None = None,
    ) -> dict:
        """Read a tracking page after checking workspace membership."""
        self._require_workspace(workspace_id)
        return read_workspace_tracking_page(
            root=self._root, workspace_id=workspace_id, limit=limit, after=after,
        )

    def read_tracking_states_page(
        self, *, workspace_id: str, limit: int, after: str | None = None,
    ) -> dict:
        """Read only target identifiers and states after checking membership."""
        self._require_workspace(workspace_id)
        return read_workspace_tracking_states_page(
            root=self._root, workspace_id=workspace_id, limit=limit, after=after,
        )

    def read_history_page(
        self, *, workspace_id: str, target_id: str, limit: int, after: int | None = None,
    ) -> dict:
        """Deny before resolving any path, then delegate the authorized query."""
        self._require_workspace(workspace_id)
        return read_workspace_tracking_history_page(
            root=self._root, workspace_id=workspace_id, target_id=target_id, limit=limit, after=after,
        )
