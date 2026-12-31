"""Experimental authorization for paginated tracking and history.

Trusted application code constructs a reader with a local root, an already
established principal and an exact principal-to-workspace membership map.
Construct a new reader when membership changes. The request may supply only
workspace and target identifiers and pagination parameters. This module does
not authenticate callers or protect direct calls to internal storage APIs.
"""

from collections.abc import Mapping
from pathlib import Path

from .workspace_tracking import read_workspace_tracking_history_page, read_workspace_tracking_page


class WorkspaceHistoryAccess:
    """Apply one workspace membership policy to both paginated reads."""

    def __init__(
        self,
        *,
        root: Path,
        principal_id: str | None,
        memberships: Mapping[str, frozenset[str]],
    ) -> None:
        self._root = root
        allowed = memberships.get(principal_id) if principal_id else None
        self._allowed_workspaces = allowed if isinstance(allowed, frozenset) else frozenset()

    def _require_workspace(self, workspace_id: str) -> None:
        if not isinstance(workspace_id, str) or workspace_id not in self._allowed_workspaces:
            raise PermissionError("Acceso al espacio denegado.")

    def read_tracking_page(
        self, *, workspace_id: str, limit: int, after: str | None = None,
    ) -> dict:
        """Read a tracking page after checking workspace membership."""
        self._require_workspace(workspace_id)
        return read_workspace_tracking_page(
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
