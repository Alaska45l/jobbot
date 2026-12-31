"""Experimental authorization for workspace tracking reads.

Trusted application code constructs a reader with a local root, an already
established principal and an exact principal-to-workspace membership map.
The reader keeps the principal and mapping supplied at construction. Each read
uses the mapping entry at authorization time, so replacing or deleting the entry
affects subsequent reads. A read already authorized may finish. The request may
supply only workspace and target identifiers and pagination parameters. This
module does not authenticate callers or protect direct calls to internal APIs.
"""

from collections.abc import Mapping
from pathlib import Path

from .workspace_tracking import (
    read_workspace_tracking_history_page,
    read_workspace_tracking_page,
    read_workspace_tracking_state,
    read_workspace_tracking_states_page,
)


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

    def _require_workspace(self, workspace_id: str) -> None:
        allowed = self._memberships.get(self._principal_id) if self._principal_id else None
        if (
            not isinstance(workspace_id, str)
            or not isinstance(allowed, frozenset)
            or workspace_id not in allowed
        ):
            raise PermissionError("Acceso al espacio denegado.")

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
