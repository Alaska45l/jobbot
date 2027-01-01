"""Standalone experimental HTTP boundary for a workspace tracking state."""

from collections.abc import Mapping
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .db.tracking import STATES
from .workspace_access import WorkspaceAccessDenied, WorkspaceHistoryAccess
from .workspace_tracking import BlankTargetError


PRINCIPAL_SCOPE_KEY = "jobbot.trusted_principal_id"


def create_workspace_read_app(
    *, root: Path, memberships: Mapping[str, frozenset[str]],
) -> FastAPI:
    """Use a trusted root and live map, and take identity from trusted ASGI code.

    The caller sets PRINCIPAL_SCOPE_KEY in the server-side scope per request.
    With no trusted identity the route denies access by default.
    """
    app = FastAPI(openapi_url=None, docs_url=None, redoc_url=None, redirect_slashes=False)

    @app.get("/workspaces/{workspace_id}/targets/{target_id}/state")
    def read_state(request: Request, workspace_id: str, target_id: str) -> JSONResponse:
        principal = request.scope.get(PRINCIPAL_SCOPE_KEY)
        if not isinstance(principal, str) or not principal.strip():
            principal = None
        access = WorkspaceHistoryAccess(
            root=root,
            principal_id=principal,
            memberships=memberships,
        )
        headers = {"Cache-Control": "no-store"}
        try:
            state = access.read_tracking_state(workspace_id=workspace_id, target_id=target_id)
            if state is not None and state not in STATES:
                raise ValueError("Estado de seguimiento inválido.")
        except WorkspaceAccessDenied:
            return JSONResponse(
                {"detail": "Acceso al espacio denegado."}, status_code=403, headers=headers,
            )
        except BlankTargetError:
            return JSONResponse(
                {"detail": "Objetivo inválido."}, status_code=400, headers=headers,
            )
        except Exception:
            # Keep storage paths, values and exception details out of HTTP responses.
            return JSONResponse(
                {"detail": "No se pudo leer el estado."}, status_code=500, headers=headers,
            )
        return JSONResponse({"state": state}, headers=headers)

    return app
