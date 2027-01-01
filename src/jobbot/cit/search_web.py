"""The search entry point deliberately has no sender or background lifespan."""

from __future__ import annotations

import secrets
import sqlite3
from urllib.parse import parse_qs, urlencode

from fastapi import HTTPException, Request
from fastapi.responses import RedirectResponse

from ..search import CITY, FILTERS, UNKNOWN, search
from ..search_refresh import enabled, refresh
from .site import local_app


def create_search_app(port=8766):
    app, views = local_app(port)
    install_search(app, views)

    @app.get("/")
    def home():
        return RedirectResponse("/buscar", 303)

    return app


def install_search(app, views, *, cit_path=None, sections=None):
    csrf = secrets.token_urlsafe(32)

    @app.get("/buscar")
    def results(
        request: Request,
        q: str = "",
        city: str = CITY,
        source: str = "",
        channel: str = "",
        shift: str = "",
        age: str = "",
        section: str = "jobs",
        hide_expired: str = "",
        page: int = 1,
    ):
        if hide_expired not in ("", "1"):
            raise HTTPException(400, "Filtro de vencimiento inválido.")
        params = {
            "q": q,
            "city": city,
            "source": source,
            "channel": channel,
            "shift": shift,
            "age": age,
            "section": section,
        }
        if any(len(value) > 240 for value in params.values()):
            raise HTTPException(400, "Consulta demasiado larga.")
        try:
            data = search(**params, hide_expired=bool(hide_expired), cit_path=cit_path)
        except ValueError as exc:
            raise HTTPException(400, "Filtro inválido.") from exc
        pages = max(1, (data["total"] + 24) // 25)
        page = max(1, min(page, pages))
        rows = data.pop("items")[(page - 1) * 25 : page * 25]

        if hide_expired:
            params["hide_expired"] = "1"

        def link(**values):
            return "/buscar?" + urlencode({**params, **values})

        return views.TemplateResponse(
            request=request,
            name="search.html",
            context=dict(
                **data,
                rows=rows,
                params=params,
                sections=sections,
                filters=FILTERS,
                unknown=UNKNOWN,
                enabled=enabled(),
                token=csrf,
                link=link,
                page=page,
                pages=pages,
            ),
        )

    @app.post("/buscar/actualizar")
    async def update(request: Request):
        if (
            request.headers.get("content-type", "").split(";")[0]
            != "application/x-www-form-urlencoded"
        ):
            raise HTTPException(415)
        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > 2048:
                raise HTTPException(413)
        fields = parse_qs(body.decode("ascii", "replace"))
        if not secrets.compare_digest(
            fields.get("token", [""])[0].encode(), csrf.encode()
        ):
            raise HTTPException(403)
        try:
            await refresh(fields.get("only", [None])[0] or None, cit_path=cit_path)
        except (ValueError, sqlite3.Error, OSError) as exc:
            raise HTTPException(
                409, "No se pudo actualizar. La búsqueda local sigue disponible."
            ) from exc
        return RedirectResponse("/buscar?" + urlencode(request.query_params), 303)
