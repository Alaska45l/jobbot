"""Local-only FastAPI and template configuration shared with search."""

import secrets
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import PlainTextResponse
from fastapi.templating import Jinja2Templates

_TEMPLATES = Path(__file__).with_name("templates")


def local_app(port, lifespan=None):
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
    views = Jinja2Templates(directory=str(_TEMPLATES))
    origin = f"http://127.0.0.1:{port}"

    @app.middleware("http")
    async def access(request: Request, call_next):
        if request.headers.get("host") != f"127.0.0.1:{port}":
            return PlainTextResponse("Abrí la bandeja en 127.0.0.1.", status_code=400)
        if request.method == "POST" and (
            request.headers.get("origin") != origin
            or request.headers.get("sec-fetch-site") == "cross-site"
        ):
            return PlainTextResponse("Origen del formulario inválido.", status_code=403)
        if request.url.path == "/buscar":
            request.state.search_nonce = secrets.token_urlsafe(24)
        response = await call_next(request)
        response.headers.update(
            {
                "Cache-Control": "no-store",
                "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
                "X-Content-Type-Options": "nosniff",
                "Referrer-Policy": "same-origin",
            }
        )
        if request.url.path == "/buscar":
            response.headers["Content-Security-Policy"] += (
                f"; script-src 'nonce-{request.state.search_nonce}'"
            )
        return response

    return app, views
