"""Local-only FastAPI and template configuration shared with search."""

import re
import secrets
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, PlainTextResponse
from fastapi.templating import Jinja2Templates

_TEMPLATES = Path(__file__).with_name("templates")
_STATIC = Path(__file__).with_name("static")
_STATIC_ASSETS: dict[str, tuple[str, str]] = {
    "/static/tero/logo-horizontal.svg": ("tero/logo-horizontal.svg", "image/svg+xml"),
    "/static/tero/logo-claro.svg": ("tero/logo-claro.svg", "image/svg+xml"),
    "/static/tero/logo-monocromo.svg": ("tero/logo-monocromo.svg", "image/svg+xml"),
    "/static/tero/isotipo.svg": ("tero/isotipo.svg", "image/svg+xml"),
    "/static/tero/isotipo-claro.svg": ("tero/isotipo-claro.svg", "image/svg+xml"),
    "/static/tero/tero-pixel.svg": ("tero/tero-pixel.svg", "image/svg+xml"),
    "/static/fonts/SpaceGrotesk_700Bold.ttf": ("fonts/SpaceGrotesk_700Bold.ttf", "font/ttf"),
    "/static/fonts/IBMPlexSans_400Regular.ttf": ("fonts/IBMPlexSans_400Regular.ttf", "font/ttf"),
    "/static/fonts/IBMPlexSans_700Bold.ttf": ("fonts/IBMPlexSans_700Bold.ttf", "font/ttf"),
    "/static/fonts/DMMono_400Regular.ttf": ("fonts/DMMono_400Regular.ttf", "font/ttf"),
    "/static/fonts/space-grotesk-OFL.txt": ("fonts/space-grotesk-OFL.txt", "text/plain; charset=utf-8"),
    "/static/fonts/ibm-plex-sans-OFL.txt": ("fonts/ibm-plex-sans-OFL.txt", "text/plain; charset=utf-8"),
    "/static/fonts/dm-mono-OFL.txt": ("fonts/dm-mono-OFL.txt", "text/plain; charset=utf-8"),
}


_NONCE_PATHS = frozenset(
    {
        "/", "/telefono", "/presenciales", "/historial", "/descartados",
        "/inicio",
        "/buscar",
        "/guardadas",
        "/oportunidades/detalle",
        "/oportunidades/corregir",
        "/seguimiento",
        "/seguimiento/detalle",
        "/preparar",
        "/curriculums",
        "/curriculums/contacto",
        "/curriculums/crear",
        "/curriculums/editar",
        "/curriculums/duplicar",
        "/curriculums/archivar",
        "/curriculums/restaurar",
        "/curriculums/predeterminado",
        "/curriculums/vincular",
        "/curriculums/local-predeterminado",
        "/curriculums/local-copiar-editable",
        "/curriculums/actualizar-catalogo",
        "/curriculums/importar",
        "/curriculums/foto",
        "/curriculums/preview",
        "/fuentes",
        "/configuracion",
    }
)
_FRAME_PDF_PATHS = frozenset({"/preparar", "/curriculums"})
_PREVIEW_RE = re.compile(r"/avisos/[0-9]+/previa/[^/]+")
_EMBEDDABLE_PDF_RE = re.compile(r"/(?:curriculums/(?:preview-pdf/[^/]+|[^/]+/pdf)|avisos/[0-9]+/previa/[^/]+/cv)")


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
        needs_nonce = request.url.path in _NONCE_PATHS
        if re.fullmatch(r"/avisos/[0-9]+(?:/previa/[^/]+|/preparar)?", request.url.path):
            needs_nonce = True
        if needs_nonce:
            request.state.search_nonce = secrets.token_urlsafe(24)
        response = await call_next(request)
        content_type = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
        is_download = response.headers.get("content-disposition", "").lower().startswith("attachment")
        allow_same_origin_frame = (
            request.method == "GET"
            and response.status_code == 200
            and content_type == "application/pdf"
            and not is_download
            and bool(_EMBEDDABLE_PDF_RE.fullmatch(request.url.path))
        )
        frame_ancestors = "'self'" if allow_same_origin_frame else "'none'"
        is_static = request.url.path.startswith("/static/")
        if is_static:
            csp = "default-src 'none'; style-src 'unsafe-inline'; form-action 'none'; frame-ancestors 'none'; base-uri 'none'"
        else:
            csp = f"default-src 'none'; img-src 'self'; font-src 'self'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors {frame_ancestors}; base-uri 'none'"
            if needs_nonce and content_type == "text/html":
                csp += f"; script-src 'nonce-{request.state.search_nonce}'"
            if request.url.path in _FRAME_PDF_PATHS or _PREVIEW_RE.fullmatch(request.url.path):
                csp += "; frame-src 'self'"
            if request.url.path == "/curriculums" or request.url.path.startswith("/curriculums/"):
                csp += "; connect-src 'self'"
        response.headers.update(
            {
                "Cache-Control": "no-store",
                "Content-Security-Policy": csp,
                "X-Content-Type-Options": "nosniff",
                "Referrer-Policy": "same-origin",
            }
        )
        return response

    static_root = _STATIC.resolve()

    @app.get("/static/{asset_path:path}")
    async def static_asset(asset_path: str):
        if "\\" in asset_path or any(part in ("", ".", "..") for part in asset_path.split("/")):
            return PlainTextResponse("No encontrado.", status_code=404)
        entry = _STATIC_ASSETS.get(f"/static/{asset_path}")
        if not entry:
            return PlainTextResponse("No encontrado.", status_code=404)
        rel_path, media_type = entry
        resolved = (_STATIC / rel_path).resolve()
        if not resolved.is_relative_to(static_root) or not resolved.is_file():
            return PlainTextResponse("No encontrado.", status_code=404)
        return FileResponse(resolved, media_type=media_type)

    return app, views
