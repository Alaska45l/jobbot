"""
Generador de currículums de JobBot
Motor asíncrono para inyección de variables y compilación de CVs con Typst.

Python: 3.11+
Dependencias externas: typst CLI en PATH (no es un paquete Python)
Dependencias Python: stdlib únicamente (asyncio, tempfile, shutil, pathlib, logging)
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import shutil
import tempfile
from collections.abc import Callable
from datetime import date
from pathlib import Path
from typing import Final
from urllib.parse import quote

from jobbot.cv import profiles
from jobbot.cv.profiles import CONTACT, DEFAULT_PROFILE, PROFILES, CVProfile, Entry, get_profile
from jobbot.cv.routing import normalizar_senal, palabras_en

logger = logging.getLogger("jobbot.cv_builder")

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

TEMPLATE_DIR: Final[Path] = Path(__file__).parent / "templates"
TEMPLATE_PATH: Final[Path] = TEMPLATE_DIR / "cv.typ"

# Marcadores textuales reemplazados en una sola pasada.
_UNREPLACED_MARKER_RE: Final[re.Pattern[str]] = re.compile(
    r"\{\{\s*[A-Z_]+\s*\}\}"
)

# Timeout máximo para que typst termine la compilación (segundos).
_COMPILE_TIMEOUT_S: Final[float] = 30.0
_MAX_RENDER_PHOTO_BYTES: Final[int] = 2 * 1024 * 1024


def _validated_render_photo(render_data: dict) -> tuple[bytes, str] | None:
    raw_photo = render_data.get("photo")
    if raw_photo is None:
        return None
    if (
        not isinstance(raw_photo, tuple)
        or len(raw_photo) != 2
        or not isinstance(raw_photo[0], bytes)
        or raw_photo[1] not in ("png", "jpg", "webp")
    ):
        raise CVCompilationError("La foto del CV es inválida.")
    data, ext = raw_photo
    if not data or len(data) > _MAX_RENDER_PHOTO_BYTES:
        raise CVCompilationError("La foto del CV supera el límite de 2 MiB.")
    valid_magic = (
        (ext == "png" and data.startswith(b"\x89PNG\r\n\x1a\n"))
        or (ext == "jpg" and data.startswith(b"\xff\xd8\xff"))
        or (ext == "webp" and len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP")
    )
    if not valid_magic:
        raise CVCompilationError("El formato de la foto del CV no es válido.")
    return data, ext

# ---------------------------------------------------------------------------
# Excepción propia
# ---------------------------------------------------------------------------

class CVCompilationError(Exception):
    """Error de configuración, compilación o validación del documento."""


# ---------------------------------------------------------------------------
# Helpers internos
# ---------------------------------------------------------------------------

async def _verificar_typst() -> None:

    disponible = await asyncio.to_thread(shutil.which, "typst")
    if disponible is None:
        raise CVCompilationError(
            "El binario 'typst' no está disponible en PATH.\n"
            "Instalalo con:\n"
            "  cargo install typst-cli\n"
            "O descargá el binario desde:\n"
            "  https://github.com/typst/typst/releases\n"
            "Verificá con: typst --version"
        )
    logger.debug("typst encontrado en: %s", disponible)


def _typst_string(value: str) -> str:
    # Typst usa escapes de cadena compatibles salvo los escapes Unicode de
    # control de JSON. El contenido se conserva como datos de texto.
    value = "".join(char for char in value if ord(char) >= 32 or char in "\n\t\r")
    return json.dumps(value, ensure_ascii=False)


def _typst_text(value: str) -> str:
    return f"#text({_typst_string(value)})"


def _emphasize_keywords(phrases: tuple[str, ...]) -> Callable[[str], str]:
    """Resalta la primera aparición de cada frase sin modificar el texto."""
    if not phrases:
        return _typst_text

    alternatives = "|".join(re.escape(phrase) for phrase in sorted(phrases, key=len, reverse=True))
    pattern = re.compile(rf"(?<!\w)({alternatives})(?!\w)", re.IGNORECASE)
    highlighted: set[str] = set()

    def render(value: str) -> str:
        parts = []
        for index, part in enumerate(pattern.split(value)):
            if not part:
                continue
            key = part.casefold()
            if index % 2 and key not in highlighted:
                highlighted.add(key)
                parts.append(f"#strong(text({_typst_string(part)}))")
            else:
                parts.append(_typst_text(part))
        return "".join(parts)

    return render


def _format_bullets(
    items: tuple[str, ...], render_text: Callable[[str], str], priority: tuple[str, ...] = (),
) -> str:
    if priority:
        items = tuple(sorted(items, key=lambda item: -len(palabras_en(item, priority))))
    return "\n".join(f"- {render_text(item)}" for item in items)


def _format_entries(
    entries: tuple[Entry, ...], render_text: Callable[[str], str], priority: tuple[str, ...] = (),
) -> str:
    blocks = []
    for item in entries:
        name = _typst_string(item.name)
        if item.url:
            name = f"link({_typst_string(item.url)}, underline(text({name})))"
        points = f"[\n{_format_bullets(item.points, render_text, priority)}\n]" if item.points else "[]"
        blocks.append(
            f"#entry({name}, {_typst_string(item.period)}, "
            f"{_typst_string(item.detail)}, {points})"
        )
    return "\n\n".join(blocks)


def _format_sections(
    profile: CVProfile,
    keywords: list[str],
    target: str,
    render_text: Callable[[str], str] = _typst_text,
    priority: tuple[str, ...] = (),
    *,
    include_security_note: bool = True,
) -> str:
    skills = profile.skills
    if (
        include_security_note
        and profile.code == DEFAULT_PROFILE
        and profiles.REPORTE_RESPONSABLE_REFERENCIA
        and re.search(r"\b(seguridad|security|control de accesos|permisos)\b",
                      " ".join([*keywords, target]), re.IGNORECASE)
    ):
        skills = (*skills, profiles.REPORTE_RESPONSABLE)

    project_heading = "Práctica" if profile.code == "CV_Recepcion_Sanitaria" else "Proyectos"
    entries = {
        "experience": ("Experiencia", profile.experience),
        "education": ("Educación", profile.education),
        "projects": (project_heading, profile.projects),
    }
    blocks = []
    for key in profile.sections:
        if key == "skills":
            heading, body = "Herramientas y conocimientos", _format_bullets(skills, render_text, priority)
        elif key == "idiomas":
            heading, body = "Idiomas", render_text(profile.idiomas) if profile.idiomas else ""
        else:
            heading, items = entries[key]
            body = _format_entries(items, render_text, priority if key == "experience" else ())
        if body:
            blocks.append(f"#section[{heading}][\n{body}\n]")
    return "\n\n".join(blocks)


def _contact_links(profile: CVProfile, contact: dict[str, str] | None = None) -> str:
    data = CONTACT if contact is None else contact
    links = []
    if profile.show_portfolio and data.get("portfolio"):
        links.append((f"https://{data['portfolio']}", data["portfolio"]))
    if profile.show_github and data.get("github"):
        links.append((f"https://{data['github']}", data["github"]))
    items = " ".join(
        f"({_typst_string(url)}, {_typst_string(label)})," for url, label in links
    )
    return f"({items})"


def _render_markers(template_raw: str, values: dict[str, str]) -> str:
    return _UNREPLACED_MARKER_RE.sub(
        lambda match: values.get(match[0][2:-2].strip(), match[0]),
        template_raw,
    )


# ---------------------------------------------------------------------------
# API pública
# ---------------------------------------------------------------------------

async def compilar_cv_dinamico(
    nombre_empresa: str,
    keywords: list[str],
    perfil_cv: str = DEFAULT_PROFILE,
    puesto_objetivo: str = "",
    parrafo_empresa: str = "",
    *,
    priorizar_requisitos: bool = False,
    render_data: dict | None = None,
) -> bytes:
    if render_data is not None:
        if (
            not isinstance(render_data, dict)
            or not isinstance(render_data.get("contact"), dict)
            or not isinstance(render_data.get("profile"), CVProfile)
        ):
            raise CVCompilationError("Los datos de renderizado del CV son inválidos.")
        contact = render_data["contact"]
        profile = render_data["profile"]
        is_demo = False
        await _verificar_typst()
    else:
        if perfil_cv not in PROFILES and perfil_cv not in profiles.PROFILE_ALIASES:
            raise CVCompilationError("El código de perfil no existe. Revisá el catálogo de CV.")
        await _verificar_typst()
        contact = CONTACT
        profile = get_profile(perfil_cv)
        is_demo = not profiles.perfil_configurado(profile.code)

    photo_path = None
    render_photo: tuple[bytes, str] | None = None
    if render_data is not None:
        if profile.show_photo:
            render_photo = _validated_render_photo(render_data)
    elif profile.show_photo and not is_demo:
        custom_photo = os.getenv("JOBBOT_CANDIDATE_PHOTO")
        if custom_photo:
            photo_path = Path(custom_photo).expanduser()
        else:
            photo_path = next((
                path for name in ("perfil.webp", "perfil.jpg", "perfil.png")
                if (path := Path("cvs") / name).is_file()
            ), None)

    photo_name = f"photo.{render_photo[1]}" if render_photo is not None else (photo_path.name if photo_path else None)

    carnet = ""
    if render_data is None:
        expires = profiles.CARNET_MANIPULACION_VENCE
        if profile.food_handling and expires and expires >= date.today():
            carnet = profiles.CARNET_MANIPULACION

    priority = tuple(keywords) if priorizar_requisitos else ()
    target_label = ""
    if priorizar_requisitos and normalizar_senal(puesto_objetivo) != normalizar_senal(profile.title):
        target_label = puesto_objetivo
    email = contact["email"]
    render_text = _emphasize_keywords(profile.emphasis)
    try:
        template_raw = await asyncio.to_thread(TEMPLATE_PATH.read_text, "utf-8")
    except OSError as exc:
        raise CVCompilationError("No se pudo leer la plantilla de CV") from exc
    template_renderizado = _render_markers(
        template_raw,
        {
            "DOCUMENT_TITLE": _typst_string(f"{contact['nombre']} - {profile.title}"),
            "NOMBRE": _typst_string(contact["nombre"]),
            "TITULO": _typst_string(profile.title),
            "UBICACION": _typst_string(contact["ubicacion"]),
            "EMAIL_TEXT": _typst_string(email),
            "EMAIL_URI": _typst_string(f"mailto:{quote(email, safe='@+')}"),
            "TELEFONO": _typst_string(contact["telefono"]),
            "WEB_LINKS": _contact_links(profile, contact),
            "FOTO": _typst_string(photo_name) if photo_name else "none",
            "ACCENT": _typst_string(profile.accent),
            "CARNET": _typst_string(carnet),
            "SUMMARY": "\n\n".join(
                "#linebreak()".join(render_text(line) for line in paragraph.split("\n"))
                for paragraph in profile.summary.split("\n\n")
            ),
            "SECTIONS": _format_sections(
                profile, keywords, puesto_objetivo, render_text, priority,
                include_security_note=render_data is None,
            ),
            "PUESTO_OBJETIVO": _typst_string(target_label),
            "DEMO": "true" if is_demo else "false",
        },
    )

    # Compilación en directorio temporal (autodestruct al salir del bloque)
    with tempfile.TemporaryDirectory(prefix="jobbot_cv_") as tmp_dir:
        tmp      = Path(tmp_dir)
        typ_in   = tmp / "cv.typ"
        pdf_out  = tmp / "cv.pdf"

        if render_photo is not None:
            try:
                await asyncio.to_thread((tmp / photo_name).write_bytes, render_photo[0])
            except OSError as exc:
                raise CVCompilationError("No se pudo preparar la foto privada del CV") from exc
        elif photo_path:
            try:
                await asyncio.to_thread(shutil.copy, photo_path, tmp / photo_path.name)
            except OSError as exc:
                raise CVCompilationError("No se pudo leer la foto del candidato") from exc

        # Escribir plantilla renderizada en el temp dir
        await asyncio.to_thread(
            typ_in.write_text, template_renderizado, "utf-8"
        )

        launch = asyncio.create_task(asyncio.create_subprocess_exec(
            "typst", "compile", "--root", str(tmp),
            str(typ_in), str(pdf_out),
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        ))
        try:
            proc = await asyncio.shield(launch)
        except asyncio.CancelledError:
            try:
                proc = await launch
            except OSError:
                pass
            else:
                await _stop_compile(proc)
            raise
        except OSError as exc:
            raise CVCompilationError("No se pudo iniciar Typst") from exc

        try:
            await asyncio.wait_for(proc.wait(), timeout=_COMPILE_TIMEOUT_S)
        except TimeoutError as exc:
            await _stop_compile(proc)
            raise CVCompilationError(f"Typst superó el límite de {_COMPILE_TIMEOUT_S:g} s") from exc
        except asyncio.CancelledError:
            await _stop_compile(proc)
            raise
        if proc.returncode != 0:
            raise CVCompilationError(
                f"Typst terminó con código {proc.returncode}. Revisá la plantilla y la foto."
            )
        try:
            pdf_bytes = await asyncio.to_thread(pdf_out.read_bytes)
        except OSError as exc:
            raise CVCompilationError("Typst terminó sin generar un PDF legible") from exc
        if not pdf_bytes.startswith(b"%PDF-") or len(pdf_bytes) > 5 * 1024 * 1024:
            raise CVCompilationError("El CV generado debe ser un PDF de hasta 5 MB")

    logger.debug("CV compilado | perfil=%s | bytes=%d", profile.code, len(pdf_bytes))
    return pdf_bytes


async def _stop_compile(process: asyncio.subprocess.Process) -> None:
    try:
        process.kill()
    except ProcessLookupError:
        pass
    await process.wait()
