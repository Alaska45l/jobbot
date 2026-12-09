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
import re
import shutil
import tempfile
from collections.abc import Callable
from datetime import date
from pathlib import Path
from typing import Final
from urllib.parse import quote

from jobbot.cv import profiles
from jobbot.cv.profiles import CONTACT, DEFAULT_PROFILE, CVProfile, Entry, get_profile
from jobbot.cv.routing import normalizar_senal, palabras_en

logger = logging.getLogger("jobbot.cv_builder")

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

PROJECT_ROOT: Final[Path] = Path(__file__).resolve().parents[3]
TEMPLATE_DIR: Final[Path] = Path(__file__).parent / "templates"
TEMPLATE_PATH: Final[Path] = TEMPLATE_DIR / "cv.typ"

# Marcadores textuales reemplazados en una sola pasada.
_UNREPLACED_MARKER_RE: Final[re.Pattern[str]] = re.compile(
    r"\{\{\s*[A-Z_]+\s*\}\}"
)

# Timeout máximo para que typst termine la compilación (segundos).
_COMPILE_TIMEOUT_S: Final[float] = 30.0

# Keywords de fallback si el caller no provee ninguna.
# Cubren el perfil admin/IT más genérico para no dejar la sección vacía.
KEYWORDS_FALLBACK: Final[list[str]] = [
    "Soporte IT",
    "Administración",
    "Redes TCP/IP",
    "Microsoft 365",
    "Gestión documental",
    "Atención al cliente",
    "Python",
    "Linux",
]


# ---------------------------------------------------------------------------
# Excepción propia
# ---------------------------------------------------------------------------

class CVCompilationError(Exception):
    """
    Lanzada cuando la compilación del CV falla por cualquier motivo:
    binario ausente, plantilla inexistente, error de sintaxis Typst, timeout.

    El mensaje siempre incluye suficiente contexto para diagnosticar sin
    tener que revisar los logs — incluye empresa, stderr de typst y código.
    """
    pass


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


def _formatear_keywords_typst(keywords: list[str]) -> str:
    """
    Convierte una lista Python al formato de array Typst inline.

    Ejemplo:
        ["Python", "Redes", "Soporte IT"]
        → '"Python", "Redes", "Soporte IT"'

    El resultado se inyecta en la plantilla así:
        #let kw_list = ({{ KEYWORDS }})
        → #let kw_list = ("Python", "Redes", "Soporte IT")

    Las comillas internas de cada keyword se escapan para evitar
    que rompan la sintaxis Typst.

    Args:
        keywords: Lista de strings a formatear.

    Returns:
        String listo para reemplazar {{ KEYWORDS }} en la plantilla.
    """
    return ", ".join(_typst_string(keyword) for keyword in keywords)


def _escape_typst_text(value: str) -> str:
    replacements = {
        "\\": "\\\\",
        "#": "\\#",
        "[": "\\[",
        "]": "\\]",
        "$": "\\$",
        "@": "\\@",
    }
    escaped = value
    for original, replacement in replacements.items():
        escaped = escaped.replace(original, replacement)
    return escaped


def _typst_string(value: str) -> str:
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
) -> str:
    skills = profile.skills
    if (
        profile.code == DEFAULT_PROFILE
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


def _contact_links(profile: CVProfile) -> str:
    links = []
    if profile.show_portfolio:
        links.append((f"https://{CONTACT['portfolio']}", CONTACT["portfolio"]))
    if profile.show_github:
        links.append((f"https://{CONTACT['github']}", CONTACT["github"]))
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
) -> bytes:

    await _verificar_typst()

    profile = get_profile(perfil_cv)
    photo_path = None
    if profile.show_photo:
        photo_path = next((
            path for name in ("perfil.webp", "perfil.jpg", "perfil.png")
            if (path := PROJECT_ROOT / "cvs" / name).is_file()
        ), None)

    carnet = ""
    expires = profiles.CARNET_MANIPULACION_VENCE
    if profile.food_handling and expires and expires >= date.today():
        carnet = profiles.CARNET_MANIPULACION

    kw_efectivas = keywords if priorizar_requisitos else (keywords or KEYWORDS_FALLBACK)
    priority = tuple(keywords) if priorizar_requisitos else ()
    target_label = ""
    if priorizar_requisitos and normalizar_senal(puesto_objetivo) != normalizar_senal(profile.title):
        target_label = puesto_objetivo
    email = CONTACT["email"]
    render_text = _emphasize_keywords(profile.emphasis)
    template_raw = await asyncio.to_thread(TEMPLATE_PATH.read_text, "utf-8")
    template_renderizado = _render_markers(
        template_raw,
        {
            "DOCUMENT_TITLE": _typst_string(f"{CONTACT['nombre']} - {profile.title}"),
            "EMPRESA": _escape_typst_text(nombre_empresa),
            "KEYWORDS": _formatear_keywords_typst(kw_efectivas),
            "NOMBRE": _typst_string(CONTACT["nombre"]),
            "TITULO": _typst_string(profile.title),
            "UBICACION": _typst_string(CONTACT["ubicacion"]),
            "EMAIL_TEXT": _typst_string(email),
            "EMAIL_URI": _typst_string(f"mailto:{quote(email, safe='@+')}"),
            "TELEFONO": _typst_string(CONTACT["telefono"]),
            "WEB_LINKS": _contact_links(profile),
            "FOTO": _typst_string(photo_path.name) if photo_path else "none",
            "ACCENT": _typst_string(profile.accent),
            "CARNET": _typst_string(carnet),
            "SUMMARY": render_text(profile.summary),
            "SECTIONS": _format_sections(profile, keywords, puesto_objetivo, render_text, priority),
            "PUESTO_OBJETIVO": _typst_string(target_label),
            "PARRAFO_EMPRESA": parrafo_empresa,
        },
    )

    # Validación superficial: advertir si quedó algún marcador sin reemplazar.
    for marker in sorted(set(_UNREPLACED_MARKER_RE.findall(template_renderizado))):
        logger.warning(
            "Marcador '%s' no fue reemplazado en la plantilla | empresa='%s'",
            marker, nombre_empresa,
        )

    # Compilación en directorio temporal (autodestruct al salir del bloque)
    with tempfile.TemporaryDirectory(prefix="jobbot_cv_") as tmp_dir:
        tmp      = Path(tmp_dir)
        typ_in   = tmp / "cv.typ"
        pdf_out  = tmp / "cv.pdf"

        if photo_path:
            await asyncio.to_thread(shutil.copy, photo_path, tmp / photo_path.name)

        # Escribir plantilla renderizada en el temp dir
        await asyncio.to_thread(
            typ_in.write_text, template_renderizado, "utf-8"
        )

        # Lanzar typst compile como subproceso asíncrono.
        # create_subprocess_exec (no shell=True) → sin inyección de comandos.
        proc = await asyncio.create_subprocess_exec(
            "typst", "compile",
            str(typ_in),
            str(pdf_out),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

        try:
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(),
                timeout=_COMPILE_TIMEOUT_S,
            )
        except asyncio.TimeoutError:
            proc.kill()
            await proc.communicate()   # drenar pipes para evitar deadlock
            raise CVCompilationError(
                f"Timeout: typst compile superó {_COMPILE_TIMEOUT_S}s | "
                f"empresa='{nombre_empresa}'"
            )

        # Verificar código de salida
        if proc.returncode != 0:
            stderr_text = stderr.decode("utf-8", errors="replace").strip()
            raise CVCompilationError(
                f"typst compile falló (código {proc.returncode}) | "
                f"empresa='{nombre_empresa}'\n"
                f"stderr: {stderr_text[:600]}"
            )

        # Guardia extra: typst puede terminar con código 0 sin generar el PDF
        # si hay warnings fatales en versiones antiguas
        if not pdf_out.exists():
            raise CVCompilationError(
                f"typst compile terminó sin error pero no generó el PDF | "
                f"empresa='{nombre_empresa}' | esperado: {pdf_out}"
            )

        # Leer bytes dentro del bloque with (antes de que el tempdir se destruya)
        pdf_bytes: bytes = await asyncio.to_thread(pdf_out.read_bytes)

    logger.info(
        "CV compilado exitosamente | empresa='%s' | perfil=%s | size=%d bytes | keywords=[%s]",
        nombre_empresa, profile.code,
        len(pdf_bytes),
        ", ".join(kw_efectivas),
    )
    return pdf_bytes
