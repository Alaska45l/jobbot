"""Recolección HTTP de sitios y persistencia incremental de su evidencia."""

from __future__ import annotations

import asyncio
import http.client
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from threading import Event
from urllib.parse import urlsplit, urlunsplit

from jobbot.config import COOLDOWN_SCRAPING_DAYS
from jobbot.db import manager as db
from jobbot.scoring.engine import ResultadoScoring, analizar_empresa, scoring_to_dict
from jobbot.scraper.navigation import (
    MAX_PAGES,
    MAX_PAGE_REQUESTS,
    AccesoDenegado,
    Navegacion,
    enlaces_prioritarios,
)
from jobbot.utils.domain import extract_domain, normalize_http_url, url_publicada

logger = logging.getLogger("jobbot.scraper")

SCRAPING_COOLDOWN = timedelta(days=COOLDOWN_SCRAPING_DAYS)
FAILURE_COOLDOWN = timedelta(hours=1)
BLOCKED_COOLDOWN = timedelta(days=1)


class EstadoSitio(StrEnum):
    OK = "ok"
    BLOQUEADO = "bloqueado"
    INACCESIBLE = "inaccesible"
    INVALIDO = "invalido"


@dataclass(frozen=True, slots=True)
class Sitio:
    estado: EstadoSitio
    paginas: tuple[tuple[str, str], ...] = ()

    @property
    def html(self) -> str:
        return "\n".join(html for _, html in self.paginas)


def _recoger_sitio(url: str, inicio: str, stop: Event) -> Sitio:
    if not url:
        return Sitio(EstadoSitio.INVALIDO)
    dominio = extract_domain(url)
    navegacion = Navegacion(dominio, stop)
    parts = urlsplit(url)
    home = urlunsplit((parts.scheme, parts.netloc, "/", "", ""))
    urls = dict.fromkeys(candidate for candidate in (inicio, url, home) if candidate)
    pendientes = [(0, candidate) for candidate in urls if extract_domain(candidate) == dominio]
    paginas: dict[str, str] = {}
    visitadas: set[str] = set()
    bloqueado = False
    while pendientes and len(paginas) < MAX_PAGES and len(visitadas) < MAX_PAGE_REQUESTS:
        _, actual = pendientes.pop(0)
        if actual in visitadas:
            continue
        visitadas.add(actual)
        try:
            final_url, html = navegacion.page(actual)
        except AccesoDenegado:
            bloqueado = True
            if navegacion.restringido:
                break
            continue
        except (OSError, http.client.HTTPException):
            logger.debug("Solicitud fallida | dominio=%s", dominio)
            continue
        if not html.strip() or final_url in paginas:
            continue
        paginas[final_url] = html
        pendientes.extend(enlaces_prioritarios(html, final_url, dominio))
        pendientes.sort(key=lambda candidate: candidate[0])
    if paginas:
        return Sitio(EstadoSitio.OK, tuple(paginas.items()))
    return Sitio(EstadoSitio.BLOQUEADO if bloqueado else EstadoSitio.INACCESIBLE)


async def obtener_sitio(url_o_dominio: str, *, inicio: str | None = None) -> Sitio:
    """Lee el sitio dentro de un presupuesto fijo sin ejecutar JavaScript."""
    url = normalize_http_url(url_o_dominio)
    inicio_seguro = normalize_http_url(inicio) if inicio else ""
    stop = Event()
    try:
        sitio = await asyncio.to_thread(_recoger_sitio, url, inicio_seguro, stop)
    finally:
        stop.set()
    logger.info(
        "Rastreo | dominio=%s | estado=%s | páginas=%d",
        extract_domain(url), sitio.estado, len(sitio.paginas),
    )
    return sitio


async def scrape_dominio(url_o_dominio: str) -> str:
    """Compatibilidad para consumidores que solo necesitan el HTML agregado."""
    return (await obtener_sitio(url_o_dominio)).html


def _reciente(value: str | None, max_age: timedelta) -> bool:
    if not value:
        return False
    try:
        timestamp = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return False
    timestamp = timestamp if timestamp.tzinfo else timestamp.replace(tzinfo=timezone.utc)
    return timestamp >= datetime.now(timezone.utc) - max_age


async def procesar_dominio(
    url_o_dominio: str,
    nombre_empresa: str | None = None,
    rubro: str | None = None,
    min_score_para_log: int = 0,
    forzar_rescraping: bool = False,
) -> ResultadoScoring | None:
    dominio = extract_domain(url_o_dominio)
    if not dominio:
        return None
    empresa = dict(await asyncio.to_thread(db.get_empresa_by_dominio, dominio) or {})
    if not forzar_rescraping:
        fallo = empresa.get("estado_scraping")
        espera = BLOCKED_COOLDOWN if fallo == EstadoSitio.BLOQUEADO else FAILURE_COOLDOWN
        if _reciente(empresa.get("fecha_scraping"), SCRAPING_COOLDOWN):
            return None
        if fallo and fallo != EstadoSitio.OK and _reciente(empresa.get("ultimo_intento_scraping"), espera):
            return None

    sitio = await obtener_sitio(url_o_dominio, inicio=empresa.get("origen_url"))
    if sitio.estado != EstadoSitio.OK:
        await asyncio.to_thread(db.registrar_fallo_scrape, dominio, sitio.estado.value)
        return None

    paginas = tuple((url_publicada(url), html) for url, html in sitio.paginas)
    resultado = await asyncio.to_thread(
        analizar_empresa, sitio.html, dominio,
        all(url.startswith("https:") for url, _ in paginas),
        paginas=paginas,
    )
    evidencia = scoring_to_dict(resultado)
    evidencia["paginas"] = [url for url, _ in paginas]
    await asyncio.to_thread(
        db.persistir_scrape,
        nombre=nombre_empresa or empresa.get("nombre") or dominio,
        dominio=dominio,
        rubro=rubro or empresa.get("rubro") or resultado.rubro_detectado,
        perfil_cv=resultado.perfil_cv,
        score=resultado.score_total,
        contactos=tuple((c.valor, c.tipo, c.prioridad) for c in resultado.contactos),
        evidencia=evidencia,
    )
    if resultado.score_total >= min_score_para_log:
        logger.info("Empresa analizada | dominio=%s | score=%d", dominio, resultado.score_total)
    return resultado


async def procesar_lote(
    dominios: list[str],
    concurrencia: int = 3,
    min_score_para_log: int = 30,
    forzar_rescraping: bool = False,
    on_progress: Callable[[str, ResultadoScoring | None], None] | None = None,
) -> dict[str, ResultadoScoring | None]:
    """Procesa un lote con un número fijo de trabajadores."""
    if concurrencia < 1:
        raise ValueError("La concurrencia debe ser positiva")
    entradas = iter(dict.fromkeys(dominios))
    resultados = dict.fromkeys(dominios)

    async def trabajador() -> None:
        for dominio in entradas:
            resultado = await procesar_dominio(
                dominio, min_score_para_log=min_score_para_log,
                forzar_rescraping=forzar_rescraping,
            )
            resultados[dominio] = resultado
            if on_progress is not None:
                on_progress(dominio, resultado)

    async with asyncio.TaskGroup() as grupo:
        for _ in range(min(concurrencia, len(resultados))):
            grupo.create_task(trabajador())
    return resultados
