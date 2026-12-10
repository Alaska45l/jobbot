"""Actualiza el catálogo ATICMA y usa el flujo común de revisión SMTP."""

from __future__ import annotations

import asyncio
import json
import logging
from collections import Counter
from collections.abc import Iterable
from typing import TYPE_CHECKING

from jobbot.aticma.loader import import_aticma_to_db
from jobbot.aticma.router import route_company_to_cv
from jobbot.db.manager import (
    get_empresas_aticma_pendientes,
    registrar_fallo_scrape,
    update_empresa_scraped_data,
)
from jobbot.outreach.mailer import procesar_envios_pendientes
from jobbot.scoring.engine import analizar_empresa, scoring_to_dict
from jobbot.scraper.engine import Sitio, obtener_sitio
from jobbot.scraper.extractor import analyze_company_html
from jobbot.utils.domain import url_publicada
from jobbot.utils.html import parse_page

if TYPE_CHECKING:
    from argparse import Namespace
    from sqlite3 import Row

    from jobbot.core.orchestrator import EstadoBot

logger = logging.getLogger("jobbot.aticma")


def _guardar_enriquecimiento(empresa: Row, sitio: Sitio) -> tuple[str | None, int]:
    pages = tuple((url_publicada(url), html) for url, html in sitio.paginas)
    documents = tuple((url, parse_page(html)) for url, html in pages)
    perfil_web = analyze_company_html("", empresa["nombre"], documentos=documents)
    resultado = analizar_empresa(
        "", empresa["dominio"], all(url.startswith("https:") for url, _ in pages),
        documentos=documents,
    )
    keywords = perfil_web.technologies + perfil_web.services
    perfil = None
    if not perfil_web.has_openings or perfil_web.job_profile:
        perfil = route_company_to_cv(
            empresa["descripcion_aticma"] or "",
            empresa["nombre"],
            scraped_keywords=keywords,
            scraped_job_profile=perfil_web.job_profile,
            perfil_por_defecto=None,
        )
    evidencia = scoring_to_dict(resultado)
    evidencia["perfil_cv"] = perfil
    evidencia["perfiles_vacantes"] = perfil_web.job_profiles
    evidencia["paginas"] = [url for url, _ in pages]
    update_empresa_scraped_data(
        empresa["id"],
        keywords_scraped=json.dumps(keywords, ensure_ascii=False),
        descripcion_scraped=perfil_web.description[:500],
        tiene_vacantes=perfil_web.has_openings,
        perfil_cv=perfil,
        score=resultado.score_total,
        evidencia=evidencia,
        contactos=[(item.valor, item.tipo, item.prioridad) for item in resultado.contactos],
    )
    return perfil, resultado.score_total


async def fase_import(
    file_path: str | None = None,
    estado: EstadoBot | None = None,
    *,
    records: Iterable[object] | None = None,
) -> dict[str, int]:
    if estado is not None:
        estado.fase_actual = "ATICMA: Importando directorio…"
    return await asyncio.to_thread(import_aticma_to_db, file_path, records=records)


async def fase_scrape(
    concurrencia: int = 2,
    estado: EstadoBot | None = None,
    *,
    force: bool = False,
) -> dict[str, int]:
    """Actualiza sitios por lotes acotados; conserva la evidencia ante un fallo."""
    if concurrencia < 1:
        raise ValueError("La concurrencia debe ser positiva.")
    stats: Counter[str] = Counter({"ok": 0, "inaccesible": 0, "bloqueado": 0, "invalido": 0})
    if estado is not None:
        estado.fase_actual = "ATICMA: Consultando sitios de empresas…"
        estado.scraping_total = estado.scraping_procesados = 0

    async def scrape_one(empresa: Row) -> str:
        domain = empresa["dominio"]
        if estado is not None:
            estado.upsert_scraping_row(domain, 0, "–", "Scrapeando")

        sitio = await obtener_sitio(domain, inicio=empresa["origen_url"])
        status = sitio.estado
        if status != "ok":
            await asyncio.to_thread(registrar_fallo_scrape, domain, status)
            logger.info("ATICMA: sitio %s, estado %s; se conserva la ficha del directorio.", domain, status)
            if estado is not None:
                estado.upsert_scraping_row(domain, 0, "–", status.capitalize())
            return status

        perfil, score = await asyncio.to_thread(_guardar_enriquecimiento, empresa, sitio)
        if estado is not None:
            estado.upsert_scraping_row(domain, score, perfil or "Revisar", "OK")
        return status

    after_id = 0
    while batch := await asyncio.to_thread(
        get_empresas_aticma_pendientes, concurrencia, after_id=after_id, force=force,
    ):
        after_id = batch[-1]["id"]
        if estado is not None:
            estado.scraping_total += len(batch)
        tasks: list[asyncio.Task[str]] = []
        async with asyncio.TaskGroup() as group:
            for empresa in batch:
                tasks.append(group.create_task(scrape_one(empresa)))
        batch_stats = Counter(task.result() for task in tasks)
        stats.update(batch_stats)
        if estado is not None:
            estado.scraping_procesados += len(tasks)
            estado.scraping_exitosos += batch_stats["ok"]

    logger.info("ATICMA: consultas web %s.", dict(stats))
    return dict(stats)


async def pipeline_aticma(args: Namespace, estado: EstadoBot) -> dict:
    """Ingiere el directorio o trabaja sobre una empresa ya identificada."""
    etapas: dict = {}
    if args.empresa is None:
        etapas["importacion"] = await fase_import(args.aticma_file, estado, records=args.aticma_records)
        etapas["scraping"] = await fase_scrape(
            args.concurrencia, estado, force=args.forzar_rescraping,
        )

    estado.fase_actual = "ATICMA: Revisando postulaciones por correo…"
    resultado = await procesar_envios_pendientes(
        min_score=args.min_score,
        limite_empresas=args.limite,
        dry_run=args.dry_run,
        fuente="aticma",
        empresa_id=args.empresa,
        enviar=args.enviar and not args.dry_run,
        confirmacion=args.confirmar,
    )
    estado.mail_preparadas = resultado["preparadas"]
    estado.mail_enviadas = resultado["aceptadas"]
    estado.mail_errores = resultado["errores"]
    estado.mail_inciertas = resultado["inciertas"]
    estado.fase_actual = "ATICMA: Revisión de postulaciones finalizada"
    return {**etapas, **resultado}
