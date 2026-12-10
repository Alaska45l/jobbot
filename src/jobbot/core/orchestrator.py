"""Coordina los modos CLI y los trabajadores locales de JobBot."""
from __future__ import annotations

import argparse
import asyncio
import logging
import random
import signal
from collections import deque
from collections.abc import Awaitable, Callable
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock as ThreadLock
from typing import TypeAlias

from dotenv import load_dotenv
load_dotenv()

from rich.console import Console
from rich.live import Live

from jobbot.db import manager as db
from jobbot.outreach.mailer import procesar_envios_pendientes
from jobbot.scraper.engine import procesar_dominio
from jobbot.tui.dashboard import BotState, bot_state_from_phase, generate_dashboard
from jobbot.utils.domain import extract_domain, normalize_http_url, url_publicada

logger = logging.getLogger("jobbot.core")

QUEUE_MAXSIZE = 50
DORK_ZONA_DEFAULT = "Mar del Plata"
_SEARCH_INTERVAL_S = 4.0
_AUTO_INTERVAL_S = 1800.0

PORTALES_EXCLUIDOS: frozenset[str] = frozenset({
    "bumeran.com.ar", "zonajobs.com.ar", "computrabajo.com.ar",
    "indeed.com", "indeed.com.ar", "linkedin.com", "reempleos.com.ar",
    "arg.trabajando.com", "empleos.clarin.com", "jobbol.com",
    "aptitud.com.ar", "gruporia.com", "randstad.com.ar",
    "adecco.com.ar", "manpower.com.ar", "infojobs.net",
    "ziprecruiter.com", "glassdoor.com", "monster.com",
    "facebook.com", "instagram.com", "twitter.com", "x.com",
    "youtube.com", "google.com", "google.com.ar", "wikipedia.org",
    "mercadolibre.com.ar", "mercadopago.com", "tiktok.com",
    "whatsapp.com", "paginas-amarillas.com.ar", "ar.computrabajo.com",
    "jobted.com.ar", "jobted.com", "paginasamarillas.com.ar",
    "infoisinfo-ar.com", "infoisinfo.com.ar", "adecco.com", "inta.gob.ar",
    "conicet.gov.ar", "uba.ar", "unlp.edu.ar",
    "buscojobs.com", "buscojobs.com.ar", "bacap.com.ar",
    "revistacentral.com.ar", "domain.com", "example.com", "abc.xyz",
    "edu.ar", "mdp.edu.ar", "ufasta.edu.ar", "caece.edu.ar", "atlantida.edu.ar",
})

RUBROS_DEFAULT: list[str] = [
    "software house", "soporte técnico pc", "clínica", "centro médico",
    "estudio contable", "QA testing", "servicios informáticos",
    "laboratorio médico", "desarrollo sistemas",
]

MAX_SCRAPING_ROWS:    int   = 18
MAX_ACTIVOS_ROWS:     int   = 6
MAX_LOG_LINES:        int   = 14
DASHBOARD_REFRESH_S:  float = 0.25
_CYCLE_TIMEOUT_S:     float = 86_400.0
_BACKOFF_BASE_S:      float = 60.0
_BACKOFF_CAP_S:       float = 3_600.0
_MAX_CONSECUTIVE_FAILURES: int = 8

# ─────────────────────────────────────────────────────────────────────────────
# Logging → TUI buffer
# ─────────────────────────────────────────────────────────────────────────────

class _TUILogHandler(logging.Handler):
    def __init__(self, estado: EstadoBot) -> None:
        super().__init__()
        self._estado = estado

    def emit(self, record: logging.LogRecord) -> None:
        try:
            line = self.format(record)
        except Exception:
            line = record.getMessage()
        with self._estado._lock:
            self._estado.log_buffer.append(line)


@contextmanager
def _capturar_logs(estado: EstadoBot):
    root = logging.getLogger()
    handlers = list(root.handlers)
    level = root.level
    handler = _TUILogHandler(estado)
    handler.setFormatter(logging.Formatter(
        fmt="%(asctime)s %(levelname).1s [%(name)s] %(message)s",
        datefmt="%H:%M:%S",
    ))
    for anterior in handlers:
        root.removeHandler(anterior)
    root.setLevel(logging.INFO)
    root.addHandler(handler)
    try:
        yield
    finally:
        root.removeHandler(handler)
        handler.close()
        root.setLevel(level)
        for anterior in handlers:
            root.addHandler(anterior)


# ─────────────────────────────────────────────────────────────────────────────
# Estado compartido (TUI)
# ─────────────────────────────────────────────────────────────────────────────

ScrapingRow: TypeAlias = dict
_ESTADOS_ACTIVOS: frozenset[str] = frozenset({"Scrapeando", "Semilla"})


@dataclass
class EstadoBot:
    fase_actual: str      = "Iniciando…"
    inicio:      datetime = field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    scraping_total:      int = 0
    scraping_procesados: int = 0
    scraping_exitosos: int = 0
    scraping_activos:    deque = field(
        default_factory=lambda: deque(maxlen=MAX_ACTIVOS_ROWS)
    )
    scraping_terminados: deque = field(
        default_factory=lambda: deque(maxlen=MAX_SCRAPING_ROWS - MAX_ACTIVOS_ROWS)
    )
    mail_procesadas: int = 0
    mail_enviadas:   int = 0
    mail_preparadas: int = 0
    mail_inciertas:  int = 0
    mail_errores:    int = 0
    mail_omitidas:   int = 0
    wa_preparados: int = 0
    wa_fail:     int = 0
    target:      str = "—"
    log_buffer: deque = field(
        default_factory=lambda: deque(maxlen=MAX_LOG_LINES)
    )
    _lock: ThreadLock = field(default_factory=ThreadLock)

    def upsert_scraping_row(
        self, dominio: str, score: int, perfil_cv: str, estado: str
    ) -> None:
        row: ScrapingRow = {
            "dominio": dominio, "score": score,
            "perfil_cv": perfil_cv, "estado": estado,
        }
        es_activo = estado in _ESTADOS_ACTIVOS
        with self._lock:
            if es_activo:
                for r in self.scraping_activos:
                    if r["dominio"] == dominio:
                        r.update(row)
                        return
                self.scraping_activos.append(row)
            else:
                activos_filtrados = [
                    r for r in self.scraping_activos if r["dominio"] != dominio
                ]
                self.scraping_activos.clear()
                self.scraping_activos.extend(activos_filtrados)
                for r in self.scraping_terminados:
                    if r["dominio"] == dominio:
                        r.update(row)
                        return
                self.scraping_terminados.appendleft(row)

    def reset_cycle_metrics(self) -> None:
        with self._lock:
            self.scraping_total      = 0
            self.scraping_procesados = 0
            self.scraping_exitosos   = 0
            self.scraping_activos.clear()
            self.scraping_terminados.clear()
            self.mail_procesadas = 0
            self.mail_enviadas   = 0
            self.mail_preparadas = 0
            self.mail_inciertas  = 0
            self.mail_errores    = 0
            self.mail_omitidas   = 0
            self.wa_preparados   = 0
            self.wa_fail         = 0
            self.target          = "—"

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "fase_actual":         self.fase_actual,
                "elapsed":             self.elapsed(),
                "scraping_total":      self.scraping_total,
                "scraping_procesados": self.scraping_procesados,
                "scraping_exitosos":   self.scraping_exitosos,
                "activos":             list(self.scraping_activos),
                "terminados":          list(self.scraping_terminados),
                "mail_procesadas":     self.mail_procesadas,
                "mail_enviadas":       self.mail_enviadas,
                "mail_preparadas":     self.mail_preparadas,
                "mail_inciertas":      self.mail_inciertas,
                "mail_errores":        self.mail_errores,
                "mail_omitidas":       self.mail_omitidas,
                "wa_preparados":       self.wa_preparados,
                "wa_fail":             self.wa_fail,
                "target":              self.target,
                "log_lines":           list(self.log_buffer),
            }

    def elapsed(self) -> str:
        delta  = datetime.now(timezone.utc) - self.inicio
        h, rem = divmod(int(delta.total_seconds()), 3600)
        m, s   = divmod(rem, 60)
        return f"{h:02d}:{m:02d}:{s:02d}"


def cargar_rubros(ruta_archivo: str | None = None) -> list[str]:
    if ruta_archivo is None and not Path("rubros.txt").exists():
        return RUBROS_DEFAULT[:]
    ruta = Path(ruta_archivo or "rubros.txt")
    rubros = [
        line for raw in ruta.read_text(encoding="utf-8").splitlines()
        if (line := raw.strip()) and not line.startswith("#")
    ]
    return list(dict.fromkeys(rubros))


def _construir_query_dork(rubro: str, zona: str = "") -> str:
    parts: list[str] = []
    if zona.strip():
        parts.append(f'"{zona.strip()}"')
    parts.append(f'"{rubro}"')
    parts.append('(contacto OR rrhh OR empleos OR "trabaja con nosotros" OR cv)')
    return " ".join(parts)


def _extraer_dominio_limpio(url: str) -> str | None:
    return extract_domain(url) or None


def _es_portal_excluido(dominio: str) -> bool:
    return any(dominio == p or dominio.endswith("." + p) for p in PORTALES_EXCLUIDOS)


def _ddgs_text_sync(query: str, max_results: int) -> list[dict]:
    from ddgs import DDGS

    return DDGS(timeout=8).text(
        query, backend="duckduckgo", region="ar-es", max_results=max_results,
    )


def _error_temporal_busqueda(error: Exception) -> bool:
    text = str(error).lower()
    return any(signal in text for signal in ("429", "rate limit", "timeout", "timed out", "503", "202"))


async def _ddgs_con_retry(query: str, max_results: int) -> list[dict]:
    from ddgs.exceptions import DDGSException

    for intento in range(2):
        try:
            return await asyncio.to_thread(_ddgs_text_sync, query, max_results)
        except DDGSException as exc:
            if str(exc) == "No results found.":
                return []
            if intento == 1 or not _error_temporal_busqueda(exc):
                raise
            logger.warning("Buscador temporalmente indisponible. Reintento en 30 segundos.")
            await asyncio.sleep(30)
    return []


async def _productor_dork(
    rubros: list[str],
    limite_dork: int,
    estado: EstadoBot,
    publicar: Callable[[str], Awaitable[None]] | None = None,
) -> None:
    from ddgs.exceptions import DDGSException

    vistos: set[str] = set()
    consultas_exitosas = 0
    ultima_falla = None
    for indice, rubro in enumerate(rubros, 1):
        estado.fase_actual = f"Dorking [{indice}/{len(rubros)}] {DORK_ZONA_DEFAULT}: {rubro}…"
        estado.target = rubro
        query = _construir_query_dork(rubro, zona=DORK_ZONA_DEFAULT)
        try:
            resultados = await _ddgs_con_retry(query, limite_dork)
        except DDGSException as exc:
            logger.warning("Falló la búsqueda | consulta=%d/%d | error=%s", indice, len(rubros), type(exc).__name__)
            ultima_falla = exc
            if _error_temporal_busqueda(exc):
                break
            continue
        consultas_exitosas += 1
        for resultado in resultados:
            url = normalize_http_url(resultado.get("href", ""))
            dominio = _extraer_dominio_limpio(url)
            if not dominio or dominio in vistos or _es_portal_excluido(dominio):
                continue
            vistos.add(dominio)
            titulo = str(resultado.get("title") or dominio).split(" - ", 1)[0].strip()[:100]
            await asyncio.to_thread(
                db.upsert_empresa, nombre=titulo or dominio, dominio=dominio,
                rubro=rubro, es_seed=True, origen_url=url_publicada(url),
            )
            estado.scraping_total += 1
            estado.upsert_scraping_row(dominio, 0, "–", "Semilla")
            if publicar is not None:
                await publicar(dominio)
        if indice != len(rubros):
            await asyncio.sleep(_SEARCH_INTERVAL_S)
    if not consultas_exitosas and ultima_falla is not None:
        raise RuntimeError("El buscador no pudo completar ninguna consulta") from ultima_falla


async def _ejecutar_scraping(
    estado: EstadoBot,
    concurrencia: int,
    forzar: bool,
    productor: Callable[[Callable[[str], Awaitable[None]]], Awaitable[None]],
) -> None:
    """Usa una cola acotada y un grupo que responde ante fallos de cualquier tarea."""
    if concurrencia < 1:
        raise ValueError("La concurrencia debe ser positiva")
    cola: asyncio.Queue[str | None] = asyncio.Queue(maxsize=QUEUE_MAXSIZE)

    async def producir() -> None:
        await productor(cola.put)
        for _ in range(concurrencia):
            await cola.put(None)

    async def consumir() -> None:
        while True:
            dominio = await cola.get()
            try:
                if dominio is None:
                    return
                estado.target = dominio
                estado.upsert_scraping_row(dominio, 0, "–", "Scrapeando")
                resultado = await procesar_dominio(dominio, forzar_rescraping=forzar)
                if resultado is None:
                    estado.upsert_scraping_row(dominio, 0, "–", "Omitido")
                else:
                    estado.upsert_scraping_row(dominio, resultado.score_total, resultado.perfil_cv or "–", "OK")
                    estado.scraping_exitosos += 1
                estado.scraping_procesados += 1
            finally:
                cola.task_done()

    async with asyncio.TaskGroup() as grupo:
        grupo.create_task(producir(), name="productor")
        for index in range(concurrencia):
            grupo.create_task(consumir(), name=f"rastreador-{index + 1}")
    estado.target = "—"


async def pipeline_dork_scrape(args: argparse.Namespace, estado: EstadoBot) -> None:
    rubros = await asyncio.to_thread(cargar_rubros, getattr(args, "rubros_file", None))

    async def producir(publicar: Callable[[str], Awaitable[None]]) -> None:
        await _productor_dork(rubros, args.limite_dork, estado, publicar)

    await _ejecutar_scraping(estado, args.concurrencia, args.forzar_rescraping, producir)
    estado.fase_actual = (
        f"Descubrimiento y rastreo completos — {estado.scraping_procesados} dominios, "
        f"{estado.scraping_exitosos} analizados"
    )


async def pipeline_dork(args: argparse.Namespace, estado: EstadoBot) -> None:
    rubros = await asyncio.to_thread(cargar_rubros, getattr(args, "rubros_file", None))
    await _productor_dork(rubros, args.limite_dork, estado)
    estado.target = "—"
    estado.fase_actual = f"Descubrimiento completo — {estado.scraping_total} dominios en SQLite"


async def pipeline_scrape(args: argparse.Namespace, estado: EstadoBot, *, limite: int = 5000) -> None:
    estado.fase_actual = "Leyendo empresas de SQLite…"
    empresas = await asyncio.to_thread(db.get_dominios_para_scrape, limite, forzar=args.forzar_rescraping)
    dominios = [str(empresa["dominio"]) for empresa in empresas]
    estado.scraping_total = len(dominios)
    estado.fase_actual = f"Rastreando {len(dominios)} sitios…"
    if not dominios:
        estado.fase_actual = "Sin dominios para rastrear. Ejecutá --dork primero."
        return

    async def producir(publicar: Callable[[str], Awaitable[None]]) -> None:
        for dominio in dominios:
            await publicar(dominio)

    await _ejecutar_scraping(estado, args.concurrencia, args.forzar_rescraping, producir)
    estado.fase_actual = f"Rastreo completo — {estado.scraping_procesados} de {len(dominios)} dominios"


async def pipeline_mail(args: argparse.Namespace, estado: EstadoBot) -> dict:
    estado.fase_actual = "Revisando postulaciones por correo…"
    metricas = await procesar_envios_pendientes(
        min_score=args.min_score,
        limite_empresas=args.limite,
        dry_run=args.dry_run,
        empresa_id=getattr(args, "empresa", None),
        enviar=getattr(args, "enviar", False),
        confirmacion=getattr(args, "confirmar", None),
    )
    estado.mail_procesadas = metricas["procesadas"]
    estado.mail_preparadas = metricas["preparadas"]
    estado.mail_enviadas = metricas["aceptadas"]
    estado.mail_inciertas = metricas["inciertas"]
    estado.mail_errores = metricas["errores"]
    estado.mail_omitidas = metricas["omitidas"]
    estado.target = "—"
    estado.fase_actual = "Revisión de correo completa"
    return dict(metricas)


async def pipeline_wa(args: argparse.Namespace, estado: EstadoBot) -> dict:
    from jobbot.outreach.wa_sender import procesar_envios_wa

    estado.fase_actual = "Preparando enlaces para revisión en WhatsApp…"
    metricas = await procesar_envios_wa(
        limite=args.limite, dry_run=args.dry_run, empresa_id=getattr(args, "empresa", None),
    )
    estado.wa_preparados = metricas["preparados"]
    estado.wa_fail = metricas["errores"]
    estado.target = "—"
    estado.fase_actual = "Revisión de WhatsApp completa"
    return metricas


async def pipeline_auto(args: argparse.Namespace, estado: EstadoBot) -> None:
    if getattr(args, "dry_run", False):
        await pipeline_dork_scrape(args, estado)
        return

    logger_fn = logging.getLogger("jobbot.main")
    logger_fn.info("Seguimiento de empresas iniciado")

    ciclo                = 1
    consecutive_failures = 0

    while True:
        estado.reset_cycle_metrics()
        estado.fase_actual = f"Iniciando Ciclo #{ciclo}…"
        with estado._lock:
            estado.target = f"Ciclo {ciclo}"

        ciclo_ok = False
        try:
            async with asyncio.timeout(_CYCLE_TIMEOUT_S):
                await pipeline_scrape(args, estado, limite=QUEUE_MAXSIZE)
                await pipeline_dork_scrape(args, estado)

            ciclo_ok             = True
            consecutive_failures = 0
            logger_fn.info("Ciclo %d completado.", ciclo)

        except asyncio.CancelledError:
            logger_fn.info(
                "Señal de apagado recibida durante ciclo %d.", ciclo
            )
            raise

        except TimeoutError:
            consecutive_failures += 1
            logger_fn.error(
                "Ciclo %d timeout (%.0f h) | fallo #%d.",
                ciclo, _CYCLE_TIMEOUT_S / 3_600, consecutive_failures,
                exc_info=True,
            )
            estado.fase_actual = (
                f"Ciclo #{ciclo} → TIMEOUT. Backoff #{consecutive_failures}…"
            )

        except Exception as exc:
            consecutive_failures += 1
            logger_fn.error(
                "Error en ciclo %d | %s: %s | fallo #%d",
                ciclo, type(exc).__name__, str(exc)[:200], consecutive_failures,
                exc_info=True,
            )
            estado.fase_actual = (
                f"Error en Ciclo #{ciclo} ({type(exc).__name__}). "
                f"Backoff #{consecutive_failures}…"
            )

        if consecutive_failures >= _MAX_CONSECUTIVE_FAILURES:
            msg = (
                f"Daemon abortado: {consecutive_failures} fallos consecutivos. "
                "Revisá los logs."
            )
            logger_fn.critical(msg)
            estado.fase_actual = f"⛔ DAEMON ABORTADO — {consecutive_failures} fallos"
            raise RuntimeError(msg)

        if ciclo_ok:
            pausa_s = _AUTO_INTERVAL_S
            estado.fase_actual = (
                f"Ciclo #{ciclo} completo. "
                f"Durmiendo {pausa_s / 60:.1f} min…"
            )
            logger_fn.info(
                "Ciclo %d completo. Pausa entre ciclos %.1f min.",
                ciclo, pausa_s / 60,
            )
            try:
                await asyncio.sleep(pausa_s)
            except asyncio.CancelledError:
                logger_fn.info("Interrumpido durante pausa. Apagando daemon…")
                raise
        else:
            deterministic = _BACKOFF_BASE_S * (2 ** (consecutive_failures - 1))
            jitter        = random.uniform(0, _BACKOFF_BASE_S)
            backoff_s     = min(deterministic + jitter, _BACKOFF_CAP_S)
            logger_fn.warning(
                "Backoff #%d: %.0f s antes de reintentar ciclo %d.",
                consecutive_failures, backoff_s, ciclo + 1,
            )
            estado.fase_actual = (
                f"Backoff #{consecutive_failures}: "
                f"{backoff_s:.0f}s antes de reintentar…"
            )
            try:
                await asyncio.sleep(backoff_s)
            except asyncio.CancelledError:
                logger_fn.info("Interrumpido durante backoff. Apagando daemon…")
                raise

        ciclo += 1


# ─────────────────────────────────────────────────────────────────────────────
# Async entry point
# ─────────────────────────────────────────────────────────────────────────────

async def _ejecutar_modo(args: argparse.Namespace, estado: EstadoBot) -> dict | None:
    if args.dork:
        await pipeline_dork(args, estado)
    elif args.scrape:
        await pipeline_scrape(args, estado)
    elif args.dork_scrape:
        await pipeline_dork_scrape(args, estado)
    elif args.mail:
        return await pipeline_mail(args, estado)
    elif args.wa:
        return await pipeline_wa(args, estado)
    elif args.aticma:
        from jobbot.aticma.pipeline import pipeline_aticma

        return await pipeline_aticma(args, estado)
    elif args.auto:
        await pipeline_auto(args, estado)
    return None


async def _async_main(args: argparse.Namespace) -> dict | None:
    from jobbot.tui.dashboard import metrics_from_estado, outreach_report

    estado = EstadoBot()
    console = Console()
    loop = asyncio.get_running_loop()
    main_task = asyncio.current_task()
    installed_signals: list[signal.Signals] = []

    if main_task is not None:
        for signum in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(signum, main_task.cancel)
            except (NotImplementedError, RuntimeError):
                continue
            installed_signals.append(signum)

    def dashboard(tick: int):
        snap = estado.snapshot()
        return generate_dashboard(
            state=bot_state_from_phase(snap["fase_actual"]),
            metrics=metrics_from_estado(snap),
            logs=snap["log_lines"],
            elapsed=snap["elapsed"],
            phase=snap["fase_actual"].upper(),
            tick=tick,
            terminal_width=console.width,
        )

    async def refrescar(live: Live) -> None:
        tick = 0
        while True:
            live.update(dashboard(tick), refresh=True)
            tick += 1
            await asyncio.sleep(DASHBOARD_REFRESH_S)

    try:
        if getattr(args, "sin_tui", False) or not console.is_terminal:
            await asyncio.to_thread(db.init_db)
            resultado = await _ejecutar_modo(args, estado)
            if resultado is None:
                console.print(estado.fase_actual, markup=False)
        else:
            inicio = generate_dashboard(
                state=BotState.IDLE, metrics={}, logs=[], elapsed="00:00:00",
                phase="INICIANDO…", tick=0,
            )
            with _capturar_logs(estado), Live(
                inicio, console=console, auto_refresh=False, redirect_stderr=False,
            ) as live:
                refresh_task = asyncio.create_task(refrescar(live), name="refrescar-tui")
                try:
                    await asyncio.to_thread(db.init_db)
                    resultado = await _ejecutar_modo(args, estado)
                finally:
                    refresh_task.cancel()
                    await asyncio.gather(refresh_task, return_exceptions=True)
                    live.update(dashboard(0))
        if resultado is not None:
            console.print(outreach_report(resultado, mode="aticma" if args.aticma else "mail"))
        return resultado
    finally:
        for signum in installed_signals:
            loop.remove_signal_handler(signum)
