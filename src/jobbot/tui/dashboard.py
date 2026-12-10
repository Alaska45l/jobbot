"""
jobbot_tui.py — JobBot TUI Presentation Layer
Teenage Engineering / Dieter Rams aesthetic: Minimalist Retro-Futurism.
"Less, but better."

Python: 3.11+
Dependencias: rich, shutil (stdlib)
"""
from __future__ import annotations

import shutil
import time
from enum import Enum, auto

from rich import box
from rich.console import Group
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.style import Style
from rich.table import Table
from rich.text import Text

# ─────────────────────────────────────────────────────────────────────────────
# TE PALETTE — "Machined aluminium + one accent at a time"
# ─────────────────────────────────────────────────────────────────────────────

class P:
    """Teenage Engineering × Dieter Rams color tokens."""
    CHROME   = "#D4D4D8"
    MATTE    = "#A1A1AA"
    CHASSIS  = "#3F3F46"
    VOID     = "#18181B"

    ORANGE   = "#FF6B35"
    YELLOW   = "#FFCC00"
    BLUE     = "#007AFF"
    RED      = "#FF3B30"

    s_chrome  = Style(color=CHROME)
    s_matte   = Style(color=MATTE)
    s_chassis = Style(color=CHASSIS)
    s_orange  = Style(color=ORANGE, bold=True)
    s_yellow  = Style(color=YELLOW)
    s_blue    = Style(color=BLUE,   bold=True)
    s_red     = Style(color=RED,    bold=True)
    s_dim     = Style(color=CHASSIS, italic=True)


# ─────────────────────────────────────────────────────────────────────────────
# BOT STATES
# ─────────────────────────────────────────────────────────────────────────────

class BotState(Enum):
    IDLE      = auto()
    DORKING   = auto()
    SCRAPING  = auto()
    MAILING   = auto()
    WA        = auto()
    SUCCESS   = auto()


# ─────────────────────────────────────────────────────────────────────────────
# JOB MASCOT — 8-bit LCD pet
# ─────────────────────────────────────────────────────────────────────────────

class JobMascot:

    CAT_BODY  = P.s_chrome
    EYE_SLEEP = P.s_chassis
    EYE_ALERT = P.s_orange
    EYE_HAPPY = P.s_blue
    EYE_WARN  = P.s_yellow
    EYE_ERR   = P.s_red

    def _draw_sleep(self) -> Text:
        return Text.assemble(
            ("              ████          ████    \n", self.CAT_BODY),
            ("              ██  ██      ██  ██    \n", self.CAT_BODY),
            ("              ██    ██████    ██    \n", self.CAT_BODY),
            ("      ████  ██                  ██  \n", self.CAT_BODY),
            ("    ██  ██  ██    ", self.CAT_BODY),
            ("──", self.EYE_SLEEP), ("      ", self.CAT_BODY), ("──", self.EYE_SLEEP),
            ("    ██  \n", self.CAT_BODY),
            ("    ██  ██  ██                  ██  \n", self.CAT_BODY),
            ("    ██    ██  ██              ██    \n", self.CAT_BODY),
            ("      ██    ██████          ██      \n", self.CAT_BODY),
            ("        ██                  ██      \n", self.CAT_BODY),
            ("        ██████████████████████      \n", self.CAT_BODY),
            ("                                    \n", self.CAT_BODY),
            ("                                    ", self.CAT_BODY),
        )

    def _draw_alert(self) -> Text:
        return Text.assemble(
            ("              ████          ████    \n", self.CAT_BODY),
            ("              ██  ██      ██  ██    \n", self.CAT_BODY),
            ("              ██    ██████    ██    \n", self.CAT_BODY),
            ("      ████  ██                  ██  \n", self.CAT_BODY),
            ("    ██  ██  ██    ", self.CAT_BODY),
            ("██", self.EYE_ALERT), ("      ", self.CAT_BODY), ("██", self.EYE_ALERT),
            ("    ██  \n", self.CAT_BODY),
            ("    ██  ██  ██                  ██  \n", self.CAT_BODY),
            ("    ██    ██  ██              ██    \n", self.CAT_BODY),
            ("      ██    ██████          ██      \n", self.CAT_BODY),
            ("        ██                  ██      \n", self.CAT_BODY),
            ("          ██                ██      \n", self.CAT_BODY),
            ("          ██  ██  ████  ██  ██      \n", self.CAT_BODY),
            ("                                      ", self.CAT_BODY),
        )

    def _draw_warn(self) -> Text:
        return Text.assemble(
            ("              ████          ████    \n", self.CAT_BODY),
            ("              ██  ██      ██  ██    \n", self.CAT_BODY),
            ("              ██    ██████    ██    \n", self.CAT_BODY),
            ("      ████  ██                  ██  \n", self.CAT_BODY),
            ("    ██  ██  ██    ", self.CAT_BODY),
            ("▀▀", self.EYE_WARN), ("      ", self.CAT_BODY), ("▀▀", self.EYE_WARN),
            ("    ██  \n", self.CAT_BODY),
            ("    ██  ██  ██                  ██  \n", self.CAT_BODY),
            ("    ██    ██  ██              ██    \n", self.CAT_BODY),
            ("      ██    ██████          ██      \n", self.CAT_BODY),
            ("        ██                  ██      \n", self.CAT_BODY),
            ("          ██                ██      \n", self.CAT_BODY),
            ("          ██  ██  ████  ██  ██      \n", self.CAT_BODY),
            ("                                      ", self.CAT_BODY),
        )

    def _draw_happy(self) -> Text:
        return Text.assemble(
            ("              ████          ████    \n", self.CAT_BODY),
            ("              ██  ██      ██  ██    \n", self.CAT_BODY),
            ("              ██    ██████    ██    \n", self.CAT_BODY),
            ("      ████  ██                  ██  \n", self.CAT_BODY),
            ("    ██  ██  ██    ", self.CAT_BODY),
            ("^^", self.EYE_HAPPY), ("      ", self.CAT_BODY), ("^^", self.EYE_HAPPY),
            ("    ██  \n", self.CAT_BODY),
            ("    ██  ██  ██                  ██  \n", self.CAT_BODY),
            ("    ██    ██  ██              ██    \n", self.CAT_BODY),
            ("      ██    ██████          ██      \n", self.CAT_BODY),
            ("        ██                  ██      \n", self.CAT_BODY),
            ("          ██                ██      \n", self.CAT_BODY),
            ("          ██  ██  ████  ██  ██      \n", self.CAT_BODY),
            ("                                      ", self.CAT_BODY),
        )

    def _draw_alert_blink(self) -> Text:
        return Text.assemble(
            ("              ████          ████    \n", self.CAT_BODY),
            ("              ██  ██      ██  ██    \n", self.CAT_BODY),
            ("              ██    ██████    ██    \n", self.CAT_BODY),
            ("      ████  ██                  ██  \n", self.CAT_BODY),
            ("    ██  ██  ██    ", self.CAT_BODY),
            ("──", self.EYE_ALERT), ("      ", self.CAT_BODY), ("──", self.EYE_ALERT),
            ("    ██  \n", self.CAT_BODY),
            ("    ██  ██  ██                  ██  \n", self.CAT_BODY),
            ("    ██    ██  ██              ██    \n", self.CAT_BODY),
            ("      ██    ██████          ██      \n", self.CAT_BODY),
            ("        ██                  ██      \n", self.CAT_BODY),
            ("          ██                ██      \n", self.CAT_BODY),
            ("          ██  ██  ████  ██  ██      \n", self.CAT_BODY),
            ("                                      ", self.CAT_BODY),
        )

    def get_frame(self, state: BotState, tick: int = 0) -> Text:
        match state:
            case BotState.IDLE:
                return self._draw_sleep()
            case BotState.DORKING | BotState.SCRAPING:
                return self._draw_alert_blink() if (tick % 15 == 14) else self._draw_alert()
            case BotState.MAILING | BotState.WA:
                return self._draw_warn()
            case BotState.SUCCESS:
                return self._draw_happy()
            case _:
                return self._draw_sleep()

    def get_status_line(self, state: BotState) -> Text:
        labels = {
            BotState.IDLE:     ("■ STANDBY",      P.s_chassis),
            BotState.DORKING:  ("▶ OSINT / DORK", P.s_orange),
            BotState.SCRAPING: ("▶ SCRAPING",      P.s_orange),
            BotState.MAILING:  ("▷ SMTP REVIEW",   P.s_yellow),
            BotState.WA:       ("▷ WA REVIEW",    P.s_yellow),
            BotState.SUCCESS:  ("● COMPLETE",     P.s_blue),
        }
        label, style = labels.get(state, ("■ STANDBY", P.s_chassis))
        t = Text(justify="center")
        t.append(f"  {label}  ", style=style)
        return t


# ─────────────────────────────────────────────────────────────────────────────
# DASHBOARD
# ─────────────────────────────────────────────────────────────────────────────

_mascot = JobMascot()


def _display(value: object) -> str:
    return "".join(char for char in str(value) if char.isprintable())


def _header(elapsed: str, phase: str) -> Panel:
    row = Text(justify="left")
    row.append("  JOB-BOT // ORCHESTRATOR", style=Style(color=P.CHROME, bold=True))
    row.append("  ·  ", style=P.s_chassis)
    row.append(_display(phase), style=P.s_orange)

    clock = Text(f"  ⏱  {elapsed}  ", style=P.s_matte, justify="right")

    tbl = Table.grid(expand=True)
    tbl.add_column(ratio=3)
    tbl.add_column(ratio=1)
    tbl.add_row(row, clock)

    return Panel(tbl, box=box.SQUARE, border_style=P.CHASSIS, padding=(0, 0))


def _mascot_panel(state: BotState, tick: int) -> Panel:
    art    = _mascot.get_frame(state, tick)
    status = _mascot.get_status_line(state)
    body   = Text.assemble(art, "\n", status)

    return Panel(
        body,
        title=Text("  SYS // PET  ", style=P.s_matte),
        title_align="left",
        box=box.HEAVY,
        border_style=P.CHASSIS,
        padding=(0, 1),
    )

def _metric(label: str, value: str | int, style: Style = P.s_chrome) -> tuple:
    return (
        Text(f"  {label}", style=P.s_matte),
        Text(str(value),   style=style),
    )


def _telemetry_panel(metrics: dict) -> Panel:
    tbl = Table(
        box=None,
        show_header=False,
        show_edge=False,
        expand=True,
        padding=(0, 2),
    )
    tbl.add_column("key",   style=P.s_matte,  ratio=3, no_wrap=True)
    tbl.add_column("value", style=P.s_chrome, ratio=2, justify="right")

    def section(name: str) -> None:
        tbl.add_row(
            Text(f" {name}", style=Style(color=P.CHASSIS, bold=True)),
            Text(""),
        )

    def row(label: str, val: str | int, style: Style = P.s_chrome) -> None:
        tbl.add_row(*_metric(label, val, style))

    def blank() -> None:
        tbl.add_row(Text(""), Text(""))

    section("[ HTTP_PIPELINE ]")
    row("SITES",         metrics.get("scraping_total", "—"))
    row("PROCESSED",     metrics.get("scraping_done",  "—"))
    row("ACTIVE",        metrics.get("scraping_active","—"), P.s_orange)
    row("ANALYZED",      metrics.get("scraping_ok",    "—"), P.s_blue)
    blank()

    section("[ APPLICATIONS ]")
    row("PREPARED",      metrics.get("mail_prepared", "—"))
    row("SMTP ACCEPTED", metrics.get("mail_accepted", metrics.get("mail_sent", "—")), P.s_blue)
    row("UNCERTAIN",     metrics.get("mail_uncertain", "—"), P.s_yellow)
    row("ERRORS",        metrics.get("mail_errors", "—"), P.s_red)
    row("WA DRAFTS",     metrics.get("wa_drafts", "—"))

    return Panel(
        tbl,
        title=Text("  TELEMETRY ARRAY  ", style=P.s_matte),
        title_align="left",
        box=box.HEAVY,
        border_style=P.CHASSIS,
        padding=(0, 0),
    )


def _syslog_panel(logs: list[str]) -> Panel:
    tape = Text(overflow="fold")
    for line in logs:
        line = _display(line)
        upper = line.upper()
        if "ERROR" in upper or "CRITICAL" in upper:
            tape.append(line + "\n", style=P.s_red)
        elif "WARNING" in upper or "WARN" in upper:
            tape.append(line + "\n", style=P.s_yellow)
        else:
            tape.append(line + "\n", style=P.s_dim)

    if not logs:
        tape = Text("  no events recorded.", style=P.s_dim)

    return Panel(
        tape,
        title=Text("  SYS // LOG  ", style=P.s_chassis),
        title_align="left",
        box=box.SQUARE,
        border_style=P.CHASSIS,
        padding=(0, 1),
    )


def generate_dashboard(
    state:      BotState,
    metrics:    dict,
    logs:       list[str],
    elapsed:    str = "00:00:00",
    phase:      str = "STANDBY",
    tick:       int = 0,
    terminal_width: int | None = None,
) -> Layout:
    """
    Pure function — toma estado, devuelve un Layout completamente renderizado.
    Llamar una vez por ciclo de refresh dentro del loop Live().

    Args:
        state:      BotState enum actual.
        metrics:    Dict plano de telemetría (ver claves en _telemetry_panel).
        logs:       Lista de strings de log recientes (el más nuevo al final).
        elapsed:    Tiempo transcurrido "HH:MM:SS".
        phase:      Descripción corta de la fase actual del pipeline.
        tick:       Entero monotónicamente creciente para animaciones.
        terminal_width: Ancho del destino Rich si está disponible.
    """
    root = Layout()

    root.split_column(
        Layout(name="header", size=3),
        Layout(name="body"),
        Layout(name="footer", size=6),
    )

    width = terminal_width or shutil.get_terminal_size(fallback=(80, 24)).columns
    if width >= 68:
        root["body"].split_row(Layout(name="mascot", minimum_size=42), Layout(name="telemetry"))
    else:
        root["body"].split_column(Layout(name="telemetry", size=14), Layout(name="mascot"))

    root["header"].update(_header(elapsed, phase))

    root["body"]["mascot"].update(_mascot_panel(state, tick))
    root["body"]["telemetry"].update(_telemetry_panel(metrics))
    root["footer"].update(_syslog_panel(logs[-14:]))

    return root


# ─────────────────────────────────────────────────────────────────────────────
# INTEGRATION SHIM
# ─────────────────────────────────────────────────────────────────────────────

def bot_state_from_phase(phase_str: str) -> BotState:
    p = phase_str.lower()
    if any(k in p for k in ("finalizad", "completad", "exitoso", "success")):
        return BotState.SUCCESS
    if any(k in p for k in ("whatsapp", "wa ", "mensaj")):
        return BotState.WA
    if any(k in p for k in ("smtp", "mail", "email", "correo", "dispatch", "postulacion")):
        return BotState.MAILING
    if any(k in p for k in ("dork", "duckg", "osint", "semilla")):
        return BotState.DORKING
    if any(k in p for k in ("scrape", "extray", "consultando sitios")):
        return BotState.SCRAPING
    return BotState.IDLE


def metrics_from_estado(snap: dict) -> dict:
    return {
        "scraping_total":   snap.get("scraping_total", "—"),
        "scraping_done":    snap.get("scraping_procesados", "—"),
        "scraping_active":  len(snap.get("activos", [])),
        "scraping_ok":      snap.get("scraping_exitosos", "—"),
        "mail_prepared":    snap.get("mail_preparadas", "—"),
        "mail_accepted":    snap.get("mail_enviadas", "—"),
        "mail_uncertain":   snap.get("mail_inciertas", "—"),
        "mail_errors":      snap.get("mail_errores", "—"),
        "wa_drafts":        snap.get("wa_preparados", "—"),
    }


def outreach_report(result: dict, *, mode: str = "mail") -> Group:
    """Renderiza candidatas y próximos pasos tras cerrar Rich Live."""
    items = []
    if stats := result.get("importacion"):
        items.append(Text(
            f"ATICMA · {stats['imported']} fichas procesadas, {stats['skipped']} omitidas, "
            f"{stats['contacts']} filas con correo válido y {stats['invalid_fields']} campos ignorados."
        ))
    if scraping := result.get("scraping"):
        labels = ("ok", "inaccesible", "bloqueado", "invalido")
        parts = " · ".join(f"{label} {scraping.get(label, 0)}" for label in labels)
        items.append(Text(f"Consultas web · {parts}"))

    if candidates := result.get("candidatas"):
        table = Table("ID", "Empresa", "Perfil", "Contacto", "Puntaje", title="Postulaciones para revisar")
        for candidate in candidates:
            table.add_row(
                Text(str(candidate["empresa_id"])),
                Text(_display(candidate["nombre"])),
                Text(_display(candidate["perfil"])),
                Text(_display(candidate["tipo"])),
                Text(_display(candidate.get("score", "—"))),
            )
        items.extend((table, Text(f"Prepará una postulación con jobbot --{mode} --empresa ID")))

    if review := result.get("revision"):
        items.extend((
            Text(f"Borrador para revisar en {_display(review['ruta'])}"),
            Text(
                f"Para enviar el borrador revisado, ejecutá jobbot --{mode} "
                f"--empresa {review['empresa_id']} --enviar --confirmar {review['token']}"
            ),
        ))
    if links := result.get("revisiones"):
        for link in links:
            items.append(Text(
                f"{link['empresa_id']} · {_display(link['nombre'])}\n{_display(link['url'])}"
            ))
        items.append(Text("Abrí el enlace en WhatsApp para revisar el mensaje antes de enviarlo."))

    if evidence := result.get("evidencia"):
        signals = evidence.get("evidencia", evidence)
        dimensions = {
            "calidad_contacto": "contacto",
            "localidad": "localidad",
            "actividad": "actividad",
            "oportunidad": "oportunidad",
            "compatibilidad": "compatibilidad",
        }
        scores = signals.get("dimensiones", {}) if isinstance(signals, dict) else {}
        parts = [
            f"{label} {scores[key]:+d}" for key, label in dimensions.items()
            if isinstance(scores, dict) and isinstance(scores.get(key), int)
        ]
        if parts:
            total = evidence.get("score_total", "—")
            items.append(Text(f"Evidencia · puntaje {_display(total)} · " + " · ".join(parts)))
        penalties = evidence.get("penalty_matches")
        if isinstance(penalties, dict):
            parts = [f"{_display(label)} {points:+d}" for label, points in penalties.items() if isinstance(points, int)]
            if parts:
                items.append(Text("Penalizaciones · " + " · ".join(parts)))
        sources = signals.get("fuentes") if isinstance(signals, dict) else None
        if isinstance(sources, list):
            for url in sources[:3]:
                if isinstance(url, str):
                    items.append(Text(f"Fuente · {_display(url)}"))

    labels = {
        "preparadas": "preparadas",
        "aceptadas": "aceptadas por SMTP",
        "omitidas": "omitidas",
        "inciertas": "con resultado incierto",
        "errores": "con error",
    }
    summary = ", ".join(f"{result[key]} {label}" for key, label in labels.items() if result.get(key))
    if summary:
        items.append(Text(summary))
    if detail := result.get("detalle"):
        items.append(Text(_display(detail)))
    if not any(result.get(key) for key in (*labels, "candidatas", "revision", "revisiones", "detalle")):
        items.append(Text("No se encontraron postulaciones con los filtros elegidos."))
    return Group(*items)


# ─────────────────────────────────────────────────────────────────────────────
# STANDALONE PREVIEW — python jobbot_tui.py
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import asyncio

    DEMO_LOGS = [
        "08:12:01 I [jobbot.dork] Dorking [1/4] | rubro=software house",
        "08:12:04 I [jobbot.dork] Semilla | techmdp.com.ar | software house",
        "08:12:07 I [jobbot.dork] Semilla | nextware.com.ar | software house",
        "08:12:11 W [jobbot.dork] DDGS rate limit | intento 1/3 | backoff=32s",
        "08:13:44 I [jobbot.scraper] OK | techmdp.com.ar | score=87 | apto=True",
        "08:13:51 I [jobbot.mailer] ✓ Enviado | empresa='TechMDP SRL' | envio_id=4",
        "08:14:02 E [jobbot.mailer] ✗ Fallo de envío | empresa='XYZ SRL'",
    ]

    DEMO_METRICS = {
        "scraping_total": 48, "scraping_done": 31, "scraping_active": 3, "scraping_ok": 19,
        "mail_prepared": 12, "mail_accepted": 7, "mail_uncertain": 1, "mail_errors": 1,
        "wa_drafts": 5,
    }

    STATES = [
        BotState.IDLE, BotState.DORKING, BotState.SCRAPING,
        BotState.MAILING, BotState.WA, BotState.SUCCESS,
    ]

    async def _preview() -> None:
        start = time.monotonic()
        tick  = 0
        with Live(auto_refresh=False, screen=False) as live:
            for state in STATES:
                for _ in range(20):
                    elapsed_s = int(time.monotonic() - start)
                    h, rem = divmod(elapsed_s, 3600)
                    m, s   = divmod(rem, 60)
                    layout  = generate_dashboard(
                        state   = state,
                        metrics = DEMO_METRICS,
                        logs    = DEMO_LOGS,
                        elapsed = f"{h:02d}:{m:02d}:{s:02d}",
                        phase   = state.name,
                        tick    = tick,
                    )
                    live.update(layout, refresh=True)
                    tick += 1
                    await asyncio.sleep(0.05)

    asyncio.run(_preview())
