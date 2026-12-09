"""Command-line interface for JobBot."""

from __future__ import annotations

import argparse
import asyncio

from rich.console import Console

from jobbot.core.orchestrator import MAX_PLAYWRIGHT, _async_main


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="jobbot",
        description=(
            "JobBot v2.6 — OSINT, scraping Productor-Consumidor y cold email.\n"
            "ATICMA MdP: Pipeline de postulación a empresas locales."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Ejemplos:\n"
            "  jobbot --dork\n"
            "  jobbot --scrape --concurrencia 2\n"
            "  jobbot --dork-scrape --concurrencia 2\n"
            "  jobbot --mail --min-score 60 --dry-run\n"
            "  jobbot --aticma --dry-run\n"
            "  jobbot --auto\n"
        ),
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--dork",
        action="store_true",
        help="Solo dorking (semillas a DB, sin scraping)",
    )
    mode.add_argument(
        "--scrape",
        action="store_true",
        help="Solo scraping (dominios desde DB)",
    )
    mode.add_argument(
        "--dork-scrape",
        action="store_true",
        dest="dork_scrape",
        help="Dork+Scrape en paralelo (Productor-Consumidor)",
    )
    mode.add_argument("--mail", action="store_true")
    mode.add_argument("--auto", action="store_true")
    mode.add_argument("--wa", action="store_true")
    mode.add_argument("--cit-sync", action="store_true", help="Sincronizar los avisos del CIT una vez")
    mode.add_argument("--cit-serve", action="store_true", help="Abrir la bandeja local y sincronizar el CIT periódicamente")
    mode.add_argument(
        "--aticma",
        action="store_true",
        help=(
            "Pipeline ATICMA MdP: importar empresas, scrapear sitios, "
            "rutear CVs y enviar postulaciones."
        ),
    )

    parser.add_argument(
        "--rubros-file",
        type=str,
        default=None,
        dest="rubros_file",
        metavar="FILE",
    )
    parser.add_argument("--limite-dork", type=int, default=30, dest="limite_dork")
    parser.add_argument(
        "--concurrencia",
        type=int,
        default=2,
        help=f"Instancias Playwright (máx {MAX_PLAYWRIGHT} por RAM)",
    )
    parser.add_argument("--min-score", type=int, default=55, dest="min_score")
    parser.add_argument("--dry-run", action="store_true", dest="dry_run")
    parser.add_argument("--limite", type=int, default=10)
    parser.add_argument("--headless", action="store_true")
    parser.add_argument("--cit-auto", action="store_true", help="Autorizar envíos CIT para los perfiles CIT_AUTO_PROFILES")
    parser.add_argument("--cit-port", type=int, default=8765, help="Puerto local de la bandeja CIT")
    parser.add_argument(
        "--forzar-rescraping",
        action="store_true",
        dest="forzar_rescraping",
    )
    parser.add_argument(
        "--aticma-file",
        type=str,
        default=None,
        dest="aticma_file",
        metavar="FILE",
        help="Ruta al archivo empresas_ATICMA.md (por defecto: ~/Documents/Curriculums/empresas_ATICMA.md)",
    )
    return parser


def validate_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    cit = args.cit_sync or args.cit_serve
    if args.dry_run and not (args.mail or args.auto or args.wa or args.aticma or args.cit_sync):
        parser.error("--dry-run requiere --mail, --wa, --aticma, --auto o --cit-sync")
    if args.cit_auto and (not cit or args.dry_run):
        parser.error("--cit-auto requiere un modo CIT y es incompatible con --dry-run")
    if not 1 <= args.cit_port <= 65535:
        parser.error("--cit-port debe estar entre 1 y 65535")
    if not (1 <= args.concurrencia <= 10):
        parser.error("--concurrencia debe estar entre 1 y 10")


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    validate_args(parser, args)

    err = Console(stderr=True)
    try:
        if args.cit_sync or args.cit_serve:
            from jobbot.cit.service import run_cit

            run_cit(args)
        else:
            asyncio.run(_async_main(args))
    except asyncio.CancelledError:
        err.print(
            "\n[bold yellow]Ejecución cancelada. DB consistente (WAL). "
            "No quedan procesos Chromium huérfanos.[/bold yellow]"
        )
    except KeyboardInterrupt:
        err.print(
            "\n[bold yellow]Interrumpido. DB consistente (WAL). "
            "No quedan procesos Chromium huérfanos.[/bold yellow]"
        )
    except EnvironmentError as exc:
        err.print(f"\n[bold red]Error de configuración:[/bold red] {exc}")
        raise SystemExit(1)
    except ImportError as exc:
        err.print(f"\n[bold red]Dependencia faltante:[/bold red] {exc}")
        raise SystemExit(1)
    except Exception as exc:
        err.print(f"\n[bold red]Error fatal:[/bold red] {exc}")
        raise SystemExit(1)
