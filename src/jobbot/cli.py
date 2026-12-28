"""Command-line interface for JobBot."""

from __future__ import annotations

import argparse
import asyncio
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from dotenv import load_dotenv
from rich.console import Console
from rich.text import Text


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="jobbot",
        description="Descubrí empresas y prepará postulaciones laborales desde tu equipo.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Ejemplos\n"
            '  jobbot search "caja, reposición" --orden score\n'
            "  jobbot search --serve\n"
            "  jobbot --dork-scrape --concurrencia 2\n"
            "  jobbot --mail --dry-run --min-score 55\n"
            "  jobbot --mail --empresa 42\n"
            "  jobbot --mail --empresa 42 --enviar --confirmar TOKEN\n"
            "  jobbot --aticma --aticma-file socios.json --dry-run\n"
            "  jobbot --cit-serve --sin-trabajadores"
        ),
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dork", action="store_true", help="Descubrir semillas en Mar del Plata")
    mode.add_argument("--scrape", action="store_true", help="Consultar los sitios pendientes de la base local")
    mode.add_argument("--dork-scrape", action="store_true", help="Descubrir empresas y consultar sus sitios")
    mode.add_argument("--auto", action="store_true", help="Actualizar el descubrimiento de empresas periódicamente")
    mode.add_argument("--mail", action="store_true", help="Revisar postulaciones y preparar o enviar un correo individual")
    mode.add_argument("--wa", action="store_true", help="Generar enlaces para revisar un mensaje en WhatsApp")
    mode.add_argument("--aticma", action="store_true", help="Actualizar el directorio ATICMA o revisar una postulación individual")
    mode.add_argument("--cit-sync", action="store_true", help="Sincronizar los avisos del CIT una vez")
    mode.add_argument("--cit-serve", action="store_true", help="Abrir la bandeja local del CIT")
    mode.add_argument("--excluir-email", metavar="EMAIL", help="Impedir postulaciones por SMTP a esta dirección")
    mode.add_argument("--reincorporar-email", metavar="EMAIL", help="Quitar la dirección de la lista de exclusión")

    parser.add_argument("--empresa", type=int, metavar="ID", help="Seleccionar una empresa de la lista de --mail o --aticma")
    parser.add_argument("--enviar", action="store_true", help="Enviar el borrador SMTP revisado de una sola empresa")
    parser.add_argument("--confirmar", metavar="TOKEN", help="Token del borrador preparado para --enviar")
    parser.add_argument("--rubros-file", metavar="ARCHIVO", help="Archivo con un rubro para descubrir por línea")
    parser.add_argument("--limite-dork", type=int, default=30, help="Máximo de resultados de búsqueda por rubro")
    parser.add_argument("--concurrencia", type=int, default=2, help="Cantidad de sitios HTTP simultáneos (1 a 10)")
    parser.add_argument("--min-score", type=int, default=55, help="Umbral para listar candidatas a postulación (0 a 100)")
    parser.add_argument("--dry-run", action="store_true", help="Simular sin enviar y usar una base temporal; --auto realiza un solo ciclo")
    parser.add_argument("--limite", type=int, default=10, help="Máximo de candidatas o enlaces en la revisión")
    parser.add_argument("--headless", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--sin-tui", action="store_true", help="Mostrar eventos en texto sin el tablero animado")
    parser.add_argument("--cit-auto", action="store_true", help="Autorizar envíos CIT para los perfiles CIT_AUTO_PROFILES")
    parser.add_argument("--cit-port", type=int, default=8765, help="Puerto local de la bandeja CIT")
    parser.add_argument("--sin-trabajadores", action="store_true", help="Abrir la bandeja CIT integrada sin sincronización ni envío en segundo plano")
    parser.add_argument("--despacho-manual", action="store_true", help="Con --sin-trabajadores, despachar únicamente confirmaciones manuales sin colector ni envíos automáticos")
    parser.add_argument("--forzar-rescraping", action="store_true", help="Volver a consultar sitios aunque su evaluación sea reciente")
    parser.add_argument("--aticma-file", metavar="ARCHIVO", help="Directorio ATICMA en Markdown con bloque JSON o JSON directo; también ATICMA_FILE")
    return parser


def validate_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    cit = args.cit_sync or args.cit_serve
    if args.dry_run and not (args.mail or args.auto or args.wa or args.aticma or args.cit_sync):
        parser.error("--dry-run requiere --mail, --wa, --aticma, --auto o --cit-sync")
    if args.empresa is not None and (args.empresa < 1 or not (args.mail or args.aticma)):
        parser.error("--empresa requiere un ID positivo y el modo --mail o --aticma")
    if args.enviar and (args.empresa is None or not args.confirmar or args.dry_run):
        parser.error("--enviar requiere --empresa y --confirmar, y es incompatible con --dry-run")
    if args.confirmar is not None and not args.enviar:
        parser.error("--confirmar requiere --enviar")
    if args.sin_trabajadores and not args.cit_serve:
        parser.error("--sin-trabajadores requiere --cit-serve")
    if args.despacho_manual and not (args.cit_serve and args.sin_trabajadores):
        parser.error("--despacho-manual requiere --cit-serve y --sin-trabajadores")
    if args.cit_auto and (not cit or args.dry_run or args.sin_trabajadores):
        parser.error("--cit-auto requiere un modo CIT y es incompatible con --dry-run y --sin-trabajadores")
    if args.aticma_file is not None and not args.aticma:
        parser.error("--aticma-file requiere --aticma")
    if not 1 <= args.cit_port <= 65535:
        parser.error("--cit-port debe estar entre 1 y 65535")
    if not 1 <= args.concurrencia <= 10:
        parser.error("--concurrencia debe estar entre 1 y 10")
    if args.limite < 1 or args.limite_dork < 1:
        parser.error("--limite y --limite-dork deben ser positivos")
    if not 0 <= args.min_score <= 100:
        parser.error("--min-score debe estar entre 0 y 100")


def _run_catalogue(args: argparse.Namespace) -> None:
    if args.aticma:
        from jobbot.aticma.loader import parse_aticma_json

        args.aticma_records = parse_aticma_json(args.aticma_file) if args.empresa is None else None

    from jobbot.core.orchestrator import _async_main

    if not args.dry_run:
        result = asyncio.run(_async_main(args))
        if args.enviar and not (result or {}).get("aceptadas"):
            raise SystemExit(1)
        return

    from jobbot.db.manager import ruta_base, usar_base

    original = ruta_base()
    with TemporaryDirectory(prefix="jobbot-preview-") as temporary:
        preview = Path(temporary) / "preview.sqlite"
        if original.exists():
            if not original.is_file():
                raise ValueError("La ruta de la base de datos debe apuntar a un archivo SQLite.")
            with (
                closing(sqlite3.connect(original.resolve().as_uri() + "?mode=ro", uri=True)) as source,
                closing(sqlite3.connect(preview)) as destination,
            ):
                source.backup(destination)
        with usar_base(preview):
            asyncio.run(_async_main(args))
    Console().print("Simulación completada. Los cambios de la base temporal se descartaron.")


def main() -> None:
    if sys.argv[1:2] == ["search"]:
        # Legacy collectors import cv.profiles, which otherwise opens a personal file.
        import os
        os.environ["JOBBOT_CANDIDATE_FILE"] = ""
        from .search_cli import run
        run(sys.argv[2:])
        return
    parser = build_parser()
    args = parser.parse_args()
    validate_args(parser, args)

    err = Console(stderr=True)
    try:
        load_dotenv()
        if args.cit_sync or args.cit_serve:
            from jobbot.cit.service import run_cit

            run_cit(args)
        elif args.excluir_email is not None or args.reincorporar_email is not None:
            from jobbot.db.manager import init_db
            from jobbot.outreach.addresses import validar_destinatario
            from jobbot.outreach.mailer import excluir_destinatario, reincorporar_destinatario

            excluir = args.excluir_email is not None
            address = validar_destinatario((args.excluir_email if excluir else args.reincorporar_email) or "")
            init_db()
            if excluir:
                excluir_destinatario(address)
                Console().print("Dirección agregada a la lista de exclusión SMTP.")
            else:
                reincorporar_destinatario(address)
                Console().print("Dirección retirada de la lista de exclusión SMTP.")
        else:
            _run_catalogue(args)
    except (asyncio.CancelledError, KeyboardInterrupt):
        err.print("JobBot interrumpido.", style="yellow")
        raise SystemExit(130) from None
    except (OSError, ValueError, ImportError, RuntimeError, sqlite3.Error, ExceptionGroup) as exc:
        while isinstance(exc, ExceptionGroup) and len(exc.exceptions) == 1:
            exc = exc.exceptions[0]
        message = "".join(char for char in str(exc) if char.isprintable())
        err.print(Text(f"JobBot · {message}", style="red"))
        raise SystemExit(1) from None
