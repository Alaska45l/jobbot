"""Search runs before any configuration for delivery is loaded."""

import argparse
import asyncio
import json
import sqlite3
import sys

from .search import CITY, FILTERS, UNKNOWN, search


def run(argv):
    parser = argparse.ArgumentParser(
        prog="jobbot search", description="Consulta local sin envíos."
    )
    parser.add_argument("q", nargs="?", default="")
    parser.add_argument("--localidad", dest="city", default=CITY)
    for option, key in (
        ("fuente", "source"),
        ("jornada", "shift"),
        ("canal", "channel"),
        ("antiguedad", "age"),
    ):
        parser.add_argument("--" + option, dest=key, choices=FILTERS[key], default="")
    parser.add_argument("--empresas", action="store_true")
    parser.add_argument(
        "--ocultar-vencidas", action="store_true",
        help="Excluir sólo vacantes marcadas como vencidas",
    )
    parser.add_argument("--json", action="store_true")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument(
        "--serve", action="store_true", help="Abrir el centro de mando local"
    )
    modes.add_argument(
        "--actualizar",
        action="store_true",
        help="Consultar sólo fuentes públicas habilitadas",
    )
    parser.add_argument("--port", type=int, default=8766)
    args = parser.parse_args(argv)
    if args.serve:
        if not 1 <= args.port <= 65535:
            parser.error("Puerto inválido")
        import uvicorn

        from .cit.search_web import create_search_app

        uvicorn.run(
            create_search_app(args.port),
            host="127.0.0.1",
            port=args.port,
            access_log=False,
        )
        return
    if args.actualizar:
        from .search_refresh import refresh

        try:
            asyncio.run(refresh())
        except (ValueError, sqlite3.Error, OSError) as exc:
            parser.error(
                str(exc)
                if isinstance(exc, ValueError)
                else "No se pudo actualizar la copia local."
            )
    data = search(
        args.q,
        args.city,
        args.source,
        args.channel,
        args.shift,
        args.age,
        "companies" if args.empresas else "jobs",
        hide_expired=args.ocultar_vencidas,
    )
    if args.json:
        print(json.dumps(data, ensure_ascii=False))
        return
    for warning in data["warnings"]:
        print(warning, file=sys.stderr)
    print(f"{data['total']} resultados")
    for item in data["items"]:
        print(
            " · ".join(
                (
                    item["role"] or "Empresa",
                    item["employer"] or UNKNOWN,
                    item["location"] or UNKNOWN,
                    ", ".join(item["sources"]),
                    item["status"],
                )
            )
        )
        print(
            "  "
            + ", ".join(item["channels"])
            + " · "
            + (item["shift"] or UNKNOWN)
            + " · CV "
            + item["profile"]
        )
        print(
            "  Publicado "
            + (item["published"] or UNKNOWN)
            + " · Detectado "
            + (item["detected"] or UNKNOWN)
        )
        for origin in item["origins"]:
            for value in (
                *origin["requirements"],
                origin["evidence"],
                origin["url"],
                origin["form"],
            ):
                if value:
                    print("  " + "".join(c for c in value if c.isprintable()))
