"""Search runs before any configuration for delivery is loaded."""

import argparse
import asyncio
import inspect
import json
import sqlite3
import sys
from pathlib import Path

from .search import CITY, FILTERS, UNKNOWN, search, workspace_paths

_SORTS = ("date", "score")


def _safe(value) -> str:
    return "".join(c for c in str(value) if c.isprintable())


def _run_search(args):
    kwargs = {"hide_expired": args.ocultar_vencidas}
    supports_sort = "sort" in inspect.signature(search).parameters
    if supports_sort:
        kwargs["sort"] = args.sort
    data = search(
        args.q,
        args.city,
        args.source,
        args.channel,
        args.shift,
        args.age,
        "companies" if args.empresas else "jobs",
        **kwargs,
    )
    if not supports_sort and args.sort == "score":
        items = sorted(
            data.get("items", []),
            key=lambda g: (
                g.get("score") is not None,
                g.get("score") if isinstance(g.get("score"), (int, float)) else -1,
                g.get("published") or g.get("detected") or "",
                g.get("role") or "",
                g.get("employer") or "",
            ),
            reverse=True,
        )
        data = {**data, "items": items}
    return data


def search_workspace(
    *,
    root: Path,
    workspace_id: str,
    q: str = "",
    city: str = CITY,
    source: str = "",
    channel: str = "",
    shift: str = "",
    age: str = "",
    empresas: bool = False,
    ocultar_vencidas: bool = False,
    sort: str = "date",
):
    """Query a workspace selected by trusted application code."""
    args = argparse.Namespace(
        q=q,
        city=city,
        source=source,
        channel=channel,
        shift=shift,
        age=age,
        empresas=empresas,
        ocultar_vencidas=ocultar_vencidas,
        sort=sort,
    )
    with workspace_paths(root, workspace_id):
        return _run_search(args)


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
    parser.add_argument(
        "--orden",
        dest="sort",
        choices=_SORTS,
        default="date",
        help="Ordenar resultados por fecha (date) o compatibilidad (score)",
    )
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
    data = _run_search(args)
    if args.json:
        print(json.dumps(data, ensure_ascii=False))
        return
    for warning in data["warnings"]:
        print(warning, file=sys.stderr)
    print(f"{data['total']} resultados")
    for item in data["items"]:
        score = item.get("score")
        score_text = f"Puntaje {score}/100" if isinstance(score, (int, float)) else ""
        parts = [
            item["role"] or "Empresa",
            item["employer"] or UNKNOWN,
            item["location"] or UNKNOWN,
            ", ".join(item["sources"]),
            item["status"],
        ]
        if score_text:
            parts.append(score_text)
        print(" · ".join(_safe(part) for part in parts))
        tracking = item.get("tracking") if isinstance(item.get("tracking"), dict) else None
        meta = [
            ", ".join(item["channels"]),
            item["shift"] or UNKNOWN,
            "CV " + item["profile"],
        ]
        if tracking and tracking.get("state"):
            meta.append("Seguimiento " + str(tracking["state"]))
        if item.get("target_id"):
            meta.append("ID " + str(item["target_id"]))
        print("  " + " · ".join(_safe(m) for m in meta))
        print(
            "  Publicado "
            + _safe(item["published"] or UNKNOWN)
            + " · Detectado "
            + _safe(item["detected"] or UNKNOWN)
        )
        for reason in (item.get("reasons") or [])[:4]:
            if isinstance(reason, dict):
                criterion = _safe(reason.get("criterion") or "")
                status = _safe(reason.get("status") or "")
                detail = _safe(reason.get("detail") or "")
                if criterion or detail:
                    print(f"  [{status}] {criterion}: {detail}".strip())
        for origin in item["origins"]:
            for value in (
                *origin["requirements"],
                origin["evidence"],
                origin["url"],
                origin["form"],
            ):
                if value:
                    print("  " + _safe(value))
