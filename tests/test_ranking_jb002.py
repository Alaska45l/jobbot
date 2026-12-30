"""Regression tests for JB-002: commercial plural terms in jobbot.ranking."""

from __future__ import annotations

from contextlib import closing
from datetime import date
import json
from pathlib import Path
import sqlite3

import pytest

from jobbot.ranking import normalize_profile, rank
from jobbot.search import search


def _item(role: str, *, location: str = "Mar del Plata", days: int = 1, status: str | None = None) -> dict:
    item = {
        "role": role,
        "days": days,
        "origins": [{"location": location}],
    }
    if status is not None:
        item["status"] = status
    return item


def _puesto_status(result: dict) -> str:
    return next(r["status"] for r in result["reasons"] if r["criterion"] == "puesto")


def test_jb002_vendedora_and_vendedoras_match_identically_with_default_profile():
    profile = normalize_profile({})
    singular = rank(_item("Vendedora"), profile)
    plural = rank(_item("Vendedoras"), profile)

    assert _puesto_status(singular) == "cumplido"
    assert _puesto_status(plural) == "cumplido"
    assert singular["score"] == 54
    assert plural["score"] == 54
    assert singular["score_coverage"] == plural["score_coverage"]
    assert singular["score_blocked"] == plural["score_blocked"]
    assert singular["score_version"] == plural["score_version"]


@pytest.mark.parametrize(
    ("singular_role", "plural_role"),
    [
        ("Vendedora", "Vendedoras"),
        ("Vendedor", "Vendedores"),
        ("Vendedora de salón", "Vendedoras de salón"),
        ("Vendedor/a", "Vendedores/as"),
        ("VENDEDORA", "VENDEDORAS"),
        ("Vendedora (mostrador)", "Vendedoras (mostrador)"),
    ],
)
def test_commercial_singular_and_plural_pairs_have_equal_match_and_score(
    singular_role: str,
    plural_role: str,
):
    profile = normalize_profile({})
    res_sing = rank(_item(singular_role), profile)
    res_plur = rank(_item(plural_role), profile)

    assert _puesto_status(res_sing) == "cumplido"
    assert _puesto_status(res_plur) == "cumplido"
    assert res_sing["score"] == res_plur["score"] == 54
    assert res_sing["score_coverage"] == res_plur["score_coverage"]


@pytest.mark.parametrize(
    "role",
    [
        "Revendedora",
        "Revendedoras",
        "Revendedor",
        "Revendedores",
        "Vendedorasx",
        "Vendedoraa",
        "Vendedorismo",
        "Vendedorito",
        "Vendedores2",
        "avendedora",
        "pvendedoras",
        "Preventa",
        "Preventas",
        "Postventa",
        "Comercialización",
        "Comercializadora",
        "Mantenimiento de locales comerciales",
        "Puesto genérico",
    ],
)
def test_partial_substrings_and_ambiguous_adjectives_do_not_match_commercial(role: str):
    profile = normalize_profile({})
    res = rank(_item(role), profile)

    assert _puesto_status(res) == "incompatible", role
    assert res["score"] == 23, role


@pytest.mark.parametrize(
    "role",
    [
        "Cajera",
        "Cajero",
        "Repositor",
        "Repositora",
        "Atención al cliente",
        "Atención al público",
        "Administrativa",
        "Administrativo",
        "Comercial",
        "Venta",
        "Ventas",
    ],
)
def test_existing_role_matches_preserve_default_score(role: str):
    profile = normalize_profile({})
    res = rank(_item(role), profile)

    assert _puesto_status(res) == "cumplido", role
    assert res["score"] == 54, role


def test_explicit_comercial_profile_matches_plurals_without_substrings():
    profile = normalize_profile({"roles": ["comercial"]})
    for role in ("Vendedora", "Vendedoras", "Vendedor", "Vendedores"):
        res = rank(_item(role), profile)
        assert _puesto_status(res) == "cumplido", role
        assert res["score"] == 54, role

    for role in ("Revendedoras", "Vendedorasx", "Vendedores2"):
        res = rank(_item(role), profile)
        assert _puesto_status(res) == "incompatible", role
        assert res["score"] == 23, role


def test_search_pipeline_scores_vendedora_and_vendedoras_identically(tmp_path: Path, monkeypatch):
    from jobbot.cit.store import Store

    def _seed_and_score(role: str) -> dict:
        subdir = tmp_path / role.casefold()
        subdir.mkdir()
        cit_db = subdir / "cit.db"
        catalog_db = subdir / "catalog.db"
        Store(cit_db).init()
        with closing(sqlite3.connect(catalog_db)) as db, db:
            db.execute(
                "CREATE TABLE empresas(nombre,fuente,ubicacion,evidencia_scraping,fecha_scraping,dominio)"
            )
            db.execute(
                "INSERT INTO empresas VALUES(?,?,?,?,?,?)",
                (
                    "Comercio Sintético",
                    "web",
                    "Mar del Plata",
                    json.dumps(
                        {
                            "evidencia": {
                                "vacantes": [
                                    {
                                        "title": role,
                                        "reference": "SYN-1",
                                        "source_url": "https://demo.example/aviso",
                                    }
                                ]
                            }
                        }
                    ),
                    "2026-12-29",
                    "demo.example",
                ),
            )
        monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
        monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
        result = search(
            "",
            cit_path=cit_db,
            tracking_db=catalog_db,
            today=date(2026, 12, 30),
        )
        assert len(result["items"]) == 1
        return result["items"][0]

    sing = _seed_and_score("Vendedora")
    plur = _seed_and_score("Vendedoras")
    assert _puesto_status(sing) == "cumplido"
    assert _puesto_status(plur) == "cumplido"
    assert sing["score"] == plur["score"]
    assert sing["score_coverage"] == plur["score_coverage"]
