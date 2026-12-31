"""Regresiones de filtros con avisos y perfil ficticios."""

from contextlib import closing
from datetime import date
import sqlite3

import pytest

from jobbot.db.tracking import save_profile
from jobbot.search import UNKNOWN, listing, paths, search
from jobbot.search_refresh import save


@pytest.fixture
def stores(tmp_path, monkeypatch):
    monkeypatch.setenv("CIT_DB_PATH", str(tmp_path / "cit.db"))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(tmp_path / "catalog.db"))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "cit")
    cit, catalog, cache = paths()
    save_profile({"shifts": ["Completa"]}, db_path=catalog)
    return cit, cache


def add_cit(cit, evidence):
    with closing(sqlite3.connect(cit)) as db, db:
        db.execute("CREATE TABLE cit_notices(id INTEGER, role TEXT, employer TEXT, text TEXT)")
        db.execute(
            "INSERT INTO cit_notices VALUES (1, 'Cajera', 'Comercio ficticio', ?)",
            (evidence,),
        )


@pytest.mark.parametrize("cached", [False, True], ids=["base-cit", "cache-cit"])
@pytest.mark.parametrize(
    ("evidence", "shift", "affinity"),
    [
        ("Secundario incompleto.", UNKNOWN, "desconocido"),
        ("Secundario completo. Turnos rotativos.", "Rotativa", "incompatible"),
    ],
)
def test_jb014_shift_filter_and_affinity(stores, evidence, shift, affinity, cached):
    cit, cache = stores
    if cached:
        item = listing("CIT", {"role": "Cajera", "employer": "Comercio ficticio", "text": evidence})
        item["shift"] = "Completa"  # Valor ya guardado por el analizador anterior.
        save(cache, "CIT", [item], "")
    else:
        add_cit(cit, evidence)

    assert search(city="", shift="Completa")["items"] == []
    item, = search(city="", shift=shift)["items"]
    reason = next(reason for reason in item["reasons"] if reason["criterion"] == "jornada")
    assert reason["status"] == affinity


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        ({"text": "Secundario completo. Jornada parcial."}, "Parcial"),
        ({"text": "Secundario incompleto. Jornada completa."}, "Completa"),
        ({"text": "Trabajo full-time."}, "Completa"),
        ({"text": "Secundario completo. Jornada: completa."}, "Completa"),
        ({"shift": "Parcial", "text": "Turno completo."}, "Parcial"),
        ({"employmentType": "FULL_TIME", "text": "Jornada parcial."}, "Completa"),
    ],
)
def test_jb014_preserves_explicit_schedules(data, expected):
    assert listing("CIT", data)["shift"] == expected
