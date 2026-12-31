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


@pytest.mark.parametrize(
    ("source", "data", "expected"),
    [
        ("CIT", {"text": "Secundario incompleto. Jornada laboral completa."}, "Completa"),
        ("Web", {"jornada": "Tiempo parcial", "text": "Jornada completa."}, "Parcial"),
    ],
)
def test_jb014_restores_work_schedule_in_filter_and_affinity(stores, source, data, expected):
    cit, cache = stores
    _, catalog, _ = paths()
    save_profile({"shifts": [expected]}, db_path=catalog)
    if source == "CIT":
        add_cit(cit, data["text"])
    else:
        item = listing(source, {"role": "Cajera", "employer": "Comercio ficticio", **data})
        save(cache, source, [item], "")

    item, = search(city="", shift=expected)["items"]
    reason = next(reason for reason in item["reasons"] if reason["criterion"] == "jornada")
    assert reason["status"] == "cumplido"


@pytest.mark.parametrize("cached", [False, True], ids=["base-cit", "cache-cit"])
@pytest.mark.parametrize(
    ("evidence", "deadline"),
    [
        ("Vence el 27/12/2026", date(2026, 12, 27)),
        ("Enviar CV\nVence el 27/12/2026", date(2026, 12, 27)),
        ("Postulaciones hasta el 20/12/2026", date(2026, 12, 20)),
    ],
)
def test_jb015_hide_expired_keeps_deadline_day(stores, evidence, deadline, cached):
    cit, cache = stores
    if cached:
        item = listing("CIT", {"role": "Cajera", "employer": "Comercio ficticio", "text": evidence})
        item["until"] = ""  # Caché previa al reconocimiento de «el».
        item["cit_text"] = evidence
        save(cache, "CIT", [item], "")
    else:
        add_cit(cit, evidence)

    item, = search(city="", today=deadline, hide_expired=True)["items"]
    assert item["until"] == deadline.isoformat()
    assert item["status"] == "Vigente"
    next_day = date.fromordinal(deadline.toordinal() + 1)
    item, = search(city="", today=next_day)["items"]
    assert item["status"] == "Vencida"
    assert search(city="", today=next_day, hide_expired=True)["items"] == []


@pytest.mark.parametrize(
    "evidence",
    [
        "Vence el 31/02/2026.",
        "Vence el 27/12/2026. Postulaciones hasta el 20/12/2026.",
        "Vence 27/12/2026. Postulaciones hasta 31/02/2026.",
        "Vence el 27/12/2026 o el 28/12/2026.",
        "Se publicó el 25/12/2026. Entrevistas el 27/12/2026.",
        "No vence el 27/12/2026.",
        "El certificado de manipulación vence el 27/12/2026.",
        "El certificado que exige la oferta vence el 27/12/2026.",
        "Vence el 2026-12-27-99.",
        "Vence el 27/12/2026/99.",
        "Vence el 2026-12-27-99. Postulaciones hasta el 20/12/2026.",
    ],
)
def test_jb015_leaves_invalid_conflicting_or_unrelated_dates_unknown(stores, evidence):
    cit, _ = stores
    add_cit(cit, evidence)
    item, = search(city="", today=date(2026, 12, 31), hide_expired=True)["items"]
    assert item["until"] == ""
    assert item["status"] == "Sin confirmar"


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        ({"text": "Vence: 7/1/2027"}, "2027-01-07"),
        ({"text": "Vence el\n7/1/2027"}, "2027-01-07"),
        ({"text": "La oferta vence el 7/1/2027."}, "2027-01-07"),
        ({"text": "Vigente hasta: el 2027-01-07"}, "2027-01-07"),
        ({"text": "Vence el 7/1/2027. Postulaciones hasta 2027-01-07."}, "2027-01-07"),
        ({"text": "Vence el 7/1/2027", "validThrough": "2027-01-06"}, "2027-01-06"),
    ],
)
def test_jb015_preserves_explicit_dates(data, expected):
    assert listing("Web", data)["until"] == expected


@pytest.mark.parametrize(
    ("original", "expected"),
    [
        (None, "2026-12-27"),
        ("Enviar CV\nVence el 26/12/2026", "2026-12-26"),
        ("Enviar CV\nVence el 2026-12-27-99", ""),
        ("Enviar CV\nVence el 27/12/2026 o el 28/12/2026", ""),
    ],
    ids=["sin-original", "original-valido", "original-invalido", "original-ambiguo"],
)
def test_jb015_historical_cit_deadline_fallback(stores, original, expected):
    _, cache = stores
    item = listing("CIT", {
        "role": "Cajera", "employer": "Comercio ficticio", "text": "Enviar CV Vence 27/12/2026",
    })
    item["until"] = "2026-12-27"
    if original is not None:
        item["cit_text"] = original
    save(cache, "CIT", [item], "")

    item, = search(city="", today=date(2026, 12, 27))["items"]
    assert item["until"] == expected
    visible = search(city="", today=date(2026, 12, 28), hide_expired=True)["items"]
    assert bool(visible) is (not expected)
