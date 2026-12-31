import json
import sqlite3
from contextlib import closing

import pytest

from jobbot.search import catalogue, listing
from jobbot.search_refresh import cached, save


@pytest.mark.parametrize("source", ["Web", "ATICMA"])
def test_new_observations_persist_field_provenance(tmp_path, source):
    cache = tmp_path / "search.sqlite"
    entries = catalogue(
        {
            "nombre": "Empresa ficticia",
            "dominio": "https://empleos.example",
            "evidencia_scraping": {
                "vacantes": [
                    {
                        "title": "Vendedora",
                        "employmentType": "PART_TIME",
                        "validThrough": "2026-12-28",
                        "text": "Jornada completa. Vence el 27/12/2026",
                    },
                    {
                        "title": "Cajera",
                        "vence": "Sin fecha",
                        "text": "Jornada laboral completa\nVence el 29/12/2026",
                    },
                    {
                        "title": "Repositora",
                        "text": "Secundario completo. El certificado vence el 26/12/2026",
                    },
                ],
            },
        },
        source,
    )
    save(cache, source, entries, "")
    decoded, states = cached(cache)
    with closing(sqlite3.connect(cache)) as db:
        stored = json.loads(db.execute("SELECT items FROM public_search").fetchone()[0])

    expected = [
        ("Parcial", "explicit", "2026-12-28", "explicit"),
        ("Completa", "inferred", "2026-12-29", "inferred"),
        ("", "unknown", "", "unknown"),
    ]
    assert states[source]["status"] == "fresh"
    fields = ("shift", "shift_provenance", "until", "until_provenance")
    for observations in (stored, decoded):
        assert [tuple(item[field] for field in fields) for item in observations] == expected


@pytest.mark.parametrize("source", ["Web", "ATICMA"])
def test_legacy_fields_survive_read_and_retention(tmp_path, source):
    cache = tmp_path / "search.sqlite"
    historical = listing(source, {
        "role": "Vendedora",
        "employer": "Empresa ficticia",
        "url": "https://empleos.example/anterior",
        "text": "Jornada completa. Vence el 27/12/2026",
    })
    # The normalized historical values can disagree with flattened evidence.
    historical.update(shift="Parcial", until="2026-12-31")
    historical.pop("shift_provenance", None)
    historical.pop("until_provenance", None)
    with closing(sqlite3.connect(cache)) as db, db:
        db.execute("CREATE TABLE public_search (source TEXT PRIMARY KEY, stamp TEXT, error TEXT, items TEXT)")
        db.execute("INSERT INTO public_search VALUES (?, ?, '', ?)", (
            source, "2026-12-26", json.dumps([historical]),
        ))
    original = cache.read_bytes()
    decoded, _ = cached(cache)
    assert decoded == [dict(historical, shift_provenance="unknown", until_provenance="unknown")]
    assert cache.read_bytes() == original

    fresh = listing(source, {"role": "Cajera", "employer": "Empresa ficticia"})
    save(cache, source, [fresh], "", retain=True)
    with closing(sqlite3.connect(cache)) as db:
        stored = json.loads(db.execute("SELECT items FROM public_search").fetchone()[0])
    assert stored == [fresh, historical]
