import asyncio
import json
import sqlite3
from contextlib import closing
from datetime import datetime

import pytest

from jobbot import search_refresh
from jobbot.scraper import engine
from jobbot.scraper.public_origins import Origin
from jobbot.search import ZONE, catalogue, listing
from jobbot.search_refresh import cached, save


@pytest.mark.parametrize("source, configured_origin", [("Web", True), ("Web", False), ("ATICMA", False)])
@pytest.mark.parametrize("structured", [False, True])
def test_html_jobposting_description(tmp_path, monkeypatch, source, configured_origin, structured):
    now = datetime(2026, 12, 27, tzinfo=ZONE)
    site = "https://empleos.example/"
    posting = {
        "@type": "JobPosting",
        "title": "Cajera",
        "description": "Jornada completa. Vence el 29/12/2026",
    }
    if structured:
        posting.update(employmentType="PART_TIME", validThrough="2026-12-28")
    else:
        # JobPosting descriptions may also contain HTML blocks.
        posting["description"] = "<p>Jornada completa.</p><p>Vence el 29/12/2026</p>"
    html = f'<script type="application/ld+json">{json.dumps(posting)}</script><h1>Cajera</h1>'

    if configured_origin:
        origin = Origin(source, site, "JobPosting", "Empresa ficticia")
        entries = search_refresh._web_entries(origin, html, now)
    else:
        class FixedDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                return now.astimezone(tz)

        async def visit(url):
            assert url == site
            return engine.Sitio(engine.EstadoSitio.OK, ((url, html),))

        monkeypatch.setattr(search_refresh, "datetime", FixedDatetime)
        monkeypatch.setattr(engine, "obtener_sitio", visit)
        monkeypatch.setenv("JOBBOT_WEB_SITES", site)
        monkeypatch.setenv("JOBBOT_WEB_DISCOVERY", "0")
        directory = tmp_path / "aticma.json"
        directory.write_text(json.dumps([{"empresa": "Empresa ficticia", "sitio_web": site}]))
        monkeypatch.setenv("ATICMA_FILE", str(directory))
        entries, status = asyncio.run(search_refresh.collect_with_status(source))
        assert status["status"] == "fresh"

    entry, = entries
    assert entry["role"] == "Cajera"
    fields = ("shift", "shift_provenance", "until", "until_provenance")
    expected = ("Parcial", "explicit", "2026-12-28", "explicit") if structured else (
        "Completa", "inferred", "2026-12-29", "inferred",
    )
    assert tuple(entry[field] for field in fields) == expected
    assert entry["evidence"] == "Jornada completa. Vence el 29/12/2026"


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
