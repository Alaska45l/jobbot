import asyncio
import json
from datetime import datetime, timedelta, timezone
from email.message import Message
from multiprocessing import get_context
from threading import Event

import pytest
from fastapi.testclient import TestClient

from jobbot import search, search_refresh
from jobbot.cit import web
from jobbot.cit.store import Store
from jobbot.scraper import navigation, public_origins

DIRECTORY = public_origins.DIRECTORY_URL
EMPLOYER = "https://empresa.example/empleos"
BLOCKED = "https://bloqueada.example/empleos"
DIRECTORY_HTML = """
<main><h1>Socios</h1><ul>
<li><h2><a href="/socios/estudio-demo/">Estudio Demo</a></h2></li>
<li><h2>Cooperativa Demo</h2></li>
<li><h2><a href="https://estudio.example/">ESTUDIO DEMO</a></h2></li>
</ul><h2>¿Por qué asociarse?</h2><h2>Sumate a ATICMA</h2></main>
"""
WEB_HTML = """
<h1>Técnica de laboratorio</h1>
<script type="application/ld+json">
{"@type":"JobPosting","title":"Técnica de laboratorio",
 "url":"https://empresa.example/empleos/D1","identifier":{"value":"D1"}, "jobLocation":{"address":{"addressLocality":"Miramar"}}}
</script>
"""


@pytest.fixture
def settings(tmp_path, monkeypatch):
    config = tmp_path / "origenes.json"
    data = [
        {"source": "ATICMA", "url": DIRECTORY, "evidence": "https://permiso.example/directorio", "approved": True},
        {"source": "Web", "url": EMPLOYER, "evidence": "https://empresa.example/condiciones",
         "approved": True, "employer": "Laboratorio Demo", "empty_text": "No hay vacantes abiertas."},
        {"source": "Web", "url": BLOCKED, "evidence": "https://bloqueada.example/condiciones",
         "blocked": "Permiso pendiente"},
    ]
    config.write_text(json.dumps(data))
    monkeypatch.setenv(public_origins.ENV, str(config))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "Web,ATICMA")
    monkeypatch.setenv("JOBBOT_DB_PATH", str(tmp_path / "catalog.sqlite"))
    monkeypatch.setenv("CIT_DB_PATH", str(tmp_path / "cit.sqlite"))
    return config, data


def test_manifest_requires_explicit_approval_and_rejects_conflicting_host(settings):
    config, data = settings
    origins, error = public_origins.load_origins()
    assert not error and len(origins) == 3
    config.write_text(json.dumps(data + [data[1]]))
    assert len(public_origins.load_origins()[0]) == 3
    config.write_text(json.dumps(data + [dict(data[1], url="https://www.empresa.example/otra")]))
    assert public_origins.load_origins()[1]
    config.write_text(json.dumps([dict(data[1], approved=False)]))
    assert not public_origins.load_origins()[0]


def test_periodic_read_persists_and_links_to_explorar(settings, monkeypatch):
    calls = []

    def fake_page(origin, _stop):
        calls.append(origin.url)
        return {DIRECTORY: DIRECTORY_HTML, EMPLOYER: WEB_HTML}[origin.url], "", None

    monkeypatch.setattr(search_refresh, "read_page", fake_page)
    asyncio.run(search_refresh.refresh(periodic=True))
    asyncio.run(search_refresh.refresh(periodic=True))
    asyncio.run(search_refresh.refresh("Web"))
    assert sorted(calls) == sorted([DIRECTORY, EMPLOYER])
    cit, catalog, path = search.paths()
    items, states = search_refresh.cached(path)
    assert {(item["employer"], item["url"]) for item in items} == {
        ("Estudio Demo", DIRECTORY + "estudio-demo/"), ("Cooperativa Demo", DIRECTORY),
        ("Laboratorio Demo", EMPLOYER + "/D1"),
    }
    studio = next(item for item in items if item["employer"] == "Estudio Demo")
    assert studio["origin_url"] == DIRECTORY and studio["company_url"] == "https://estudio.example/"
    assert not studio["role"]
    assert next(item for item in items if item["source"] == "Web")["location"] == "Miramar"
    assert all(st["stamp"] for st in states.values())
    store = Store(cit)
    store.init()
    app = web.create_app(store, frozenset(), port=18997, start_workers=False, tracking_db=catalog)
    with TestClient(app, base_url="http://127.0.0.1:18997") as client:
        response = client.get("/fuentes")
        assert "Permiso pendiente" in response.text
        assert "Próximo intento habilitado" in response.text
        assert response.context["states"]["ATICMA"]["catalog_companies"] == 2
        jobs = client.get("/buscar?source=Web&city=")
        assert jobs.context["total"] == 1
        assert jobs.context["rows"][0]["role"] == "Técnica de laboratorio"


def test_retry_after_and_last_valid_survive_failures(settings, monkeypatch):
    class Clock(datetime):
        current = datetime(2026, 12, 30, 12, tzinfo=timezone.utc)

        @classmethod
        def now(cls, tz=None):
            return cls.current.astimezone(tz)

    monkeypatch.setattr(search_refresh, "datetime", Clock)
    retry = None
    html = WEB_HTML
    calls = []

    def read(origin, _stop):
        calls.append(origin.url)
        return html, "HTTP 429" if retry else "", retry

    monkeypatch.setattr(search_refresh, "read_page", read)
    path = search.paths()[2]
    asyncio.run(search_refresh.refresh("Web"))
    entries, states = search_refresh.cached(path)
    first = states["Web"]["stamp"]
    Clock.current += timedelta(days=1)
    retry = Clock.current + timedelta(days=3)
    asyncio.run(search_refresh.refresh("Web"))
    after, states = search_refresh.cached(path)
    state = states["Web"]
    assert after == entries and state["stamp"] == first
    assert state["status"] == "error"
    assert state["sites"][EMPLOYER]["next_attempt"] == retry.isoformat(timespec="seconds")
    Clock.current += timedelta(days=1)
    asyncio.run(search_refresh.refresh("Web"))
    assert calls == [EMPLOYER, EMPLOYER]
    Clock.current = retry
    retry, html = None, "<h1>Empleos</h1>"
    asyncio.run(search_refresh.refresh("Web"))
    after, states = search_refresh.cached(path)
    assert after == entries and states["Web"]["stamp"] == first
    assert states["Web"]["status"] == "error"
    Clock.current += timedelta(hours=2)
    html = "<h1>Empleos</h1><p>No hay vacantes abiertas.</p>"
    asyncio.run(search_refresh.refresh("Web"))
    after, states = search_refresh.cached(path)
    assert len(after) == 1 and not after[0]["role"] and states["Web"]["stamp"] != first


def test_periodic_shares_manual_lock(settings, monkeypatch):
    async def run():
        entered = asyncio.Event()
        release = asyncio.Event()

        async def read(_origin):
            entered.set()
            await release.wait()
            return WEB_HTML, "", None

        monkeypatch.setattr(search_refresh, "_read_origin", read)
        task = asyncio.create_task(search_refresh.refresh(periodic=True))
        await entered.wait()
        with pytest.raises(ValueError, match="en curso"):
            await search_refresh.refresh("Web")
        release.set()
        await task

    asyncio.run(run())


@pytest.mark.parametrize("robots_status,page_status,requests", [(429, 200, 1), (404, 503, 2), (404, 302, 2)])
def test_exact_navigation_honors_rate_limit_at_each_hop(monkeypatch, robots_status, page_status, requests):
    calls = []

    def fake_request(url, *, robots, **_kwargs):
        calls.append(url)
        status = robots_status if robots else page_status
        headers = Message()
        headers["Retry-After"] = "86400"
        headers["Location"] = "https://empresa.example/otra"
        return navigation.Respuesta(status, headers, b"")

    monkeypatch.setattr(navigation, "_request", fake_request)
    monkeypatch.setattr(Event, "wait", lambda _event, _seconds: False)
    origin = public_origins.Origin("Web", EMPLOYER, EMPLOYER, "Laboratorio Demo")
    html, reason, retry = public_origins.read_page(origin, Event())
    assert not html and reason
    assert len(calls) == requests and set(calls) <= {"https://empresa.example/robots.txt", EMPLOYER}
    if page_status == 302:
        assert retry is None
    else:
        assert retry > datetime.now(timezone.utc) + timedelta(hours=20)


def test_lifespan_refreshes_without_cit_or_dispatch(settings, monkeypatch):
    monkeypatch.setenv("JOBBOT_PUBLIC_ORIGINS_PERIODIC", "1")
    finished = Event()
    refresh = search_refresh.refresh

    async def observed_refresh(*args, **kwargs):
        await refresh(*args, **kwargs)
        finished.set()

    monkeypatch.setattr(search_refresh, "refresh", observed_refresh)
    monkeypatch.setattr(
        search_refresh, "read_page",
        lambda origin, _stop: (DIRECTORY_HTML if origin.source == "ATICMA" else WEB_HTML, "", None),
    )
    cit, catalog, cache = search.paths()
    store = Store(cit)
    store.init()
    app = web.create_app(store, frozenset(), port=18997, start_workers=False, tracking_db=catalog)
    with TestClient(app, base_url="http://127.0.0.1:18997"):
        assert finished.wait(3)
        assert app.state.dispatch_task is None
    assert set(search_refresh.cached(cache)[1]) == {"Web", "ATICMA"}


def test_failed_origin_does_not_prevent_another_origin_persisting(settings, monkeypatch):
    config, data = settings
    other = "https://otro.example/empleos"
    data.append(dict(data[1], url=other, employer="Otro laboratorio"))
    config.write_text(json.dumps(data))

    def read(origin, _stop):
        if origin.url == other:
            return WEB_HTML, "", None
        return "", "Ruta denegada por robots.txt", None

    monkeypatch.setattr(search_refresh, "read_page", read)
    asyncio.run(search_refresh.refresh("Web"))
    entries, states = search_refresh.cached(search.paths()[2])
    assert [entry["origin_url"] for entry in entries] == [other]
    assert states["Web"]["status"] == "partial"
    assert states["Web"]["sites"][EMPLOYER]["status"] == "blocked"
    assert states["Web"]["sites"][EMPLOYER]["error"] == "Ruta denegada por robots.txt"
    assert states["Web"]["sites"][other]["last_success"]


def _hold_refresh_lock(ready, release):
    _cit, _catalog, path = search.paths()
    with search_refresh._refresh_lock(path, set()):
        ready.set()
        assert release.wait(10)


def test_refresh_lock_excludes_another_process(settings, monkeypatch):
    context = get_context("spawn")
    ready, release = context.Event(), context.Event()
    process = context.Process(target=_hold_refresh_lock, args=(ready, release))
    process.start()
    try:
        assert ready.wait(10)
        with pytest.raises(ValueError, match="en curso"):
            asyncio.run(search_refresh.refresh("Web"))
    finally:
        release.set()
        process.join(10)
        if process.is_alive():
            process.terminate()
            process.join()
    assert process.exitcode == 0
    monkeypatch.setattr(search_refresh, "read_page", lambda *_: (WEB_HTML, "", None))
    asyncio.run(search_refresh.refresh("Web"))


@pytest.fixture
def clock(monkeypatch):
    class Clock(datetime):
        current = datetime(2026, 12, 30, 12, tzinfo=timezone.utc)

        @classmethod
        def now(cls, tz=None):
            return cls.current.astimezone(tz)

    monkeypatch.setattr(search_refresh, "datetime", Clock)
    return Clock


def test_changed_url_keeps_429_wait_and_other_domain_advances(settings, monkeypatch, clock):
    config, data = settings
    other = "https://otro.example/empleos"
    changed = "https://www.empresa.example/seleccion"
    data.append(dict(data[1], url=other, employer="Otro laboratorio"))
    config.write_text(json.dumps(data))
    calls = []
    retry = clock.current + timedelta(days=3)

    def read(origin, _stop):
        calls.append(origin.url)
        if origin.url == EMPLOYER and clock.current < retry:
            return "", "HTTP 429", retry
        return WEB_HTML.replace(EMPLOYER, origin.url), "", None

    monkeypatch.setattr(search_refresh, "read_page", read)
    asyncio.run(search_refresh.refresh("Web"))
    data[1]["url"] = changed
    config.write_text(json.dumps(data))
    for _ in range(2):
        clock.current += timedelta(days=1)
        asyncio.run(search_refresh.refresh("Web"))
    assert calls == [EMPLOYER, other, other, other]
    _, states = search_refresh.cached(search.paths()[2])
    assert states["Web"]["status"] == "partial"
    assert states["Web"]["domain_waits"]["empresa.example"] == retry.isoformat(timespec="seconds")
    clock.current = retry
    asyncio.run(search_refresh.refresh("Web"))
    assert calls[-2:] == [changed, other]


def test_truncated_directory_keeps_members_and_last_valid_read(settings, monkeypatch, clock):
    html = DIRECTORY_HTML
    monkeypatch.setattr(search_refresh, "read_page", lambda *_: (html, "", None))
    asyncio.run(search_refresh.refresh("ATICMA"))
    path = search.paths()[2]
    entries, states = search_refresh.cached(path)
    valid = states["ATICMA"]["stamp"]
    clock.current += timedelta(days=1)
    html = DIRECTORY_HTML.replace("<li><h2>Cooperativa Demo</h2></li>", "")
    asyncio.run(search_refresh.refresh("ATICMA"))
    after, states = search_refresh.cached(path)
    assert after == entries and len(after) == 2
    assert states["ATICMA"]["stamp"] == valid
    assert states["ATICMA"]["sites"][DIRECTORY]["status"] == "unavailable"


def test_incomplete_web_snapshot_preserves_previously_valid_posting(settings, monkeypatch, clock):
    html = WEB_HTML
    monkeypatch.setattr(search_refresh, "read_page", lambda *_: (html, "", None))
    asyncio.run(search_refresh.refresh("Web"))
    path = search.paths()[2]
    entries, states = search_refresh.cached(path)
    valid = states["Web"]["stamp"]
    clock.current += timedelta(days=1)
    html += (
        '<script type="application/ld+json">'
        '{"@type":"JobPosting","title":"Un aviso que no aparece en la página"}'
        '</script>'
    )
    asyncio.run(search_refresh.refresh("Web"))
    after, states = search_refresh.cached(path)
    assert after == entries
    assert states["Web"]["stamp"] == valid
    assert states["Web"]["status"] == "error"
