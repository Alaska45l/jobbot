import asyncio
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from email.message import Message
from multiprocessing import get_context
from threading import Event

import pytest
from fastapi.testclient import TestClient

from jobbot import search, search_refresh
from jobbot.aticma.directory import corporate_domains
from jobbot.cit import web
from jobbot.cit.store import Store
from jobbot.scraper import navigation, public_origins

DIRECTORY = public_origins.DIRECTORY_URL
EMPLOYER = "https://empresa.example/empleos"
BLOCKED = "https://bloqueada.example/empleos"
DIRECTORY_HTML = """
<main><h1>Socios</h1><ul class="socios">
<li class="socio"><div class="socio__caja">
  <h2 class="socio__nombre"><a href="../socios/estudio-demo/">Estudio Demo</a></h2>
  <a class="socio__web" href="https://estudio.example/">Estudio</a>
  <a class="socio__red" href="https://red.example/">Red social</a>
</div></li>
<li class="socio"><h2 class="socio__nombre">Cooperativa Demo</h2></li>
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
    config.write_text(json.dumps([dict(data[1], verify=True)]))
    assert public_origins.load_origins()[1]
    config.write_text(json.dumps([dict(data[2], verify=True, approved=True)]))
    assert public_origins.load_origins()[1]
    config.write_text(json.dumps([dict(data[2], verify="true")]))
    assert public_origins.load_origins()[1]


@pytest.mark.parametrize(("robots_rule", "page_status", "expected", "error"), [
    ("Disallow: /empleos", 200, [("robots.txt", False)], "Ruta denegada"),
    ("Allow: /", 302, [("robots.txt", False), ("empleos", True)], "Redirección"),
    ("Allow: /", 405, [("robots.txt", False), ("empleos", True)], "HTTP 405"),
    ("Allow: /", 200, [("robots.txt", False), ("empleos", True)], ""),
])
def test_verification_uses_head_on_exact_web_url(monkeypatch, robots_rule, page_status, expected, error):
    calls = []

    def fake_request(url, *, robots, head=False, **kwargs):
        assert url.startswith("https://empresa.example/")
        calls.append((url.rsplit("/", 1)[1], head))
        headers = Message()
        headers["Content-Type"] = "text/plain"
        headers["Location"] = "https://empresa.example/otra"
        status = 200 if robots else page_status
        body = f"User-agent: *\n{robots_rule}\n".encode() if robots else b""
        return navigation.Respuesta(status, headers, body)

    monkeypatch.setattr(navigation, "_request", fake_request)
    monkeypatch.setattr(Event, "wait", lambda _event, _seconds: False)
    origin = public_origins.Origin("Web", EMPLOYER, EMPLOYER, "Laboratorio Demo", verify=True)
    html, reason, retry = public_origins.read_page(origin, Event())
    assert not html and reason.startswith(error) and retry is None
    assert bool(reason) == bool(error)
    assert calls == expected


def test_verify_only_is_opt_in_and_never_imports(settings, monkeypatch, clock):
    config, data = settings
    directory = dict(data[0], approved=False, blocked="Permiso de copia pendiente")
    employer = dict(data[1], approved=False, blocked="Permiso de copia pendiente")
    config.write_text(json.dumps([directory, employer, data[2]]))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "")
    monkeypatch.setenv("JOBBOT_PUBLIC_ORIGINS_PERIODIC", "1")
    cit, catalog, cache = search.paths()
    store = Store(cit)
    store.init()
    with closing(sqlite3.connect(catalog)) as db, db:
        db.execute("CREATE TABLE empresas(nombre, dominio, fuente)")
        db.executemany("INSERT INTO empresas VALUES (?,?,?)", [
            ("Estudio ficticio", "www.estudio.example", "aticma"),
            ("Empresa ficticia", "fuera.example", "web"),
            ("Ficha sin sitio", "ficticia.local", "aticma"),
        ])
    catalogue_before = catalog.read_bytes()
    calls = []
    failure = False
    directory_html = DIRECTORY_HTML.replace(
        '</ul><h2>¿Por qué',
        '</ul><a class="socio__web" href="https://fuera.example/">Patrocinador</a><h2>¿Por qué',
    ).replace(
        '<h2 class="socio__nombre">Cooperativa Demo</h2>',
        '<h2 class="socio__nombre">Cooperativa Demo</h2>'
        '<a class="socio__web" href="https://socio-nuevo.example/">Sitio nuevo</a>',
    )

    assert corporate_domains(directory_html) == {"estudio.example", "socio-nuevo.example"}

    def fake_page(origin, _stop):
        assert origin.verify and origin.block
        calls.append(origin.url)
        if failure and origin.source == "ATICMA":
            return "", "HTTP 429", clock.current + timedelta(days=2)
        return (directory_html if origin.source == "ATICMA" else ""), "", None

    monkeypatch.setattr(search_refresh, "read_page", fake_page)
    asyncio.run(search_refresh.refresh(periodic=True))
    assert not calls and not cache.exists()

    config.write_text(json.dumps([dict(directory, verify=True), dict(employer, verify=True), data[2]]))
    with pytest.raises(ValueError, match="Fuente deshabilitada"):
        asyncio.run(search_refresh.refresh("Web"))
    assert not calls
    asyncio.run(search_refresh.refresh(periodic=True))
    assert calls == [DIRECTORY, EMPLOYER]
    assert search_refresh.cached(cache) == ([], {})
    assert catalog.read_bytes() == catalogue_before
    states, error = search_refresh.verification_status(cache)
    initial_success = states[DIRECTORY]["last_success"]
    assert not error and initial_success
    assert (states[DIRECTORY]["matched"], states[DIRECTORY]["total"]) == (1, 2)
    assert states[EMPLOYER]["status"] == "read" and states[EMPLOYER]["matched"] is None
    assert b"socio-nuevo.example" not in cache.read_bytes()

    clock.current += timedelta(days=1)
    failure = True
    asyncio.run(search_refresh.refresh(periodic=True))
    assert calls == [DIRECTORY, EMPLOYER] * 2
    clock.current += timedelta(days=1)
    asyncio.run(search_refresh.refresh(periodic=True))
    assert calls[-1] == EMPLOYER and len(calls) == 5
    app = web.create_app(store, frozenset(), port=18997, start_workers=False, tracking_db=catalog)
    origin = "http://127.0.0.1:18997"
    with TestClient(app, base_url=origin, client=("127.0.0.1", 12345)) as client:
        page = client.get("/fuentes")
        assert "Importación bloqueada" in page.text
        assert "1 de 2 dominios locales coinciden" in page.text
        assert "HTTP 429" in page.text and initial_success in page.text
        assert "URL accesible por HTTP" in page.text
        assert "Cada 24 horas" in page.text
        clock.current += timedelta(days=1)
        reply = client.post(
            "/buscar/actualizar",
            headers={"Origin": origin},
            data={"token": page.context["token"], "only": "verify-Web", "next": "/fuentes"},
            follow_redirects=False,
        )
        assert reply.status_code == 303 and reply.headers["Location"] == "/fuentes"
    assert calls == [DIRECTORY, EMPLOYER] * 2 + [EMPLOYER, EMPLOYER]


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
    html = DIRECTORY_HTML.replace('<li class="socio"><h2 class="socio__nombre">Cooperativa Demo</h2></li>', "")
    asyncio.run(search_refresh.refresh("ATICMA"))
    after, states = search_refresh.cached(path)
    assert after == entries and len(after) == 2
    assert states["ATICMA"]["stamp"] == valid
    assert states["ATICMA"]["sites"][DIRECTORY]["status"] == "unavailable"


def test_directory_retires_member_only_when_published_total_matches(settings, monkeypatch, clock):
    html = DIRECTORY_HTML.replace('<ul class="socios">', '<h2>Total de socios: 2</h2><ul class="socios">')
    monkeypatch.setattr(search_refresh, "read_page", lambda *_: (html, "", None))
    path = search.paths()[2]
    asyncio.run(search_refresh.refresh("ATICMA"))
    entries, states = search_refresh.cached(path)
    valid = states["ATICMA"]["stamp"]
    assert len(entries) == 2

    html = html.replace('<li class="socio"><h2 class="socio__nombre">Cooperativa Demo</h2></li>', "")
    clock.current += timedelta(days=1)
    asyncio.run(search_refresh.refresh("ATICMA"))
    after, states = search_refresh.cached(path)
    assert after == entries
    assert states["ATICMA"]["stamp"] == valid
    assert states["ATICMA"]["sites"][DIRECTORY]["status"] == "unavailable"

    html = html.replace("Total de socios: 2", "Total de socios: 1")
    clock.current += timedelta(days=1)
    asyncio.run(search_refresh.refresh("ATICMA"))
    after, states = search_refresh.cached(path)
    assert [entry["employer"] for entry in after] == ["Estudio Demo"]
    assert states["ATICMA"]["stamp"] > valid
    assert states["ATICMA"]["sites"][DIRECTORY]["status"] == "read"


@pytest.mark.parametrize(("broken", "closing"), [
    ('{"@type":"JobPosting","title":"Segundo aviso"', "</script>"),
    ('{"@type":"JobPosting","description":"' + "x" * 128_000 + '"}', "</script>"),
    ('{"@type":"JobPosting","title":"Segundo aviso"}', ""),
], ids=["invalid-json", "oversized-block", "unclosed-block"])
def test_malformed_web_block_keeps_both_postings(settings, monkeypatch, clock, broken, closing):
    second = WEB_HTML.replace("Técnica de laboratorio", "Segundo aviso").replace("D1", "D2")
    html = WEB_HTML + second
    monkeypatch.setattr(search_refresh, "read_page", lambda *_: (html, "", None))
    path = search.paths()[2]
    asyncio.run(search_refresh.refresh("Web"))
    entries, states = search_refresh.cached(path)
    valid = states["Web"]["stamp"]
    assert len(entries) == 2

    html = WEB_HTML + f'<script type="application/ld+json">{broken}{closing}'
    clock.current += timedelta(days=1)
    asyncio.run(search_refresh.refresh("Web"))
    after, states = search_refresh.cached(path)
    assert after == entries
    assert states["Web"]["stamp"] == valid
    assert states["Web"]["sites"][EMPLOYER]["status"] == "unavailable"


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
