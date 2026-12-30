from concurrent.futures import ThreadPoolExecutor
from html import unescape
import re
from threading import Barrier, Event
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from fastapi.testclient import TestClient

from jobbot import himalayas as feed
from jobbot.cit.store import Store
from jobbot.cit.web import create_app
from jobbot.search import listing, paths
from jobbot.search_refresh import save


def remote_job(guid="abc", **changes):
    return dict({
        "guid": guid, "title": "QA", "companyName": "Demo", "expiryDate": 200,
        "applicationLink": f"https://himalayas.app/jobs/{guid}?via=original&src=api",
        "locationRestrictions": ["Argentina"], "timezoneRestrictions": [-3],
    }, **changes)


def test_preview_filters_and_expires_without_refetch(monkeypatch, capsys):
    job = dict(guid="abc", title="QA", companyName="Demo", expiryDate=200,
               applicationLink="https://himalayas.app/jobs/demo?via=original",
               locationRestrictions=["Argentina"], timezoneRestrictions=[-3])
    rows = [job, job, None]
    for i, change in enumerate([
        dict(locationRestrictions=["Chile"]), dict(locationRestrictions=[]),
        dict(timezoneRestrictions=[-4]), dict(expiryDate=100), dict(expiryDate=None),
        dict(applicationLink="https://himalayas.app.invalid/a"), dict(title="\x1b[1m"),
    ]):
        rows.append(dict(job, guid=str(i), **change))
    calls = []

    def get(url, **kwargs):
        calls.append(url)
        return httpx.Response(200, json={"jobs": rows}, request=httpx.Request("GET", url))

    monkeypatch.setattr(feed.httpx, "get", get)
    monkeypatch.setattr(feed.time, "time", lambda: 100)
    preview = feed.Preview()
    result, = preview.jobs()
    assert result.application_link == job["applicationLink"]
    assert result.employer == "Demo"
    monkeypatch.setattr(feed.time, "time", lambda: 200)
    assert not preview.jobs() and calls == [feed.ENDPOINT]
    monkeypatch.setattr(feed.time, "time", lambda: 100)
    feed.main()
    output = capsys.readouterr().out
    assert "Himalayas · https://himalayas.app" in output
    assert output.count(job["applicationLink"]) == 1


def test_unavailable_is_not_empty_success(monkeypatch):
    def get(url, **kwargs):
        raise httpx.ReadTimeout("timeout")

    monkeypatch.setattr(feed.httpx, "get", get)
    preview = feed.Preview()
    assert not preview.jobs() and preview.unavailable


def test_concurrent_requests_share_one_fetch(monkeypatch):
    entered = Event()
    release = Event()
    callers = Barrier(2)
    calls = []

    def get(url, **kwargs):
        calls.append(url)
        entered.set()
        assert release.wait(5)
        return httpx.Response(200, json={"jobs": [remote_job()]}, request=httpx.Request("GET", url))

    def snapshot():
        callers.wait(5)
        return preview.snapshot()

    monkeypatch.setattr(feed.httpx, "get", get)
    monkeypatch.setattr(feed.time, "time", lambda: 100)
    preview = feed.Preview()
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(snapshot)
        second = pool.submit(snapshot)
        assert entered.wait(5)
        release.set()
        assert first.result(5) == second.result(5)
    assert calls == [feed.ENDPOINT]


LOCAL_LINK = "https://himalayas.app/jobs/local?via=original&src=api"
LOCAL_ORIGIN = "http://127.0.0.1:8766"


@pytest.fixture
def explorar(tmp_path, monkeypatch):
    cit = tmp_path / "cit.db"
    catalog = tmp_path / "catalog.db"
    monkeypatch.setenv("CIT_DB_PATH", str(cit))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    store = Store(cit)
    store.init()
    local_rows = [
        listing("Web", {"role": f"Tornero {i}", "location": "Mar del Plata",
                        "source_url": f"https://example.org/job/{i}"})
        for i in range(26)
    ]
    local_rows.append(listing("ATICMA", {
        "role": "Puesto de otra localidad", "location": "Batán", "source_url": LOCAL_LINK,
    }))
    save(paths()[2], "Web", local_rows[:-1], "")
    save(paths()[2], "ATICMA", local_rows[-1:], "")
    app = create_app(store, frozenset(), port=8766, tracking_db=catalog, start_workers=False)
    with TestClient(app, base_url=LOCAL_ORIGIN) as client:
        yield client, tmp_path


def test_explorar_opt_in_dedupe_attribution_expiry_and_return(explorar, monkeypatch):
    client, tmp_path = explorar
    fresh = remote_job(title="QA <especialista>")
    rows = [
        remote_job("local", title="Duplicado local"),
        remote_job("local", title="Mismo GUID local con otro enlace", applicationLink=fresh["applicationLink"] + "x"),
        fresh,
        remote_job(title="GUID repetido", applicationLink=fresh["applicationLink"] + "y"),
        remote_job("alias", title="Enlace repetido", applicationLink=fresh["applicationLink"]),
        remote_job("different", title=fresh["title"], expiryDate=250),
        remote_job("expired", title="Vencido", expiryDate=100),
    ]
    calls = []
    now = [100]

    def get(url, **kwargs):
        calls.append((url, kwargs))
        return httpx.Response(200, json={"jobs": rows}, request=httpx.Request("GET", url))

    monkeypatch.setattr(feed.httpx, "get", get)
    monkeypatch.setattr(feed.time, "time", lambda: now[0])
    filters = {"q": "Tornero", "city": "Mar del Plata", "source": "Web", "page": "2",
               "known_location": "1", "sort": "score"}
    html = client.get("/buscar", params=filters).text
    form = re.search(r'<form id="consulta-himalayas".*?</form>', html, re.S)[0]
    fields = {key: unescape(value) for key, value in re.findall(r'name="(token|next)" value="([^"]+)"', form)}
    fields["intent"] = "himalayas"
    headers = {"Origin": LOCAL_ORIGIN}
    assert client.get("/buscar", params={"intent": "himalayas"}).status_code == 200
    assert client.post("/buscar", data=fields).status_code == 403
    assert client.post("/buscar", data={**fields, "token": "incorrecto"}, headers=headers).status_code == 403
    assert client.post("/buscar", data={**fields, "intent": "otro"}, headers=headers).status_code == 400
    assert not calls

    before = {p: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()}
    response = client.post("/buscar", data=fields, headers=headers)
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert 'href="https://himalayas.app"' in response.text
    assert fresh["applicationLink"] in unescape(response.text)
    assert response.text.count("QA &lt;especialista&gt;") == 2
    for excluded in ("Duplicado local", "Mismo GUID local", "Enlace repetido", "GUID repetido", "Vencido"):
        assert excluded not in response.text
    assert "Tornero 1</" not in response.text
    assert calls == [(feed.ENDPOINT, {"timeout": 8, "trust_env": False})]
    assert before == {p: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()}

    back = unescape(re.search(r'href="([^"]+)">← Volver a resultados locales', response.text)[1])
    parts = urlsplit(back)
    assert parts.fragment == "consulta-himalayas"
    assert parse_qs(parts.query).items() >= {k: [v] for k, v in filters.items()}.items()
    assert client.get(back).status_code == 200

    now[0] = 250
    expired = client.post("/buscar", data=fields, headers=headers)
    assert 'data-expiry=' not in expired.text
    assert "No hay avisos vigentes compatibles" in expired.text
    assert len(calls) == 1


@pytest.mark.parametrize("status, payload", [(429, {}), (200, {"jobs": {}})])
def test_explorar_reports_cached_failure_and_rejects_external_return(explorar, monkeypatch, status, payload):
    client, _ = explorar
    calls = []

    def get(url, **kwargs):
        calls.append(url)
        return httpx.Response(status, json=payload, request=httpx.Request("GET", url))

    monkeypatch.setattr(feed.httpx, "get", get)
    html = client.get("/buscar").text
    token = re.search(r'<form id="consulta-himalayas".*?name="token" value="([^"]+)"', html, re.S)[1]
    for _ in range(2):
        response = client.post("/buscar", headers={"Origin": LOCAL_ORIGIN}, data={
            "token": token, "intent": "himalayas", "next": "//example.org/",
        })
        assert response.status_code == 200
        assert "Himalayas no está disponible por el momento" in response.text
        assert 'href="/buscar#consulta-himalayas">← Volver' in response.text
    assert calls == [feed.ENDPOINT]


def test_jobicy_opt_in_and_partial_status(explorar, monkeypatch):
    from jobbot.jobicy import JobicyClient, JobicyJob, JobicySnapshot

    client, _ = explorar
    calls = []

    def snapshot(self, *, local_links):
        calls.append(local_links)
        return JobicySnapshot((JobicyJob(1, "QA <Web>", "Equipo", "https://jobicy.com/jobs/1", None),), True)

    monkeypatch.setattr(JobicyClient, "snapshot", snapshot)
    html = client.get("/buscar").text
    assert not calls
    token = re.search(r'<form id="consulta-jobicy".*?name="token" value="([^"]+)"', html, re.S)[1]
    response = client.post("/buscar", headers={"Origin": LOCAL_ORIGIN}, data={
        "token": token, "intent": "jobicy", "next": "/buscar?city=",
    })
    assert len(calls) == 1 and LOCAL_LINK in calls[0]
    assert response.status_code == 200
    for label in ("Activos: 0 · Vigencia desconocida: 1", "Sin fecha de vencimiento informada", "No se pudo confirmar", "QA &lt;Web&gt;",
                  'href="https://jobicy.com/jobs/1"', '/buscar?city=#consulta-jobicy'):
        assert label in response.text
