from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import httpx
import pytest

from jobbot import jobicy
from jobbot.jobicy import preview_jobs


NOW = datetime(2026, 12, 30, 12, tzinfo=timezone.utc)
URL = "https://jobicy.com/jobs/synthetic-example"


def row(job_id=1, **overrides):
    return {
        "id": job_id,
        "jobTitle": "Analista de prueba",
        "companyName": "Empresa ficticia",
        "url": URL,
        "jobGeo": "Argentina",
        "expiryDate": "2026-12-31T00:00:00Z",
        **overrides,
    }


def preview(*rows):
    return preview_jobs({"success": True, "jobs": list(rows)}, now=NOW)


def test_attribution_and_exact_original_link():
    url = URL + "?ref=feed"
    (job,) = preview(row(url=url, jobGeo="Brazil, argentina, Chile"))
    assert (job.source, job.url) == ("Jobicy", url)
    assert (job.title, job.employer) == ("Analista de prueba", "Empresa ficticia")
    assert job.expires_at == datetime(2026, 12, 31, tzinfo=timezone.utc)


@pytest.mark.parametrize("geo", ["LATAM", "South America", "Anywhere", "Argentinian", "", None])
def test_does_not_infer_argentina_from_other_labels(geo):
    assert preview(row(jobGeo=geo, jobTitle="Analista en Argentina")) == ()


@pytest.mark.parametrize("expiry", [
    "2026-12-29T12:00:00Z",
    "2026-12-30T09:00:00-03:00",
    "2026-12-31T00:00:00",
    "invalid",
    1798675200,
])
def test_excludes_expired_and_invalid_dates(expiry):
    assert preview(row(expiryDate=expiry)) == ()


def test_missing_and_null_expiry_remain_unknown():
    missing = row()
    del missing["expiryDate"]
    assert preview(missing)[0].expires_at is None
    assert preview(row(expiryDate=None))[0].expires_at is None


def test_exact_deduplication_preserves_distinct_similar_jobs():
    alternate = URL + "-2"
    jobs = preview(row(), row(url=alternate), row(2), row(3, url=alternate))
    assert [(job.id, job.url) for job in jobs] == [(1, URL), (3, alternate)]


@pytest.mark.parametrize("url", [
    "https://example.com/jobs/test",
    "https://jobicy.com.ejemplo.invalid/jobs/test",
    "https://jobicy.com/jobs/?ref=feed",
    "https://jobicy.com/jobs/fake path",
])
def test_only_jobicy_listing_links_are_accepted(url):
    assert preview(row(url=url)) == ()


@pytest.mark.parametrize("payload", [None, {"success": False}, {"success": True, "jobs": {}}])
def test_invalid_feed_is_distinct_from_an_empty_feed(payload):
    with pytest.raises(ValueError):
        preview_jobs(payload, now=NOW)
    assert preview() == ()


def test_malformed_row_does_not_discard_valid_row():
    assert [job.id for job in preview(None, row(True), row())] == [1]


def response(*jobs):
    return httpx.Response(200, json={"success": True, "jobs": jobs})


@pytest.fixture
def simulate(monkeypatch):
    elapsed = [0]
    monkeypatch.setattr(jobicy, "time", lambda: NOW.timestamp() + elapsed[0])
    monkeypatch.setattr(jobicy, "monotonic", lambda: 100 + elapsed[0])
    calls = []
    replies = []

    def handle(request):
        calls.append(request)
        reply = replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply

    def get(url, *, trust_env, **kwargs):
        assert not trust_env
        with httpx.Client(transport=httpx.MockTransport(handle), trust_env=False) as client:
            return client.get(url, **kwargs)

    monkeypatch.setattr(jobicy.httpx, "get", get)
    return elapsed, calls, replies


def test_client_caches_public_feed_filters_status_by_id_and_keeps_exact_links(simulate):
    elapsed, calls, replies = simulate
    url = URL + "?ref=preview"
    replies.extend([
        response(
            row(url=url, expiryDate=(NOW + timedelta(minutes=20)).isoformat()),
            row(2, url=URL + "-2"), row(3, url=URL + "-3", expiryDate=None),
            row(4, url=URL + "-4", jobGeo="LATAM"), row(5, url=URL + "-5"),
        ),
        response({"id": 3, "status": "unknown"}, {"id": 2, "status": "closed"},
                 {"id": 1, "status": "active"}),
    ])
    client = jobicy.JobicyClient()
    assert calls == []
    snapshot = client.snapshot()
    assert not snapshot.unavailable
    assert [(job.id, job.status) for job in snapshot.jobs] == [
        (1, "active"), (3, "unknown"), (5, "unknown"),
    ]
    assert (snapshot.jobs[0].source, snapshot.jobs[0].url) == ("Jobicy", url)
    assert [(request.method, request.url.path, dict(request.url.params)) for request in calls] == [
        ("GET", "/api/jobs", {"count": "20", "geo": "argentina"}),
        ("GET", "/api/jobs/status", {"ids": "1,2,3,5"}),
    ]
    assert all("authorization" not in request.headers for request in calls)
    assert client.snapshot(local_links=(URL,)) == snapshot
    assert [job.id for job in client.snapshot(local_links=(url,)).jobs] == [3, 5]
    elapsed[0] = 1200
    assert [job.id for job in client.snapshot().jobs] == [3, 5]
    assert len(calls) == 2


@pytest.mark.parametrize(("status_code", "header"), [
    (429, "7200"),
    (503, format_datetime(NOW + timedelta(hours=2), usegmt=True)),
])
def test_retry_after_from_status_blocks_both_endpoints(simulate, status_code, header):
    elapsed, calls, replies = simulate
    replies.extend([
        response(row()),
        httpx.Response(status_code, headers={"Retry-After": header}),
        response(row()),
        response({"id": 1, "status": "active"}),
    ])
    client = jobicy.JobicyClient()
    failed = client.snapshot()
    assert failed.unavailable and failed.jobs[0].status == "unknown"
    elapsed[0] = 7199
    assert client.snapshot() == failed
    assert len(calls) == 2
    elapsed[0] = 7200
    recovered = client.snapshot()
    assert not recovered.unavailable and recovered.jobs[0].status == "active"
    assert len(calls) == 4


def test_closure_stays_hidden_and_cache_degrades_on_upstream_failure(simulate):
    elapsed, calls, replies = simulate
    second = row(2, url=URL + "-2")
    replies.extend([
        response(row(), second),
        response({"id": 1, "status": "active"}, {"id": 2, "status": "active"}),
        response(row(), second),
        response({"id": 1, "status": "active"}, {"id": 2, "status": "closed"}),
        response(row(), second),
        httpx.ReadTimeout("ficticio"),
        httpx.Response(200, text="Respuesta ficticia sin JSON"),
    ])
    client = jobicy.JobicyClient()
    assert [job.id for job in client.snapshot().jobs] == [1, 2]
    elapsed[0] = 3600
    assert [(job.id, job.status) for job in client.snapshot().jobs] == [(1, "active")]
    for step in (7200, 10800):
        elapsed[0] = step
        snapshot = client.snapshot()
        assert snapshot.unavailable
        assert [(job.id, job.status) for job in snapshot.jobs] == [(1, "unknown")]
        assert client.snapshot() == snapshot
    assert len(calls) == 7


def test_no_status_request_for_empty_feed_and_default_cooldown_for_bad_retry_after(simulate):
    elapsed, calls, replies = simulate
    replies.extend([httpx.Response(429, headers={"Retry-After": "invalid"}), response()])
    client = jobicy.JobicyClient()
    assert client.snapshot() == jobicy.JobicySnapshot((), True)
    elapsed[0] = 3599
    assert client.snapshot() == jobicy.JobicySnapshot((), True)
    elapsed[0] = 3600
    assert client.snapshot() == jobicy.JobicySnapshot((), False)
    assert [request.url.path for request in calls] == ["/api/jobs", "/api/jobs"]


def test_closure_survives_page_rotation_until_explicit_reopening(simulate):
    elapsed, _, replies = simulate
    replies.extend([
        response(row()), response({"id": 1, "status": "closed"}),
        response(),
        response(row()), response(),
        response(row()), response({"id": 1, "status": "unknown"}),
        response(row()), response({"id": 1, "status": "active"}),
    ])
    client = jobicy.JobicyClient()
    for step in range(4):
        elapsed[0] = 3600 * step
        assert client.snapshot().jobs == ()
    elapsed[0] = 14400
    assert [(job.id, job.status) for job in client.snapshot().jobs] == [(1, "active")]
