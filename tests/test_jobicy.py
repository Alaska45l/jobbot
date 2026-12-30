from datetime import datetime, timezone

import pytest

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
