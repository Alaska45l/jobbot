"""Offline evaluation of a supplied Jobicy public JSON feed page.

Jobicy permits reuse with visible attribution and original Jobicy links.
See https://jobicy.com/jobs-rss-feed#fair-use. A future live integration
must cache responses, honor Retry-After, and check for early closures.
"""
from dataclasses import dataclass
from datetime import datetime
from urllib.parse import urlsplit


@dataclass(frozen=True)
class JobicyJob:
    id: int
    title: str
    employer: str
    url: str
    expires_at: datetime | None
    source: str = "Jobicy"


def _parse_job(row: object, now: datetime) -> JobicyJob | None:
    if not isinstance(row, dict):
        return None

    geography = row.get("jobGeo")
    if not isinstance(geography, str):
        return None
    if "argentina" not in {label.strip().casefold() for label in geography.split(",")}:
        return None

    job_id = row.get("id")
    if type(job_id) is not int or job_id <= 0:
        return None
    title, employer, url = (row.get(key) for key in ("jobTitle", "companyName", "url"))
    if not all(
        isinstance(value, str) and value.strip() and value.isprintable()
        for value in (title, employer, url)
    ):
        return None
    if "\\" in url or any(char.isspace() for char in url):
        return None
    if not url.startswith("https://jobicy.com/jobs/"):
        return None
    if not urlsplit(url).path.removeprefix("/jobs/").strip("/"):
        return None

    expires_at = None
    expiry = row.get("expiryDate")
    if expiry is not None:
        if not isinstance(expiry, str):
            return None
        try:
            expires_at = datetime.fromisoformat(expiry)
        except ValueError:
            return None
        if expires_at.utcoffset() is None or expires_at <= now:
            return None

    return JobicyJob(job_id, title, employer, url, expires_at)


def preview_jobs(payload: object, *, now: datetime) -> tuple[JobicyJob, ...]:
    """Keep the first eligible row per exact ID or URL, in feed order.

    Missing expiry stays unknown. A future expiry is a deadline supplied by
    Jobicy and cannot establish whether a vacancy closed earlier.
    """
    if now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    if not isinstance(payload, dict) or payload.get("success") is not True:
        raise ValueError("expected a successful Jobicy feed response")
    rows = payload.get("jobs")
    if not isinstance(rows, list):
        raise ValueError("expected a Jobicy jobs list")

    jobs = []
    seen_ids = set()
    seen_urls = set()
    for row in rows:
        job = _parse_job(row, now)
        if job is None or job.id in seen_ids or job.url in seen_urls:
            continue
        jobs.append(job)
        seen_ids.add(job.id)
        seen_urls.add(job.url)
    return tuple(jobs)
