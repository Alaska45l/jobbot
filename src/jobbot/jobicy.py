"""Opt-in preview for remote Jobicy jobs explicitly open to Argentina.

Jobicy permits reuse with visible attribution and original Jobicy links.
See https://jobicy.com/jobs-rss-feed#fair-use.
"""
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from threading import Lock
from time import monotonic, time
from urllib.parse import urlsplit

import httpx

ENDPOINT = "https://jobicy.com/api/jobs"
REFRESH_INTERVAL = 3600


@dataclass(frozen=True)
class JobicyJob:
    id: int
    title: str
    employer: str
    url: str
    expires_at: datetime | None
    source: str = "Jobicy"
    status: str = "unknown"


@dataclass(frozen=True)
class JobicySnapshot:
    jobs: tuple[JobicyJob, ...]
    unavailable: bool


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
    jobs = []
    seen_ids = set()
    seen_urls = set()
    for row in _response_jobs(payload):
        job = _parse_job(row, now)
        if job is None or job.id in seen_ids or job.url in seen_urls:
            continue
        jobs.append(job)
        seen_ids.add(job.id)
        seen_urls.add(job.url)
    return tuple(jobs)


def _response_jobs(payload: object) -> list:
    if not isinstance(payload, dict) or payload.get("success") is not True:
        raise ValueError("expected a successful Jobicy response")
    rows = payload.get("jobs")
    if not isinstance(rows, list):
        raise ValueError("expected a Jobicy jobs list")
    return rows


def _retry_delay(value: str, now: datetime) -> float:
    try:
        if value.isascii() and value.isdecimal():
            return float(int(value))
        retry_at = parsedate_to_datetime(value)
        if retry_at.utcoffset() is None:
            return 0
        return max(0, (retry_at - now).total_seconds())
    except (ValueError, OverflowError, TypeError):
        return 0


class JobicyClient:
    """Cache one public feed page per instance and check its IDs as a batch.

    A snapshot performs I/O only on demand. On failure it marks retained
    results as unconfirmed, keeps confirmed closures hidden and drops
    elapsed deadlines. A listing leaving the page is not a closure event.
    """

    def __init__(self):
        self._lock = Lock()
        self._next_request = 0
        self._closed: dict[int, None] = {}
        self._jobs: tuple[JobicyJob, ...] = ()
        self._unavailable = False

    def _get(self, suffix: str, params: dict) -> object:
        response = httpx.get(
            ENDPOINT + suffix, params=params, headers={"Accept": "application/json"},
            timeout=8, trust_env=False,
        )
        if response.status_code in (429, 503):
            delay = _retry_delay(
                response.headers.get("Retry-After", "").strip(),
                datetime.fromtimestamp(time(), UTC),
            )
            self._next_request = max(self._next_request, monotonic() + delay)
        response.raise_for_status()
        media_type = response.headers.get("Content-Type", "").partition(";")[0]
        if media_type.strip().lower() != "application/json":
            raise ValueError("expected a Jobicy JSON response")
        return response.json()

    def _refresh(self) -> None:
        self._next_request = monotonic() + REFRESH_INTERVAL
        self._unavailable = False
        try:
            payload = self._get("", {"count": 20, "geo": "argentina"})
            jobs = preview_jobs(payload, now=datetime.fromtimestamp(time(), UTC))[:20]
        except (httpx.HTTPError, ValueError):
            self._unavailable = True
            return
        statuses = {}
        if jobs:
            ids = ",".join(str(job.id) for job in jobs)
            try:
                for row in _response_jobs(self._get("/status", {"ids": ids})):
                    if (
                        isinstance(row, dict) and type(row.get("id")) is int
                        and row.get("status") in ("active", "closed", "unknown")
                    ):
                        # An explicit closure takes precedence over a conflicting duplicate.
                        if statuses.get(row["id"]) != "closed":
                            statuses[row["id"]] = row["status"]
            except (httpx.HTTPError, ValueError):
                self._unavailable = True
        # Remember closures even when an ID rotates off the public page.
        for job in jobs:
            status = statuses.get(job.id)
            if status == "active":
                self._closed.pop(job.id, None)
            elif status == "closed" or job.id in self._closed:
                self._closed.pop(job.id, None)
                self._closed[job.id] = None
        while len(self._closed) > 2048:
            del self._closed[next(iter(self._closed))]
        self._jobs = tuple(
            replace(job, status="closed" if job.id in self._closed else statuses.get(job.id, "unknown"))
            for job in jobs
        )

    def snapshot(self, *, local_links=()) -> JobicySnapshot:
        """Return non-closed jobs with exact links and explicit availability."""
        with self._lock:
            if monotonic() >= self._next_request:
                self._refresh()
            now = datetime.fromtimestamp(time(), UTC)
            links = set(local_links)
            jobs = tuple(
                replace(job, status="unknown") if self._unavailable and job.status == "active" else job
                for job in self._jobs
                if job.status != "closed" and job.url not in links
                and (job.expires_at is None or job.expires_at > now)
            )
            return JobicySnapshot(jobs, self._unavailable)
