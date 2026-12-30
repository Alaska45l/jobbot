"""Opt-in local preview of the latest remote jobs explicitly open to Argentina.

Run python -m jobbot.himalayas. No catalogue writes, exports or applications.
API terms: https://himalayas.app/terms §113.
"""
import time
from dataclasses import dataclass
from urllib.parse import urlsplit

import httpx

ENDPOINT = "https://himalayas.app/jobs/api/search?country=AR&exclude_worldwide=true&sort=recent"


@dataclass(frozen=True)
class RemoteJob:
    guid: str
    title: str
    employer: str
    application_link: str
    expiry: int


def _parse(row):
    if not isinstance(row, dict):
        return None
    countries = row.get("locationRestrictions")
    offsets = row.get("timezoneRestrictions")
    if not isinstance(countries, list) or "Argentina" not in countries:
        return None
    if not isinstance(offsets, list) or (offsets and -3 not in offsets):
        return None
    values = [row.get(k) for k in ("guid", "title", "companyName", "applicationLink")]
    if not all(isinstance(v, str) and v.strip() and v.isprintable() for v in values):
        return None
    link = values[-1]
    if not link.startswith("https://himalayas.app/") or " " in link or "\\" in link:
        return None
    if urlsplit(link).path == "/" or type(row.get("expiryDate")) is not int:
        return None
    return RemoteJob(*values, row["expiryDate"])


class Preview:
    """One page per process, with a short cache even on upstream failure."""

    def __init__(self):
        self._next_request = 0
        self._jobs = {}
        self.unavailable = False

    def jobs(self):
        if time.monotonic() >= self._next_request:
            self._next_request = time.monotonic() + 900
            try:
                response = httpx.get(ENDPOINT, timeout=8, trust_env=False)
                response.raise_for_status()
                data = response.json()
                if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
                    raise ValueError
                self._jobs = {job.guid: job for row in data["jobs"] if (job := _parse(row))}
                self.unavailable = False
            except (httpx.HTTPError, ValueError):
                self.unavailable = True
                self._jobs.clear()
        now = time.time()
        self._jobs = {key: job for key, job in self._jobs.items() if job.expiry > now}
        return tuple(self._jobs.values())


def main():
    preview = Preview()
    jobs = preview.jobs()
    print("Himalayas · https://himalayas.app · Remoto desde Argentina · Primera página")
    if preview.unavailable:
        raise SystemExit("Fuente temporalmente no disponible.")
    if not jobs:
        print("Sin avisos compatibles en esta página.")
    for job in jobs:
        print(f"{job.title} · {job.employer}\n{job.application_link}")


if __name__ == "__main__":
    main()
