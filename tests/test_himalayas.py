import httpx

from jobbot import himalayas as feed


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
