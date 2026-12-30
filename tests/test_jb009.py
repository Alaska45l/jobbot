"""Inicio links directly to the first due reminder with a valid detail."""

import json
import re
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta
from html import unescape
from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi.testclient import TestClient

from jobbot.cit import web
from jobbot.db.tracking import save_tracking
from tests.test_visual311 import ORIGIN, _seed


@pytest.fixture
def home(tmp_path, monkeypatch):
    store, cit_db, catalog_db = _seed(tmp_path, vacancy_count=1)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "CIT")
    app = web.create_app(store, frozenset(), port=8766, start_workers=False)
    with TestClient(app, base_url=ORIGIN) as client:
        yield client, catalog_db


def _save(db, suffix, days):
    today = datetime.now(web._ZONE).date()
    return save_tracking(
        f"vac-demo-{suffix}",
        {
            "operation_id": f"jb009-{suffix}",
            "state": "guardada",
            "role": f"Puesto ficticio {suffix}",
            "employer": "Empresa de prueba",
            "reminder": (today + timedelta(days=days)).isoformat(),
        },
        db_path=db,
    )


def _shortcut(html):
    return [
        unescape(url)
        for url in re.findall(r'<a[^>]+href="([^"]+)">Retomar recordatorio →</a>', html)
    ]


@pytest.mark.parametrize("oldest", [-2, 0])
def test_inicio_resume_due_reminder_and_return(home, oldest):
    client, db = home
    _save(db, "later", 1 if oldest == 0 else 0)
    selected = _save(db, "selected", oldest)
    _save(db, "future", 3)
    page = client.get("/inicio")
    assert page.status_code == 200
    html = page.text
    header, reminders = html.split('<aside id="proximas-acciones"', 1)
    assert 'href="#proximas-acciones">Próximas acciones (3)' in header
    assert 'href="/seguimiento">Ver todas' in reminders

    row_anchor = "rem-opp-vac-demo-selected"
    first_row = reminders.split('class="list-row"', 2)[1]
    assert f'id="{row_anchor}"' in first_row
    original_url = unescape(re.search(r'<a[^>]+href="([^"]+)">Abrir</a>', first_row)[1])
    original_detail = client.get(original_url)
    assert original_detail.status_code == 200
    assert "Puesto ficticio selected" in original_detail.text
    query = parse_qs(urlsplit(original_url).query)
    assert query == {"target_id": [selected["target_id"]], "return_to": [f"/inicio#{row_anchor}"]}
    assert len(urls := _shortcut(header)) == 1
    shortcut = urlsplit(urls[0])
    assert shortcut.path == urlsplit(original_url).path
    assert parse_qs(shortcut.query) == query
    detail = client.get(urls[0])
    assert detail.status_code == 200
    assert "Puesto ficticio selected" in detail.text
    back = re.search(r'<a class="back-link" href="([^"]+)">', detail.text)[1]
    assert back == f"/inicio#{row_anchor}"
    assert f'id="{row_anchor}"' in client.get(back).text


@pytest.mark.parametrize("days", [None, 1])
def test_inicio_keeps_previous_flow_for_empty_or_future(home, days):
    client, db = home
    if days is not None:
        _save(db, "future", days)
    html = client.get("/inicio").text
    assert not _shortcut(html)
    assert ('href="#proximas-acciones"' in html) == (days is not None)
    assert ('id="proximas-acciones"' in html) == (days is not None)


def test_inicio_skips_unusable_legacy_destinations(home):
    client, db = home
    for index in range(6):
        record = _save(db, str(index), -2)
        # A legacy snapshot can still be read even when its detail URL is unusable.
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute(
                "UPDATE jobbot_tracking SET data=? WHERE target_id=?",
                (json.dumps({**record, "target_id": f"{index}-" + "x" * 240}), record["target_id"]),
            )
    selected = _save(db, "due", 0)
    html = client.get("/inicio").text
    assert 'href="#proximas-acciones">Próximas acciones (7)' in html
    assert len(urls := _shortcut(html)) == 1
    query = parse_qs(urlsplit(urls[0]).query)
    assert query == {"target_id": [selected["target_id"]], "return_to": ["/inicio#proximas-acciones"]}
    assert "Puesto ficticio due" in client.get(urls[0]).text
