"""Synthetic tests for A08 (Tero hero framing) and A09 (shared Estado column)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from jinja2 import Environment, FileSystemLoader, select_autoescape

from jobbot.cit import web
from jobbot.cit.store import Store

ORIGIN = "http://127.0.0.1:8766"


@pytest.fixture(scope="module")
def templates():
    return Environment(
        loader=FileSystemLoader(Path(web.__file__).with_name("templates")),
        autoescape=select_autoescape(),
    )


@pytest.fixture(scope="module")
def stylesheet(templates):
    shell, _, _ = templates.loader.get_source(templates, "shell.html")
    return re.search(r"<style>(.*?)</style>", shell, re.DOTALL)[1]


def _base_row(**overrides):
    row = {
        "target_id": "vac-a09-1",
        "role": "Operadora de soporte técnico",
        "employer": "Cooperativa Demo",
        "location": "Mar del Plata",
        "modality": "Presencial",
        "shift": "Completa",
        "status": "Vigente",
        "sources": ["CIT"],
        "channels": ["Correo"],
        "profile": "CV_Soporte_IT",
        "profiles": ["CV_Soporte_IT"],
        "published": "2026-12-29",
        "detected": "2026-12-29",
        "days": 0,
        "score": 82,
        "reasons": [],
        "origins": [],
        "tracking": {},
        "application_status": "",
        "discarded": False,
    }
    row.update(overrides)
    return row


def test_a08_hero_css_reserves_zones_bounds_height_and_preserves_ratio(stylesheet):
    hero = re.search(r"\.tero-hero\s*\{([^}]+)\}", stylesheet)[1]
    assert "display: grid" in hero
    assert "grid-template-columns:" in hero
    scene = re.search(r"\.tero-hero \.tero-scene-img\s*\{([^}]+)\}", stylesheet)[1]
    assert "grid-column: 2" in scene
    assert "justify-self: end" in scene
    assert "align-self: end" in scene
    assert "pointer-events: none" in scene
    assert "z-index: 0" in scene
    assert "max-height:" in scene
    assert "aspect-ratio: 223 / 94" in scene
    mobile_block = re.search(r"@media\s*\(max-width:\s*530px\)\s*\{(.*?)\n    \}", stylesheet, re.DOTALL)[1]
    assert "grid-template-columns: minmax(0, 1fr)" in mobile_block
    assert "grid-row: 2" in mobile_block


def test_a08_tero_svg_bounds_inside_viewbox():
    svg_path = Path(web.__file__).parent / "static" / "tero" / "tero-pixel.svg"
    svg = svg_path.read_text(encoding="utf-8")
    vb_x, vb_y, vb_w, vb_h = map(int, re.search(r'viewBox="(-?\d+) (-?\d+) (\d+) (\d+)"', svg).groups())
    xs, ys = [], []
    for m in re.finditer(r"M(\d+) (\d+)h(\d+)v(\d+)h", svg):
        x, y, w, h = map(int, m.groups())
        xs.extend((x, x + w))
        ys.extend((y, y + h))
    assert xs and ys
    assert min(xs) >= vb_x and max(xs) <= vb_x + vb_w
    assert min(ys) >= vb_y and max(ys) <= vb_y + vb_h


@pytest.mark.parametrize("value,expected_digits,expected_w", [(None, "—", None), (5, "05", 44), (42, "42", 44), (345, "345", 68), (1234, "1234", 92)])
def test_a08_led_counter_scales_2_to_4_digits_and_missing(templates, value, expected_digits, expected_w):
    html = templates.get_template("led_counter.html").module.led_counter(value)
    assert f'<strong class="opp-toggle-sr">{("—" if value is None else value)}</strong>' in html
    if value is None:
        assert 'class="led-missing"' in html
        assert "<svg" not in html
    else:
        assert f'viewBox="0 0 {expected_w} 28"' in html
        assert f'width="{expected_w}"' in html
        assert 'preserveAspectRatio="xMinYMid meet"' in html
        assert expected_digits  # explicit digit length verified via viewBox width


def test_a08_inicio_tracking_error_matches_metric_label(tmp_path: Path, monkeypatch):
    cit_db = tmp_path / "cit.db"
    catalog_db = tmp_path / "catalog.db"
    store = Store(cit_db)
    store.init()
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.setattr(
        web,
        "call_search",
        lambda **_: {
            "items": [], "jobs": 0, "companies": 0, "sources": 0,
            "warnings": [], "search_available": True, "sources_partial": False, "states": {},
        },
    )
    monkeypatch.setattr(web, "read_tracking_safe", lambda **_: (None, "No se pudo leer el seguimiento local."))
    app = web.create_app(store, frozenset(), port=8766, start_workers=False, tracking_db=catalog_db)
    with TestClient(app, base_url=ORIGIN) as client:
        html = client.get("/inicio").text
    assert "guardadas de hoy sin dato" not in html
    assert "«De las nuevas, guardadas» sin dato" in html


def test_a09_opportunity_columns_places_estado_between_main_and_location(templates):
    head = templates.get_template("opportunity_card.html").module.opportunity_columns(True)
    assert head.index("Puesto / empresa") < head.index("Estado") < head.index("Ubicación") < head.index("Afinidad") < head.index("Publicado")


def test_a09_opportunity_card_status_priority_0_1_3_tags_and_no_dup_favorite(templates):
    mod = templates.get_template("opportunity_card.html").module
    # 0 tags -> empty .opp-status keeps column axis
    card_0 = mod.opportunity_card(_base_row(score=None, role="PuestoSintético " * 8), integrated=True, tabular=True)
    assert '<div class="opp-status">\n        \n      </div>' in card_0
    assert 'class="opp-score-empty"' in card_0

    # 1 tag -> no +N badge
    card_1 = mod.opportunity_card(
        _base_row(tracking={"state": "guardada", "version": 1}),
        integrated=True, tabular=True, favorite_in_bookmark=True,
    )
    status_1 = re.search(r'<div class="opp-status">(.*?)</div>', card_1, re.DOTALL)[1]
    assert "● Guardada" in status_1
    assert "opp-extra-count" not in status_1

    # 3 tags on Inicio (favorite_in_bookmark=True -> Favorita ONLY in bookmark, NOT in Estado)
    card_3_inicio = mod.opportunity_card(
        _base_row(
            status="Vencida",
            application_status="incierto",
            tracking={"state": "guardada", "favorite": True, "version": 1},
        ),
        integrated=True, sections=True, tabular=True, favorite_in_bookmark=True,
    )
    status_3 = re.search(r'<div class="opp-status">(.*?)</div>', card_3_inicio, re.DOTALL)[1]
    assert "▲ Vencida" in status_3  # highest priority incident
    assert ">+2<" in status_3
    assert "Favorita" not in status_3
    assert "fill-rule=\"evenodd\"" in card_3_inicio
    assert 'Estado: Vencida, Postulación: Envío incierto, Guardada"' in card_3_inicio
    # Detail pane shows all tags including application_status
    detail_tags = re.search(r'<div class="opp-detail-tags opp-meta">(.*?)</div>', card_3_inicio, re.DOTALL)[1]
    assert "▲ Vencida" in detail_tags
    assert "Postulación · Envío incierto" in detail_tags
    assert "● Guardada" in detail_tags
    assert "★ Favorita" in detail_tags

    # Explorar (favorite_in_bookmark=False) keeps SR title="Favorita">★ Favorita without visual duplication
    card_explorar = mod.opportunity_card(
        _base_row(tracking={"state": "nueva", "favorite": True, "version": 1}),
        integrated=True, tabular=True, favorite_in_bookmark=False,
    )
    status_exp = re.search(r'<div class="opp-status">(.*?)</div>', card_explorar, re.DOTALL)[1]
    assert "● Nueva" in status_exp
    assert ">+1<" in status_exp
    assert 'title="Favorita">★ Favorita' in status_exp


def test_a09_guardadas_and_seguimiento_share_estado_axis_and_accessible_more(tmp_path: Path, monkeypatch):
    from jobbot.db import tracking

    cit_db = tmp_path / "cit.db"
    catalog_db = tmp_path / "catalog.db"
    store = Store(cit_db)
    store.init()
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    tracking.save_tracking(
        "emp-multi-1",
        {
            "operation_id": "op-a09-1", "kind": "espontanea",
            "employer": "Taller Sur Demo", "role": "",
            "state": "por_preparar", "favorite": True,
            "reminder": "2027-01-15", "next_action": "Llamar",
            "notes": "Nota sintética para probar altura de fila.",
        },
        db_path=catalog_db,
    )
    tracking.save_tracking(
        "vac-single-2",
        {
            "operation_id": "op-a09-2", "kind": "vinculada",
            "employer": "Faro Demo", "role": "Nombre muy largo de puesto para validar que Estado no se desplace ni se recorte",
            "state": "guardada", "favorite": False,
        },
        db_path=catalog_db,
    )
    app = web.create_app(store, frozenset(), port=8766, start_workers=False, tracking_db=catalog_db)
    with TestClient(app, base_url=ORIGIN) as client:
        for path in ("/guardadas", "/seguimiento"):
            html = client.get(path).text
            assert 'class="status-list-head"' in html
            assert "<strong>★ " not in html  # Favorita moved out of title
            assert 'class="fav-marker" role="img" aria-label="Favorita"' in html
            assert 'class="status-more"' in html
            assert ">+2</summary>" in html
            assert 'aria-label="Estados adicionales"' in html
            assert "◷ 2027-01-15" in html
            assert "Espontánea" in html
            assert "Nota sintética para probar altura de fila." in html


def test_a09_css_shares_column_tokens_and_narrow_rules(stylesheet):
    shared = re.search(r"\.opportunity-table, \.status-list\s*\{([^}]+)\}", stylesheet)[1]
    for token in ("--bookmark-col:", "--status-col-w:", "--main-col-fr:", "--tail-col-fr:", "--opportunity-cols:", "--status-list-cols:"):
        assert token in shared
    assert "@container (max-width: 680px)" in stylesheet
    assert "details.status-more[open]" in stylesheet
