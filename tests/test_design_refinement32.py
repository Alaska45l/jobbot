"""Synthetic rendering and CSS contract checks for the JobBot 3.2 visual refinement."""

import re
from pathlib import Path
from types import SimpleNamespace

import pytest
from jinja2 import Environment, FileSystemLoader, select_autoescape

from jobbot.cit import web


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


@pytest.mark.parametrize("score", [0, 5, 54, 100, None])
def test_score_and_reason_columns_render_for_list_and_detail(templates, score):
    criterion = "experiencia"
    reason = "Experiencia en atención para equipamiento industrial y gestión de inventario."
    row = {
        "target_id": "vac-synthetic",
        "role": "Operadora de instrumentación industrial y control de procesos",
        "employer": "Cooperativa de Servicios Industriales Demo",
        "profile": "",
        "score": score,
        "reasons": [
            {"criterion": criterion, "status": "cumplido", "detail": reason},
            {"criterion": "horario", "status": "desconocido", "detail": ""},
        ],
    }
    card = templates.get_template("opportunity_card.html").module.opportunity_card(row)
    detail = templates.get_template("opportunity_detail.html").render(
        row=row, found=True, request=SimpleNamespace(state=SimpleNamespace()),
    ).split("</style>", 1)[1]

    for html in (card, detail):
        badges = re.findall(r'<span class="compat-pill(?: high)?"[^>]*>([^<]+)</span>', html)
        assert badges == ([] if score is None else [f"{score}/100"])
        assert re.findall(r'role="columnheader">([^<]+)', html) == ["Estado", "Criterio", "Descripción"]
        assert html.count('role="cell"') == 6
        assert ">Cumplido</span>" in html and ">Sin dato</span>" in html
        assert f">{criterion}</strong>" in html and reason in html
    assert ('class="opp-score-empty"' in card) == (score is None)


def test_score_declares_one_geometry_for_default_high_and_missing(stylesheet):
    tokens = dict(re.findall(r"--([\w-]+):\s*([^;]+);", stylesheet.split("}", 1)[0]))
    geometry = re.search(r"\.compat-pill, \.opp-score-empty\s*\{([^}]+)\}", stylesheet)[1]
    for prop in ("width", "min-width", "max-width"):
        assert re.search(rf"(?:^|;)\s*{prop}:\s*var\(--score-w\)", geometry)
    for prop in ("height", "min-height"):
        assert re.search(rf"(?:^|;)\s*{prop}:\s*var\(--score-h\)", geometry)
    assert "font-variant-numeric: tabular-nums" in geometry
    assert all(int(tokens[name].removesuffix("px")) % 4 == 0 for name in ("score-w", "score-h"))
    high = re.search(r"\.compat-pill\.high\s*\{([^}]+)\}", stylesheet)[1]
    assert not re.search(r"(width|height|padding):", high)


def _luminance(color):
    channels = (int(color[index:index + 2], 16) / 255 for index in (1, 3, 5))
    linear = [v / 12.92 if v <= 0.04045 else ((v + 0.055) / 1.055) ** 2.4 for v in channels]
    return sum(channel * weight for channel, weight in zip(linear, (0.2126, 0.7152, 0.0722)))


@pytest.mark.parametrize(
    "foreground,background,minimum",
    [
        ("ink", "surface-selected-hover", 4.5),
        ("quiet", "surface-selected-hover", 4.5),
        ("link", "surface-selected-hover", 4.5),
        ("orange-text", "surface-selected-hover", 4.5),
        ("placeholder", "input", 4.5),
        ("ink-inverse", "orange", 4.5),
        ("disabled-ink", "disabled-bg", 4.5),
        ("focus-ring", "surface-selected-hover", 3),
        ("orange", "surface-selected", 3),
        ("orange", "active-bg", 4.5),
        ("orange-hover", "active-hover", 4.5),
        ("orange-hover", "surface-selected-hover", 3),
        ("mint", "bg", 4.5),
        ("mint", "surface", 4.5),
        ("meta", "rail", 4.5),
        ("meta", "surface", 4.5),
        ("tero-red", "bg", 4.5),
        ("line-strong", "input", 3),
    ],
)
def test_design_token_contrast(stylesheet, foreground, background, minimum):
    root_block = re.search(r":root\s*\{([^}]*)\}", stylesheet)[1]
    tokens = dict(re.findall(r"--([\w-]+):\s*(#[\da-fA-F]{6});", root_block))
    low, high = sorted((_luminance(tokens[foreground]), _luminance(tokens[background])))
    assert (high + 0.05) / (low + 0.05) >= minimum
