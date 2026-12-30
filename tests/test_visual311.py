"""Template, consistency, UX simplification, and contract tests for JobBot 3.1.1."""

from __future__ import annotations

import json
import re
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from jobbot.cit import search_web, web as cit_web
from jobbot.cit.store import Store

ORIGIN = "http://127.0.0.1:8766"
HEADERS = {"Origin": ORIGIN}


def _seed(tmp_path: Path, *, vacancy_count: int = 2, long_names: bool = False):
    cit_db = tmp_path / "cit.db"
    catalog_db = tmp_path / "catalog.db"
    store = Store(cit_db)
    store.init()
    now = 1750000000000000
    if vacancy_count > 0:
        with store.connect() as db:
            db.execute(
                "INSERT INTO cit_posts(id,url,published,updated,ready) VALUES('p1','https://cit.example/p1',?,?,1)",
                (now, now),
            )
            role = (
                "Reposición, orientación y atención integral al público en sucursales de cercanía "
                + "PuestoSintético" * 10
                if long_names
                else "Cajera"
            )
            employer = (
                "Asociación Regional de Comerciantes Independientes de la Costa Atlántica Unidad 000 "
                + "EmpresaSintética" * 10
                if long_names
                else "Faro Demo"
            )
            db.execute(
                """INSERT INTO cit_notices(
                    id,fingerprint,text,role,employer,profile,email,phone,whatsapp,
                    address,subject,evidence,reason,actionable,physical_only,phone_only,
                    section_override,discarded,email_hint,historical,discovered
                ) VALUES(1,'fp-1',?,?,?,'CV_Caja_Reposicion','rrhh@faro.example','',0,'','','Evidencia sintética',
                    'Con correo',1,0,0,NULL,0,'',0,?)""",
                (f"Buscamos {role}", role, employer, now),
            )
            db.execute(
                "INSERT INTO cit_post_notices(post_id,notice_id,image_url) VALUES('p1',1,'')"
            )
    with closing(sqlite3.connect(catalog_db)) as db, db:
        db.execute(
            "CREATE TABLE empresas(nombre,fuente,ubicacion,evidencia_scraping,fecha_scraping,dominio)"
        )
        for i in range(max(0, vacancy_count - 1)):
            title = f"Atención al cliente {i}" if not long_names else f"Atención integral y gestión operativa turno rotativo {i}"
            company = f"Comercio Demo {i}" if not long_names else f"Cooperativa de Servicios Comerciales de Mar del Plata SRL {i}"
            db.execute(
                "INSERT INTO empresas VALUES(?,?,?,?,?,?)",
                (
                    company,
                    "web" if i % 2 == 0 else "aticma",
                    "Mar del Plata",
                    json.dumps(
                        {
                            "evidencia": {
                                "vacantes": [
                                    {
                                        "title": title,
                                        "reference": f"REF-{i}",
                                        "shift": "Parcial" if i % 2 == 0 else "",
                                        "requirements": ["Secundario completo"] if i % 2 == 0 else [],
                                        "evidence": f"Descripción sintética {i}" if i % 3 else "",
                                        "source_url": f"https://demo.example/{i}",
                                    }
                                ]
                            }
                        }
                    ),
                    "2026-12-20",
                    f"demo-{i}.example",
                ),
            )
        if vacancy_count > 0:
            db.execute(
                "INSERT INTO empresas VALUES(?,?,?,?,?,?)",
                ("Horizonte Demo SRL", "aticma", "Mar del Plata", json.dumps({"vacantes": []}), "2026-12-19", "horizonte.example"),
            )
    return store, cit_db, catalog_db


def _sidebar_links(html: str) -> list[str]:
    match = re.search(r'<aside class="rail">(.*?)</aside>', html, re.S)
    assert match, "Unified sidebar shell missing"
    return re.findall(r'<a href="([^"]+)"[^>]*>.*?</a>', match.group(1), re.S)


def _nav_labels(html: str) -> list[str]:
    match = re.search(r'<aside class="rail">.*?<nav[^>]*>(.*?)</nav>', html, re.S)
    assert match, "Sidebar nav missing"
    raw = re.findall(r'<a[^>]*>(.*?)</a>', match.group(1), re.S)
    return [re.sub(r"<[^>]+>", "", item).strip().lstrip("◈⌕★≡◫⚙▤▦⌁").strip() for item in raw]


def _extract_csrf(html: str) -> str:
    for marker in ('name="csrf" value="', 'name="token" value="'):
        if marker in html:
            return html.split(marker, 1)[1].split('"', 1)[0]
    raise AssertionError("No CSRF token found")


def test_unified_workspace_and_cit_consistency(tmp_path: Path, monkeypatch):
    store, cit_db, catalog_db = _seed(tmp_path, vacancy_count=3)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.delenv("JOBBOT_SEARCH_SOURCES", raising=False)
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)

    expected_labels = ["Panel general", "Explorar", "Guardadas", "Postulaciones", "Mis CV", "Fuentes", "Configuración"]
    route_active = [
        ("/inicio", "/inicio"),
        ("/buscar", "/buscar"),
        ("/buscar?section=companies", "/buscar"),
        ("/guardadas", "/guardadas"),
        ("/seguimiento", "/seguimiento"),
        ("/curriculums", "/curriculums"),
        ("/configuracion", "/configuracion"),
        ("/fuentes", "/fuentes"),
        ("/", "/seguimiento"),
        ("/telefono", "/seguimiento"),
        ("/presenciales", "/seguimiento"),
        ("/historial", "/seguimiento"),
        ("/descartados", "/seguimiento"),
        ("/avisos/1", "/seguimiento"),
    ]
    crumbs = {
        "/buscar?section=companies": "Explorar / Empresas",
        "/curriculums": "Mis CV",
        "/configuracion": "Configuración",
        "/fuentes": "Configuración / Fuentes",
        "/telefono": "Postulaciones / Teléfono",
    }
    with TestClient(app, base_url=ORIGIN) as client:
        for path, active_href in route_active:
            resp = client.get(path)
            assert resp.status_code == 200, f"{path} returned {resp.status_code}"
            html = resp.text
            nonce = re.search(r'<script nonce="([^"]+)">', html)
            assert nonce and f"script-src 'nonce-{nonce[1]}'" in resp.headers["content-security-policy"], path
            assert _nav_labels(html) == expected_labels, f"Wrong nav on {path}"
            assert "Bandeja CIT" not in html.split("</aside>")[0]
            assert "BANDEJA CIT" not in html.split("</aside>")[0]
            assert "· T.E.R.O · INVARIANT</title>" in html
            assert 'rel="icon" type="image/svg+xml" href="/static/tero/isotipo.svg"' in html
            assert 'src="/static/tero/logo-horizontal.svg"' in html
            assert 'src="/static/tero/isotipo.svg"' in html
            assert "///</b> INVARIANT" in html
            assert "JOB<em>BOT</em>" not in html
            assert "M5 0h2v1h-2z" not in html
            assert f'href="{active_href}" aria-current="page"' in html, f"{active_href} not active on {path}"
            assert 'class="hero"' not in html
            assert 'class="coast"' not in html
            assert '<em>_</em>' not in html
            assert 'class="mascot-svg"' in html
            assert "#ff783e" in html and "#83d6b0" in html
            assert "img-src 'self'" in resp.headers["content-security-policy"]
            assert "font-src 'self'" in resp.headers["content-security-policy"]
            assert "Saltar al contenido" in html
            assert 'class="mobile"' in html
            if path in crumbs:
                assert f"<strong>{crumbs[path]}</strong>" in html.split('class="crumb"', 1)[1].split("</span>", 1)[0]
            assert "Rastreo activo" not in html
            assert "Pausar rastreo" not in html

        # CIT detail preserves controls and structure
        notice = client.get("/avisos/1").text
        assert "Condiciones y datos" in notice
        assert "Descripción y texto extraído" in notice
        assert "Preparar correo" in notice
        assert "Previsualizar correo" in notice
        assert "Preparar un CV o borrador local nunca registra envío automático." in notice


def test_inicio_and_buscar_share_opportunity_ficha_and_simplify_controls(tmp_path: Path, monkeypatch):
    store, cit_db, catalog_db = _seed(tmp_path, vacancy_count=3)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "cit,web")
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)

    with TestClient(app, base_url=ORIGIN) as client:
        inicio = client.get("/inicio").text
        assert "¿Qué trabajo buscás?" in inicio
        assert "Localidad" in inicio
        assert "Nuevas hoy" in inicio
        assert "De las nuevas, guardadas" in inicio
        assert "Afinidad ≥ 90%" in inicio
        assert 'method="post" action="/buscar/actualizar"' in inicio
        assert 'name="next" value="/inicio?updated=1"' in inicio
        assert 'class="secondary">⌕ Buscar' in inicio
        assert "Últimas oportunidades" in inicio
        assert 'src="/static/tero/tero-pixel.svg"' in inicio
        assert "Accesos rápidos" not in inicio
        # No reminders yet -> Próximas acciones hidden
        assert "Próximas acciones" not in inicio
        # Shared card order & neutral compatibility copy
        for marker in (
            "Ver oportunidad",
            "Condiciones",
            "Descripción",
            "Requisitos",
            "Compatibilidad",
            "La falta de datos no implica rechazo ni probabilidad de selección.",
            "Canal, CV y origen",
        ):
            assert marker in inicio
        assert "compat-pill" in inicio
        assert "score-pill low" not in inicio
        assert inicio.index("Condiciones") < inicio.index("Descripción") < inicio.index("Requisitos") < inicio.index("Canal, CV y origen")

        buscar = client.get("/buscar").text
        assert "Explorar oportunidades" in buscar
        assert '<span class="eyebrow">Explorar</span>' not in buscar
        assert "Vacantes (" in buscar and "Empresas (" in buscar
        assert "Más filtros" in buscar
        assert "Más filtros</summary>" in buscar  # collapsed by default
        assert "Actualizar fuentes locales" in buscar
        assert "compat-pill" in buscar
        assert "La falta de datos no implica rechazo ni probabilidad de selección." in buscar
        assert "Ver diagnóstico →" in buscar or "fuentes#diagnostico" in buscar

        for html in (inicio, buscar):
            assert html.count('href="#opp-detail-pane" data-skip-pane hidden') == 1
            assert html.count('id="opp-detail-pane"') == 1
            assert re.search(r'<aside id="opp-detail-pane"[^>]*tabindex="-1" hidden>', html)
            assert re.search(
                r'<div class="opp-columns">\s*<span>Puesto / empresa<span class="opp-head-location-compact">'
                r' / ubicación</span></span>\s*<span class="opp-head-status">Estado</span>\s*'
                r'<span class="opp-head-location">Ubicación</span>'
                r'<span class="opp-head-score">Afinidad</span><span>Publicado</span>', html,
            )
            pane_header = re.search(r'<header class="opp-detail-head">(.*?)</header>', html, re.S).group(1)
            assert 'href="/preparar?target_id=' in pane_header
            assert "Preparar postulación →" in pane_header

        # Active secondary filter auto-opens Más filtros
        filtered = client.get("/buscar?shift=Parcial").text
        assert re.search(r'<details\b[^>]*\bopen\s*>\s*<summary>Más filtros \(activos\)</summary>', filtered)


def test_postulaciones_tabs_collapsible_manual_and_fuentes_diagnostico(tmp_path: Path, monkeypatch):
    store, cit_db, catalog_db = _seed(tmp_path, vacancy_count=2)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)

    with TestClient(app, base_url=ORIGIN) as client:
        seg = client.get("/seguimiento").text
        for label in ("Por preparar", "Postuladas", "Entrevistas", "Finalizadas", "Archivadas"):
            assert label in seg
        for sec in ('href="/"', 'href="/telefono"', 'href="/presenciales"', 'href="/historial"', 'href="/descartados"'):
            assert sec in seg
        # Manual form collapsed initially
        assert '<details class="disclosure">\n  <summary>+ Alta manual' in seg

        # Error auto-opens manual form
        csrf = _extract_csrf(seg)
        err = client.post(
            "/seguimiento",
            data={"csrf": csrf, "operation_id": "op-err-1", "target_id": "", "kind": "espontanea", "employer": "X Demo", "state": "postulada"},
            headers=HEADERS,
        )
        assert err.status_code == 422
        assert '<details class="disclosure" open>\n  <summary>+ Alta manual' in err.text

        # Fuentes & diagnostico anchor inside Configuración
        fuentes = client.get("/fuentes").text
        assert 'id="diagnostico"' in fuentes
        assert 'href="/configuracion"' in fuentes
        assert 'href="/fuentes" aria-current="page"' in fuentes
        cfg = client.get("/configuracion").text
        assert 'href="/fuentes#diagnostico"' in cfg
        assert "Pesos de compatibilidad (avanzado)" in cfg

        # Preparar keeps direct PDF links alongside collapsible embedded preview
        prep = client.get("/preparar?profile=CV_Caja_Reposicion&role=Cajera&employer=Faro").text
        assert "Abrir PDF ↗" in prep
        assert "Descargar PDF" in prep
        assert "Vista previa incrustada" in prep
        assert "<iframe" in prep


@pytest.mark.parametrize("count,long_names", [(0, False), (2, True), (20, False), (100, False)])
def test_matrix_counts_and_long_names_render_cleanly(tmp_path: Path, monkeypatch, count: int, long_names: bool):
    store, cit_db, catalog_db = _seed(tmp_path, vacancy_count=count, long_names=long_names)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)

    with TestClient(app, base_url=ORIGIN) as client:
        for path in ("/inicio", "/buscar"):
            resp = client.get(path)
            assert resp.status_code == 200
            assert "overflow-wrap: anywhere" in resp.text
            assert "html, body { margin: 0; padding: 0; min-width: 0; overflow-x: hidden }" not in resp.text
        if count == 0:
            assert "Sin vacantes locales todavía" in client.get("/inicio").text
            assert "Todavía no hay avisos locales" in client.get("/buscar").text
        elif count == 100:
            page1 = client.get("/buscar").text
            assert "100 resultados" in page1
            assert "Siguiente →" in page1
            page2 = client.get("/buscar?page=2").text
            assert "2 / 4" in page2
        elif long_names:
            for path in ("/inicio", "/buscar"):
                page = client.get(path)
                html = page.template.render({**page.context, "default_city": "Ciudad Sintética"})
                rail = html.split('<aside class="rail">', 1)[1].split("</aside>", 1)[0]
                assert ("Ciudad Sintética" in rail) == (path == "/buscar")
                assert "/configuracion" in _sidebar_links(html)
                detail_headers = re.findall(r'<header class="opp-detail-head">(.*?)</header>', html, re.S)
                cit_header = next(header for header in detail_headers if "PuestoSintético" in header)
                assert "PuestoSintético" * 10 in cit_header
                assert "EmpresaSintética" * 10 in cit_header
                assert "Vista completa →</a>" in cit_header


def test_standalone_explorar_stays_isolated(tmp_path: Path, monkeypatch):
    _seed(tmp_path, vacancy_count=2)
    monkeypatch.setenv("CIT_DB_PATH", str(tmp_path / "cit.db"))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(tmp_path / "catalog.db"))
    with TestClient(search_web.create_search_app(), base_url=ORIGIN) as client:
        routes = {(r.path, tuple(sorted(r.methods))) for r in client.app.routes}
        assert routes == {
            ("/", ("GET",)),
            ("/buscar", ("GET",)),
            ("/buscar", ("POST",)),
            ("/buscar/actualizar", ("POST",)),
            ("/static/{asset_path:path}", ("GET",)),
        }
        html = client.get("/buscar").text
        assert 'href="/seguimiento"' not in html
        assert 'href="/historial"' not in html
        assert 'href="/avisos/1"' not in html
        assert 'id="fuentes"' in html
        assert "· T.E.R.O · INVARIANT</title>" in html
        assert 'src="/static/tero/logo-horizontal.svg"' in html

        # Strict allowlisted T.E.R.O assets work on standalone search with strict CSP & nosniff
        expected_assets = {
            "/static/tero/logo-horizontal.svg": "image/svg+xml",
            "/static/tero/logo-claro.svg": "image/svg+xml",
            "/static/tero/logo-monocromo.svg": "image/svg+xml",
            "/static/tero/isotipo.svg": "image/svg+xml",
            "/static/tero/isotipo-claro.svg": "image/svg+xml",
            "/static/tero/tero-pixel.svg": "image/svg+xml",
            "/static/fonts/SpaceGrotesk_700Bold.ttf": "font/ttf",
            "/static/fonts/IBMPlexSans_400Regular.ttf": "font/ttf",
            "/static/fonts/IBMPlexSans_700Bold.ttf": "font/ttf",
            "/static/fonts/DMMono_400Regular.ttf": "font/ttf",
            "/static/fonts/space-grotesk-OFL.txt": "text/plain",
            "/static/fonts/ibm-plex-sans-OFL.txt": "text/plain",
            "/static/fonts/dm-mono-OFL.txt": "text/plain",
        }
        for asset_url, mime in expected_assets.items():
            res = client.get(asset_url)
            assert res.status_code == 200, asset_url
            assert res.headers["content-type"].startswith(mime), (asset_url, res.headers["content-type"])
            assert res.headers["x-content-type-options"] == "nosniff"
            assert res.headers["cache-control"] == "no-store"
            assert "default-src 'none'" in res.headers["content-security-policy"]
            assert "script-src" not in res.headers["content-security-policy"]

        # Reject traversal, backslashes, unknown files, wrong methods, and foreign Host
        for bad in (
            "/static/../site.py",
            "/static/tero/../../site.py",
            "/static/tero/unknown.svg",
            "/static/fonts\\DMMono_400Regular.ttf",
            "/static/",
        ):
            assert client.get(bad).status_code == 404, bad
        assert client.post("/static/tero/isotipo.svg", headers=HEADERS).status_code == 405
        assert client.get("/static/tero/isotipo.svg", headers={"Host": "evil.example"}).status_code == 400


def test_opp_quick_save_version_and_state_guards(tmp_path: Path, monkeypatch):
    """opp-quick-save sends version=0 or tr.version, enables Guardar for new/nueva/revisada, protects others."""
    from jobbot.db import tracking as real_tracking
    from jobbot.search import search as real_search

    store, cit_db, catalog_db = _seed(tmp_path, vacancy_count=2)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)

    tid = real_search("cajera", cit_path=cit_db)["items"][0]["target_id"]
    with TestClient(app, base_url=ORIGIN) as client:
        # Unsaved -> Guardar button with version=0
        html = client.get("/buscar?q=cajera").text
        assert 'class="opp-quick-save"' in html
        assert 'name="version" value="0"' in html

        # State revisada (version 1) -> Guardar still enabled with version=1, omits kind/employer/role
        real_tracking.save_tracking(
            tid,
            {"operation_id": "op-rev-1", "kind": "vinculada", "employer": "Faro Demo", "role": "Cajera", "state": "revisada", "notes": "Revisada hoy"},
        )
        html = client.get("/buscar?q=cajera").text
        idx = html.find('class="opp-quick-save"')
        assert idx != -1
        form = html[html.rfind("<form", 0, idx) : html.find("</form>", idx) + 7]
        assert 'name="version" value="1"' in form
        assert 'name="kind"' not in form
        assert 'name="employer"' not in form
        assert 'name="role"' not in form

        # State postulada -> Guardar button hidden (protected from downgrade)
        real_tracking.save_tracking(
            tid,
            {"operation_id": "op-post-1", "version": 1, "state": "postulada", "applied_on": "2026-12-27", "channel": "Correo"},
        )
        html = client.get("/buscar?q=cajera").text
        assert 'class="opp-quick-save"' not in html
        assert 'name="state"' not in html


def test_inicio_simplification_activas_link_and_reminders_layout(tmp_path: Path, monkeypatch):
    """Inicio shows one source warning and keeps its split pane with reminders."""
    from jobbot.db import tracking as real_tracking
    from jobbot.search import search as real_search

    store, cit_db, catalog_db = _seed(tmp_path, vacancy_count=2)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "CIT")
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)

    with TestClient(app, base_url=ORIGIN) as client:
        html = client.get("/inicio").text
        assert "Buscá oportunidades locales, guardalas y prepará tu CV" not in html
        assert 'href="/seguimiento"' in html
        assert 'class="grid-2"' not in html
        assert "Canales y vistas secundarias" in html
        tail = html.split("Canales y vistas secundarias", 1)[1]
        for main_href in ('href="/inicio"', 'href="/buscar"', 'href="/guardadas"', 'href="/seguimiento"', 'href="/curriculums"', 'href="/configuracion"'):
            assert main_href not in tail
        assert html.count('class="notice-diag"') == 1
        assert 'href="/fuentes#diagnostico"' in html
        assert html.count("Resumen parcial: fuentes incompletas") == 1

        # Reminders follow the same list and detail workspace.
        tid = real_search("cajera", cit_path=cit_db)["items"][0]["target_id"]
        real_tracking.save_tracking(
            tid,
            {"operation_id": "op-rem-311", "kind": "vinculada", "employer": "Faro Demo", "role": "Cajera", "state": "guardada", "reminder": "2027-01-05", "next_action": "Seguimiento"},
        )
        html_rem = client.get("/inicio").text
        assert html_rem.index('data-detail-pane') < html_rem.index('id="proximas-acciones"')
        assert "Próximas acciones" in html_rem
        assert "2027-01-05" in html_rem

        # Seguimiento marks state=activas active
        act = client.get("/seguimiento?state=activas").text
        assert 'href="/seguimiento?state=activas" aria-current="page"' in act


@pytest.mark.parametrize(
    ("warnings", "available", "sources_partial", "expected_value", "expected_flag"),
    [
        ([], True, False, "0", ""),
        (["Una fuente quedó sin lectura."], True, True, "0", ""),
        (["No se pudo leer el perfil local."], True, False, "0", ""),
        (["No se pudo leer el índice de búsqueda local."], False, True, "—", "Sin dato"),
        ([], False, False, "—", "Sin dato"),
    ],
)
def test_inicio_distinguishes_zero_partial_and_unavailable(
    tmp_path, monkeypatch, warnings, available, sources_partial, expected_value, expected_flag,
):
    store, cit_db, catalog_db = _seed(tmp_path, vacancy_count=0)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))

    def snapshot(**kwargs):
        return {
            "items": [], "jobs": 0, "companies": 0, "sources": 0,
            "warnings": warnings, "search_available": available, "sources_partial": sources_partial, "states": {},
        }

    monkeypatch.setattr(cit_web, "call_search", snapshot)
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False, tracking_db=catalog_db)
    with TestClient(app, base_url=ORIGIN) as client:
        html = client.get("/inicio").text
    summary = html.split('class="daily-metrics"', 1)[1].split("</section>", 1)[0]
    new_today = summary.split("Nuevas hoy", 1)[1].split("</a>", 1)[0]
    assert re.findall(r'<strong class="opp-toggle-sr">([^<]+)</strong>', new_today) == [expected_value]
    assert re.findall(r'<small>([^<]+)</small>', new_today) == ([expected_flag] if expected_flag else [])
    assert ('class="led-display" aria-hidden="true"' in new_today) is available
    assert html.count("Resumen parcial: fuentes incompletas.") == int(available and sources_partial)
    assert ('aria-describedby="daily-impact"' in html) is (available and sources_partial)
    assert html.count('class="notice-details"') == 1
    bar = html.split('<header class="bar">', 1)[1].split("</header>", 1)[0]
    assert "Modo local" in bar and 'class="status-dot warn"' not in bar
    assert 'class="rail-mascot-box"' not in html
    assert "Confirmación manual antes de enviar" in html
    assert html.count('class="notice-diag"') == 1
    if warnings:
        assert html.count(warnings[0]) == 1
        before_notice, notice = html.split('class="notice-details"', 1)
        assert warnings[0] not in before_notice
        summary, expanded = notice.split("</summary>", 1)
        assert 'class="notice-impact"' in summary
        assert warnings[0] not in summary
        assert warnings[0] in expanded.split("</details>", 1)[0]
    if not available and not warnings:
        assert "Motivo no informado" in html



@pytest.mark.parametrize(
    ("missing_date", "sources_partial", "tracking_failed", "expected_partial"),
    [
        (False, False, False, ""),
        (True, False, False, "Resumen parcial: avisos sin fecha."),
        (True, True, True, "Resumen parcial: fuentes incompletas y avisos sin fecha."),
    ],
)
def test_panel_uses_five_recent_opportunities_and_daily_counts(
    tmp_path, monkeypatch, missing_date, sources_partial, tracking_failed, expected_partial,
):
    from datetime import datetime

    store, cit_db, catalog_db = _seed(tmp_path, vacancy_count=1)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    today = datetime.now(cit_web._ZONE).date().isoformat()
    snapshot = cit_web.call_search(params={"q": ""}, hide_expired=False, cit_path=cit_db, tracking_db=catalog_db)
    base = snapshot["items"][0]
    snapshot["items"] = [
        {
            **base, "target_id": f"demo-{i}", "role": f"Sintética {i}",
            "first_published": today if i < 4 else "" if missing_date and i == 4 else "2025-06-01",
            "status": "Vigente", "score": (90, 89, 96, None, 99, 99)[i],
        }
        for i in range(6)
    ]
    snapshot["warnings"] = ["Una fuente quedó sin lectura."] if sources_partial else []
    snapshot["sources_partial"] = sources_partial

    def date_search(**kwargs):
        assert kwargs["sort"] == "date"
        return snapshot

    monkeypatch.setattr(cit_web, "call_search", date_search)
    tracked = [
        {"target_id": "demo-1", "state": "guardada"},
        {"target_id": "demo-4", "state": "guardada"},
    ]
    tracking_result = (None, "No se pudo leer el seguimiento local.") if tracking_failed else (tracked, None)
    monkeypatch.setattr(cit_web, "read_tracking_safe", lambda **_: tracking_result)
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False, tracking_db=catalog_db)
    with TestClient(app, base_url=ORIGIN) as client:
        page = client.get("/inicio")
    assert page.status_code == 200
    assert [value for _, _, value, _ in page.context["metrics"]] == [4, 2, None if tracking_failed else 1]
    assert [partial for _, _, _, partial in page.context["metrics"]] == [False, True, False]
    assert page.text.count("Parcial: faltan puntajes") == 1
    assert page.text.count("Resumen parcial:") == int(bool(expected_partial))
    if expected_partial:
        assert expected_partial in page.text
        assert 'aria-describedby="daily-impact"' in page.text
    saved_today = page.text.split("De las nuevas, guardadas", 1)[1].split("</a>", 1)[0]
    assert ("Sin dato" in saved_today) is tracking_failed
    assert re.findall(r'data-target-id="demo-(\d)"', page.text) == ["0", "1", "2", "3", "4"]
    assert ('aria-label="Quitar de guardadas: Sintética 1"' in page.text) is (not tracking_failed)


def test_daily_links_show_exact_rows_across_pages(tmp_path, monkeypatch):
    from datetime import datetime, timedelta

    from jobbot.db.tracking import save_tracking
    from jobbot.ranking import rank

    store, cit_db, catalog_db = _seed(tmp_path, vacancy_count=0)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    today = datetime.now(cit_web._ZONE).date()
    yesterday = (today - timedelta(days=1)).isoformat()
    vacancies = [
        {"title": f"Operario {i}", "reference": f"DEMO-{i}", "published": today.isoformat()}
        for i in range(27)
    ]
    vacancies += [
        {"title": "Aviso de ayer", "published": yesterday},
        {"title": "Aviso vencido", "published": today.isoformat(), "validThrough": yesterday},
        {"title": "Aviso sin fecha"},
        {"title": "Fuera de localidad", "published": today.isoformat(), "location": "Rosario"},
    ]
    with closing(sqlite3.connect(catalog_db)) as db, db:
        db.execute(
            "INSERT INTO empresas VALUES(?,?,?,?,?,?)",
            ("Fábrica Demo", "web", "Mar del Plata", json.dumps({"vacantes": vacancies}), yesterday, "demo.example"),
        )
        # Same opportunity as today's re-publication, opened one day earlier.
        db.execute(
            "INSERT INTO empresas VALUES(?,?,?,?,?,?)",
            ("Fábrica Demo", "aticma", "Mar del Plata",
             json.dumps({"vacantes": [{**vacancies[26], "published": yesterday}]}), yesterday, "other.example"),
        )

    def controlled_rank(item, profile):
        result = rank(item, profile)
        return {**result, "score": {"Operario 0": 90, "Operario 1": 89, "Operario 2": None}.get(item["role"], 95)}

    monkeypatch.setattr("jobbot.ranking.rank", controlled_rank)
    snapshot = cit_web.call_search(params={"city": ""}, hide_expired=False, cit_path=cit_db, tracking_db=catalog_db)
    ids = {item["role"]: item["target_id"] for item in snapshot["items"]}
    republication = next(item for item in snapshot["items"] if item["role"] == "Operario 26")
    assert republication["first_published"] == yesterday and republication["published"] == today.isoformat()
    for role, state, favorite in (
        ("Operario 1", "guardada", False), ("Operario 2", "nueva", True),
        ("Operario 3", "por_preparar", False), ("Aviso de ayer", "guardada", True),
        ("Operario 26", "guardada", True),
    ):
        save_tracking(
            ids[role], {"operation_id": role, "role": role, "state": state, "favorite": favorite},
            db_path=catalog_db,
        )

    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False, tracking_db=catalog_db)
    with TestClient(app, base_url=ORIGIN) as client:
        dashboard = client.get("/inicio")
        new_roles = {f"Operario {i}" for i in range(26)}
        expected = (new_roles, new_roles - {"Operario 1", "Operario 2"}, {"Operario 1", "Operario 2", "Operario 3"})
        for (href, _, count, _), roles in zip(dashboard.context["metrics"], expected, strict=True):
            assert href.replace("&", "&amp;") in dashboard.text
            destination = client.get(href)
            assert destination.context["total"] == count == len(roles)
            assert destination.context["filtered_counts"]["jobs"] == count
            assert today.strftime("%d/%m/%Y") in destination.text
            rows = list(destination.context["rows"])
            if destination.context["pages"] > 1:
                rows.extend(client.get(destination.context["link"](page=2)).context["rows"])
            assert {row["target_id"] for row in rows} == {ids[role] for role in roles}
        assert client.get("/buscar?daily=affinity&published_on=2026-02-30").status_code == 400


def test_opportunity_card_filters_unsafe_urls_and_contextual_channel_actions(tmp_path: Path, monkeypatch):
    """Card never emits javascript:/data: links and shows contextual action without sending."""
    store, cit_db, catalog_db = _seed(tmp_path, vacancy_count=1)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)

    def fake_search(*_args, **_kwargs):
        return {
            "items": [
                {
                    "role": "Soporte",
                    "employer": "Puerto Safe",
                    "location": "Mar del Plata",
                    "sources": ["ATICMA"],
                    "status": "Vigente",
                    "channels": ["Formulario"],
                    "shift": "Completa",
                    "profile": "CV_Soporte_IT",
                    "profiles": ["CV_Soporte_IT"],
                    "published": "2026-12-27",
                    "detected": "2026-12-27",
                    "days": 0,
                    "review": False,
                    "notice_id": None,
                    "application_status": "",
                    "target_id": "vac-safe-1",
                    "score": 80,
                    "reasons": [],
                    "tracking": {},
                    "origins": [
                        {
                            "source": "ATICMA",
                            "reference": "A-1",
                            "published": "2026-12-27",
                            "detected": "2026-12-27",
                            "modality": "Presencial",
                            "until": "",
                            "requirements": [],
                            "evidence": "Vacante con formulario",
                            "url": "javascript:alert(1)",
                            "form": "https://puerto.example/form",
                            "other_urls": ["data:text/html,<script>x</script>"],
                        }
                    ],
                }
            ],
            "warnings": [],
            "states": {},
            "total": 1,
            "jobs": 1,
            "companies": 0,
            "sources": 1,
        }

    monkeypatch.setattr(search_web, "search", fake_search)
    with TestClient(app, base_url=ORIGIN) as client:
        html = client.get("/buscar").text
        assert "javascript:alert" not in html
        assert "data:text/html" not in html
        assert 'href="https://puerto.example/form"' in html
        assert 'rel="noopener noreferrer"' in html
        assert "Preparar postulación →" in html
        assert "channel=Formulario" in html


def test_cit_keeps_original_title_if_review_has_no_match(tmp_path, monkeypatch):
    store, cit_db, catalog_db = _seed(tmp_path, vacancy_count=1)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    with store.connect() as db:
        db.execute("UPDATE cit_notices SET role='Caja de temporada', text='Aviso sin título' WHERE id=1")
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)
    with TestClient(app, base_url=ORIGIN) as client:
        page = client.get("/avisos/1")
        assert page.status_code == 200
        assert "<h1>Caja de temporada" in page.text
        assert "SMTP_USER" not in page.text
