"""Offline acceptance tests. All data is temporary, public-shaped and fictional."""

import asyncio
import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import date
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from jobbot import search_refresh
from jobbot.cit.search_web import create_search_app
from jobbot.matching import matches
from jobbot.search import CITY, UNKNOWN, paths, search

ORIGIN = "http://127.0.0.1:8766"


def populate(cit, catalog):
    with closing(sqlite3.connect(cit)) as db, db:
        db.executescript("""
        CREATE TABLE cit_notices(id,role,employer,profile,text,email,physical_only,discovered);
        INSERT INTO cit_notices VALUES(1,'Cajera','Faro Sur','caja','Ref. FS-21, jornada parcial en Mar del Plata','',1,1750000000000000);
        CREATE TABLE cit_posts(id, published, url, ready);
        INSERT INTO cit_posts VALUES(1,1749000000000000,'https://cit.example/avisos',1);
        CREATE TABLE cit_post_notices(notice_id,post_id);
        INSERT INTO cit_post_notices VALUES(1,1);
        """)
    with closing(sqlite3.connect(catalog)) as db, db:
        db.execute(
            "CREATE TABLE empresas(nombre,fuente,ubicacion,evidencia_scraping,fecha_scraping,dominio)"
        )

        def add(name, source, rows):
            db.execute(
                "INSERT INTO empresas VALUES(?,?,?,?,?,?)",
                (
                    name,
                    source,
                    CITY,
                    json.dumps({"evidencia": {"vacantes": rows}}),
                    "2026-11-01",
                    "sitio.example",
                ),
            )

        add(
            "Faro Sur",
            "web",
            [
                {
                    "title": "Cajera",
                    "reference": "FS-21",
                    "profiles": ["caja"],
                    "email": "prueba@example.invalid",
                    "requirements": ["Experiencia"],
                    "validThrough": "2024-03-10",
                    "source_url": "https://web.example/21",
                },
                {
                    "title": "Atención al cliente",
                    "reference": "FS-22",
                    "profiles": ["atencion"],
                    "email": "prueba@example.invalid",
                    "evidence": "<script>console.log(1)</script>",
                    "source_url": "javascript:alert(1)",
                },
            ],
        )
        add(
            "Puerto Demo",
            "aticma",
            [{"title": "Soporte IT", "form_url": "https://puerto.example/form"}],
        )
        add("Centro Demo", "aticma", [])


@pytest.fixture
def sample(tmp_path, monkeypatch):
    monkeypatch.setenv("CIT_DB_PATH", str(tmp_path / "cit.db"))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(tmp_path / "catalog.db"))
    for name in ("ATICMA_FILE", "JOBBOT_WEB_SITES", "JOBBOT_SEARCH_SOURCES"):
        monkeypatch.delenv(name, raising=False)
    cit, catalog, cache = paths()
    populate(cit, catalog)
    return cit, catalog, cache


def test_cli_and_web_use_identical_readonly_data(sample):
    before = [path.read_bytes() for path in sample[:2]]
    q = "caja, reposición o atencion al cliente"
    cli = subprocess.run(
        [sys.executable, "-m", "jobbot", "search", q, "--json"],
        check=True,
        text=True,
        capture_output=True,
    )
    output = json.loads(cli.stdout)
    with TestClient(create_search_app(), base_url=ORIGIN) as client:
        result = client.get("/buscar", params={"q": q})
        assert result.status_code == 200 and result.context["rows"] == output["items"]
        assert (
            "<script>console" not in result.text
            and "javascript:alert" not in result.text
        )
        assert client.get("/buscar?source=no").status_code == 400
        assert (
            client.get("/buscar", headers={"Host": "other.example"}).status_code == 400
        )
        assert client.post("/buscar/actualizar", data={"token": "x"}).status_code == 403
        assert (
            client.post(
                "/buscar/actualizar", headers={"origin": ORIGIN}, data={"token": "x"}
            ).status_code
            == 403
        )
        assert client.post("/enviar").status_code in (403, 404)
        assert {
            (route.path, tuple(sorted(route.methods))) for route in client.app.routes
        } == {
            ("/", ("GET",)), ("/buscar", ("GET",)), ("/buscar", ("POST",)),
            ("/buscar/actualizar", ("POST",)),
            ("/static/{asset_path:path}", ("GET",)),
        }
    assert len(output["items"]) == 2
    assert output["jobs"] == 3 and output["companies"] == 1
    by_ref = {r["reference"]: r for r in output["items"]}
    first, second = by_ref["FS-21"], by_ref["FS-22"]
    assert first["sources"] == ["CIT", "Web"] and first["status"] == "Vencida"
    assert first["shift"] == "Parcial" and first["published"] != first["detected"]
    assert "Presencial" in first["channels"] and not first["origins"][0]["modality"]
    assert second["profile"] == "atencion" and second["status"] == "Sin confirmar"
    assert second["shift"] == second["published"] == ""
    assert (
        before == [path.read_bytes() for path in sample[:2]] and not sample[2].exists()
    )


def test_filters_and_company_directory(sample):
    assert (
        search("soporte", source="ATICMA", channel="Formulario", age=UNKNOWN)["total"]
        == 1
    )
    assert search("soporte", channel="Correo")["total"] == 0
    assert search("caja", source="Web", shift="Parcial")["total"] == 1
    assert search("caja", city="Rosario")["total"] == 0
    assert search("cliente", shift=UNKNOWN)["total"] == 1
    assert search("cliente", age="7")["total"] == 0
    assert search(section="companies")["items"][0]["employer"] == "Centro Demo"
    assert search("caja", age="7", today=date(2025, 6, 5))["total"] == 1


def test_incomplete_legacy_and_missing_source(sample, monkeypatch):
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "CIT")
    sample[0].unlink()
    with closing(sqlite3.connect(sample[1])) as db, db:
        db.execute(
            "INSERT INTO empresas VALUES('Otra','web',NULL,'not json',NULL,NULL)"
        )
    result = search("soporte")
    assert result["total"] == 1 and result["warnings"]
    assert result["sources_partial"]
    assert search(section="companies")["total"] == 2


def test_explicit_partial_source_without_error_text(sample, monkeypatch):
    monkeypatch.setenv("ATICMA_FILE", str(sample[0].with_name("aticma.json")))
    assert not search()["sources_partial"]

    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "Web")
    monkeypatch.setenv("JOBBOT_WEB_SITES", "https://demo.example/")
    search_refresh.save(sample[2], "Web", [], "", status="partial")
    result = search()
    assert result["search_available"] and result["sources_partial"]
    assert "Web · Lectura parcial." in result["warnings"]


def test_refresh_keeps_good_data_and_never_refreshes_on_get(sample, monkeypatch):
    from jobbot.cit import service
    from jobbot.cit.source import Post
    from jobbot.scraper import engine

    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "cit,web,aticma")
    monkeypatch.setenv("JOBBOT_WEB_SITES", "web.example,fail.example")
    monkeypatch.setenv("JOBBOT_WEB_DISCOVERY", "0")
    calls = []
    now = service.now_us()
    post = Post(
        "1", "https://cit.example/1", "Reposición", now, now,
        "Se busca repositor\nEmpresa: Ejemplo\nRef OT-1\nMar del Plata", (),
    )
    posting = {
        "@type": "JobPosting", "title": "Repositor", "identifier": {"value": "OT-1"},
        "hiringOrganization": {"name": "Ejemplo"},
        "jobLocation": {"address": {"addressLocality": CITY}},
    }
    html = '<script type="application/ld+json">' + json.dumps(posting) + '</script><p>Repositor</p>'

    def read_feed(_url):
        calls.append("CIT")
        if calls.count("CIT") > 1:
            raise OSError("private diagnostic")
        return [post], None

    async def fetch_site(url):
        calls.append(url)
        if url == "https://fail.example/":
            raise OSError("private diagnostic")
        return engine.Sitio(engine.EstadoSitio.OK, ((url, html),))

    monkeypatch.setattr(service, "read_page", read_feed)
    monkeypatch.setattr(engine, "obtener_sitio", fetch_site)
    with TestClient(create_search_app(), base_url=ORIGIN) as client:
        page = client.get("/buscar?q=reposicion")
        assert not calls
        for _ in range(2):
            result = client.post(
                "/buscar/actualizar?q=reposicion",
                headers={"Origin": ORIGIN},
                data={"token": page.context["token"]},
            )
            assert result.context["total"] == 1
            assert result.context["rows"][0]["sources"] == ["CIT", "Web"]
        assert calls == ["CIT", "https://web.example/", "https://fail.example/"] * 2
        assert "private diagnostic" not in result.text
        assert (
            result.context["states"]["CIT"]["stamp"]
            and result.context["states"]["CIT"]["error"]
        )
        assert result.context["states"]["ATICMA"]["error"]
        web = result.context["states"]["Web"]
        assert (web["status"], web["fresh_count"], web["failed_count"]) == ("partial", 1, 1)
        assert web["failed_domains"] == ["fail.example"]


def test_read_before_paginate(sample):
    with closing(sqlite3.connect(sample[1])) as db, db:
        for i in range(34):
            db.execute(
                "INSERT INTO empresas VALUES(?,?,?,?,?,?)",
                (
                    "Empresa",
                    "web",
                    CITY,
                    json.dumps({"vacantes": [{"title": f"Repositor {i}"}]}),
                    None,
                    None,
                ),
            )
    with TestClient(create_search_app(), base_url=ORIGIN) as client:
        page = client.get("/buscar?q=repositor&page=2")
        assert search("reposición")["total"] == 34
        assert page.context["total"] == 34 and len(page.context["rows"]) == 9
        assert client.get("/buscar?q=repositor+33").context["total"] == 1


@pytest.mark.parametrize("dimension", ["location", "shift"])
def test_pairs(dimension):
    rows = json.loads(
        Path(__file__).with_name("pairs_" + dimension + ".json").read_text()
    )
    assert rows and len(rows) == len({tuple(row[:4]) for row in rows})
    for row in rows:
        assert len(row) == 5 and all(type(x) is bool for x in row)
        employer, role, reference, conflict, result = row
        a = {
            "employer": "Álamo",
            "role": "Atención",
            "reference": "ZX-7",
            "location": "Centro",
            "shift": "Parcial",
        }
        b = dict(
            a,
            employer="alamo" if employer else "Otro",
            role="atencion" if role else "Ventas",
            reference="zx-7" if reference else "",
        )
        if conflict:
            b[dimension] = "Otra"
        assert matches(a, b) is result and matches(b, a) is result
        assert not matches(dict(a, reference=""), dict(b, reference=""))


def test_discovery_is_explicit_and_bounded(sample, monkeypatch):
    from jobbot import discovery
    from jobbot.scraper import engine

    requests = []

    def find(query, n):
        assert n == 5 and "Mar del Plata" in query
        return [
            {"href": u}
            for u in [
                "https://linkedin.com/job",
                "http://localhost",
                "https://sitio.example/empleos",
                "https://sitio.example/otro",
            ]
        ]

    async def visit(url):
        requests.append(url)
        return engine.Sitio(engine.EstadoSitio.OK, ((url, "<html>Inicio</html>"),))

    monkeypatch.setattr(discovery, "_ddgs_text_sync", find)
    monkeypatch.setattr(engine, "obtener_sitio", visit)
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "web")
    monkeypatch.delenv("JOBBOT_WEB_DISCOVERY", raising=False)
    asyncio.run(search_refresh.refresh())
    assert not requests
    monkeypatch.setenv("JOBBOT_WEB_DISCOVERY", "1")
    asyncio.run(search_refresh.refresh())
    assert requests == ["https://sitio.example/empleos"]
    assert search(section="companies")["total"] == 2
    assert not search()["states"]["Web"]["error"]


def test_cit_collection_uses_feed_only(sample, monkeypatch):
    from jobbot.cit import service
    from jobbot.cit.source import Post

    now = service.now_us()
    post = Post(
        "1",
        "https://cit.example/1",
        "Cajera",
        now,
        now,
        "Se busca cajera\nRef FS-21",
        (),
    )
    monkeypatch.setattr(service, "read_page", lambda url: ([post], None))
    entries, metadata = asyncio.run(search_refresh.collect_with_status("CIT"))
    assert len(entries) == 1 and entries[0]["reference"] == "FS-21"
    assert metadata["status"] == "fresh" and metadata["stages"]["identified"] == 1


@pytest.mark.parametrize(
    "field,empty",
    [
        ("employer", "Confidencial"),
        ("reference", "S/N"),
        ("reference", "Sin referencia"),
    ],
)
def test_placeholder_never_proves_identity(field, empty):
    row = {
        "employer": "Faro Sur",
        "role": "Cajera",
        "reference": "FS-21",
        "shift": "",
        "location": "",
    }
    row[field] = empty
    assert not matches(row, row)


def test_public_postings_remain_separate_and_retain_reference(
    sample, monkeypatch, tmp_path
):
    from jobbot.scraper import engine

    def posting(ref):
        return {
            "@type": "JobPosting",
            "title": "Cajera",
            "identifier": {"value": ref},
            "hiringOrganization": {"name": "Faro Sur"},
            "datePosted": "2020-01-01",
            "employmentType": "PART_TIME",
        }

    html = (
        '<html><script type="application/ld+json">'
        + json.dumps([posting("FS-21"), posting("FS-30")])
        + "</script><body><p>Cajera</p></body></html>"
    )

    async def visit(url):
        return engine.Sitio(engine.EstadoSitio.OK, ((url, html),))

    monkeypatch.setattr(engine, "obtener_sitio", visit)
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "web,aticma")
    monkeypatch.setenv("JOBBOT_WEB_SITES", "empleo.example")
    file = tmp_path / "public.json"
    file.write_text(json.dumps([{"empresa": "Puerto Verde", "sitio_web": ""}]))
    monkeypatch.setenv("ATICMA_FILE", str(file))
    for _ in range(2):
        asyncio.run(search_refresh.refresh())
        hits = search("caja")
        assert hits["total"] == 2
        pair = {g["reference"]: g for g in hits["items"]}
        assert pair["FS-21"]["sources"] == ["CIT", "Web"]
        assert pair["FS-30"]["published"] == "2020-01-01"
        assert pair["FS-30"]["shift"] == "Parcial"
        assert search("Puerto Verde", section="companies")["total"] == 1


def test_search_cli_does_not_load_candidate(sample, monkeypatch):
    monkeypatch.setenv("JOBBOT_CANDIDATE_FILE", "/does/not/exist.json")
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "aticma")
    file = sample[0].parent / "public.json"
    file.write_text('[{"empresa":"Empresa de prueba"}]')
    monkeypatch.setenv("ATICMA_FILE", str(file))
    output = subprocess.check_output(
        [
            sys.executable,
            "-m",
            "jobbot",
            "search",
            "--actualizar",
            "--empresas",
            "--json",
        ],
        text=True,
    )
    assert json.loads(output)["states"]["ATICMA"]["error"] == ""


def test_spaced_reference_preserves_origin_and_discriminates_codes(sample):
    from jobbot.search import listing

    with closing(sqlite3.connect(sample[0])) as db, db:
        db.execute("UPDATE cit_notices SET text='Ref. FS - 21, jornada parcial'")
    items = search("caja")["items"]
    assert len(items) == 1
    cit, web = items[0]["origins"]
    assert cit["reference"] == "FS - 21" and web["reference"] == "FS-21"
    assert not matches(cit, dict(web, reference="FS-021"))
    assert not matches(cit, dict(web, reference="FS21"))
    assert not matches(cit, dict(web, employer="Otra"))
    assert listing("CIT", {"text": "Ref. FS-21-B para caja"})["reference"] == "FS-21-B"


def test_hide_expired_cli_and_web(sample):
    output = subprocess.check_output(
        [sys.executable, "-m", "jobbot", "search", "--ocultar-vencidas", "--json"],
        text=True,
    )
    with TestClient(create_search_app(), base_url=ORIGIN) as client:
        r = client.get("/buscar?hide_expired=1")
        assert r.context["rows"] == json.loads(output)["items"]
        assert r.context["total"] == 2 and r.context["jobs"] == 3
        assert r.context["filtered_counts"] == {"jobs": 2, "companies": 1}
        assert "Vacantes (2)" in r.text
        assert "Empresas (1)" in r.text
        assert all(row["status"] == "Sin confirmar" for row in r.context["rows"])
        assert 'name="hide_expired" value="1" checked' in r.text
        assert client.get("/buscar?hide_expired=0").status_code == 400
        assert client.get("/buscar?section=companies&hide_expired=1").context["total"] == 1
        assert client.get("/buscar").context["total"] == 3


def test_filtered_tabs_match_both_destinations(sample):
    with TestClient(create_search_app(), base_url=ORIGIN) as client:
        vacancies = client.get("/buscar?source=ATICMA&city=Mar+del+Plata")
        companies = client.get(vacancies.context["link"](section="companies", page=1))
        assert vacancies.context["total"] == companies.context["total"] == 1
        assert vacancies.context["filtered_counts"] == companies.context["filtered_counts"] == {
            "jobs": 1, "companies": 1,
        }
        for response in (vacancies, companies):
            assert "Vacantes (1)" in response.text and "Empresas (1)" in response.text


def test_filter_before_pagination_and_keep_conflicting_origins(sample):
    from urllib.parse import parse_qs, urlparse

    with closing(sqlite3.connect(sample[1])) as db, db:
        vacancies = [{"title": f"Venta {i}", "status": "vigente"} for i in range(26)]
        vacancies.append({"title": "Venta vencida", "status": "expired"})
        db.execute("INSERT INTO empresas VALUES('Demo','web',NULL,?,NULL,NULL)",
                   (json.dumps({"vacantes": vacancies}),))
    with TestClient(create_search_app(), base_url=ORIGIN) as client:
        r = client.get("/buscar?q=venta&hide_expired=1")
        assert r.context["total"] == 26 and len(r.context["rows"]) == 25
        next_page = r.context["link"](page=2)
        assert parse_qs(urlparse(next_page).query)["hide_expired"] == ["1"]
        assert len(client.get(next_page).context["rows"]) == 1
    from jobbot.search import consolidate, listing
    row = listing("Web", dict(title="Caja", employer="Sur", ref="AB-1", status="vigente"))
    other = dict(row, source="CIT", status="cerrada")
    assert consolidate([row, other], date.today())[0]["status"] == "Revisar"


def test_cit_navigation_and_bound_store(sample, monkeypatch):
    from jobbot.cit.store import Store
    from jobbot.cit.web import create_app

    monkeypatch.setenv("CIT_DB_PATH", str(sample[0].with_name("other.db")))
    app = create_app(Store(sample[0]), frozenset(), port=8766, start_workers=False)
    with TestClient(app, base_url=ORIGIN) as client:
        r = client.get("/buscar?q=caja")
        assert r.context["rows"][0]["sources"] == ["CIT", "Web"]
        assert all(f'href="{path}"' in r.text for path in (
            "/", "/telefono", "/presenciales", "/historial", "/descartados"
        ))
    with TestClient(create_search_app(), base_url=ORIGIN) as client:
        assert 'href="/historial"' not in client.get("/buscar").text


def test_search_links_to_cit_application_and_shows_status_without_leaking_outbox(
    sample, monkeypatch
):
    from jobbot.cit.store import Store
    from jobbot.cit.web import create_app

    cit_db = sample[0].with_name("cit_flow.db")
    store = Store(cit_db)
    store.init()
    now = 1750000000000000
    with store.connect() as db:
        db.execute(
            "INSERT INTO cit_posts(id,url,published,updated,ready) VALUES('p1','https://cit.example/p1',?,?,1)",
            (now, now),
        )
        db.execute(
            """INSERT INTO cit_notices(
                id,fingerprint,text,role,employer,profile,email,phone,whatsapp,
                address,subject,evidence,reason,actionable,physical_only,phone_only,
                section_override,discarded,email_hint,historical,discovered
            ) VALUES(1,'fp1','Buscamos Cajera','Cajera','Costa Demo','CV_Caja_Reposicion',
                'privado@example.invalid','',0,'','','','',1,0,0,NULL,0,'',0,?)""",
            (now,),
        )
        db.execute(
            "INSERT INTO cit_post_notices(post_id,notice_id,image_url) VALUES('p1',1,'')"
        )
        db.execute(
            """INSERT INTO cit_outbox(
                notice_id,token,status,mode,created,next_attempt,dedupe_key,recipient,
                sender,profile,subject,body,filename,pdf,message_id,detail,attempts
            ) VALUES(1,'tok-secreto','pendiente','manual',1,1,'k1','privado@example.invalid',
                'remitente@example.invalid','CV_Caja_Reposicion','Asunto privado',
                'Cuerpo secreto','CV.pdf',NULL,'<m1@example.invalid>','',0)"""
        )

    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    cli = json.loads(
        subprocess.check_output(
            [sys.executable, "-m", "jobbot", "search", "costa", "--json"],
            text=True,
        )
    )
    assert len(cli["items"]) == 1
    assert cli["items"][0]["notice_id"] == 1
    assert cli["items"][0]["application_status"] == "pendiente"
    raw_cli = json.dumps(cli)
    for secret in ("tok-secreto", "Cuerpo secreto", "Asunto privado", "remitente@example.invalid"):
        assert secret not in raw_cli

    app = create_app(store, frozenset(), port=8766, start_workers=False)
    with TestClient(app, base_url=ORIGIN) as client:
        page = client.get("/buscar?q=costa")
        assert page.status_code == 200
        assert page.context["rows"] == cli["items"]
        assert 'href="/avisos/1"' in page.text
        assert "Postulación · En cola" in page.text
        for secret in ("tok-secreto", "Cuerpo secreto", "Asunto privado", "remitente@example.invalid"):
            assert secret not in page.text
        detail = client.get("/avisos/1")
        assert detail.status_code == 200
        assert "Costa Demo" in detail.text

    with TestClient(create_search_app(), base_url=ORIGIN) as client:
        standalone = client.get("/buscar?q=cajera")
        assert 'href="/avisos/1"' not in standalone.text
        assert "Postulación · En cola" not in standalone.text


def test_refresh_reports_missing_ocr_and_protects_bound_cit_path(sample, monkeypatch):
    from jobbot.cit import ocr, service

    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "cit")
    # Save a valid snapshot first so we confirm it survives the OCR failure.
    search_refresh.save(
        sample[2],
        "CIT",
        [
            search_refresh.listing(
                "CIT",
                {"title": "Cajera previa", "employer": "Faro", "location": CITY},
            )
        ],
        "",
    )

    def fail_sync(sink):
        sink.saw_images = True
        raise RuntimeError("1 entradas CIT pendientes de reintento")

    def fail_ocr():
        raise EnvironmentError("missing spa traineddata")

    monkeypatch.setattr(service, "sync", fail_sync)
    monkeypatch.setattr(ocr, "check_ocr", fail_ocr)
    asyncio.run(search_refresh.refresh("CIT"))
    state = search()["states"]["CIT"]
    assert state["stamp"]
    assert "Tesseract" in state["error"] and "spa y eng" in state["error"]
    assert "missing spa" not in state["error"]
    assert any(r["role"] == "Cajera previa" for r in search("cajera")["items"])

    with pytest.raises(ValueError, match="Ruta de caché no válida"):
        asyncio.run(search_refresh.refresh("CIT", cit_path=sample[2]))


def test_multi_source_buttons_and_empty_companies_link(sample, monkeypatch):
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "cit,web,aticma")
    with TestClient(create_search_app(), base_url=ORIGIN) as client:
        page = client.get("/buscar?section=companies&q=inexistente")
        assert page.status_code == 200
        for source in ("CIT", "Web", "ATICMA"):
            assert f'name="only" value="{source}"' in page.text
        assert 'href="/buscar?section=companies&amp;city="' in page.text
        assert "Ver todas las empresas →" in page.text

    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "cit")
    with TestClient(create_search_app(), base_url=ORIGIN) as client:
        single = client.get("/buscar")
        assert 'name="only"' not in single.text
        assert "↻ Actualizar fuentes" in single.text


def test_cit_cache_preserves_persistent_identity_across_reload(sample, monkeypatch):
    from hashlib import sha256

    from jobbot.cit import service
    from jobbot.cit.source import Post
    from jobbot.cit.store import Store
    from jobbot.cit.web import create_app

    def insert_notice(db, notice_id, fp, body, discovered, *, employer="Costa Demo"):
        db.execute(
            """INSERT INTO cit_notices(
                id,fingerprint,text,role,employer,profile,email,phone,whatsapp,
                address,subject,evidence,reason,actionable,physical_only,phone_only,
                section_override,discarded,email_hint,historical,discovered
            ) VALUES(?,?,?,'Cajera',?,'CV_Caja_Reposicion',
                '','',0,'','','','',1,0,0,NULL,0,'',0,?)""",
            (notice_id, fp, body, employer, discovered),
        )

    def insert_outbox(db, notice_id, token, status, key, recipient, subject, body, mid):
        db.execute(
            """INSERT INTO cit_outbox(
                notice_id,token,status,mode,created,next_attempt,dedupe_key,recipient,
                sender,profile,subject,body,filename,pdf,message_id,detail,attempts
            ) VALUES(?,?,?,'manual',1,1,?,?,'s@example.invalid','CV_Caja_Reposicion',
                ?,?,'CV.pdf',NULL,?,'',0)""",
            (notice_id, token, status, key, recipient, subject, body, mid),
        )

    text_a = "Buscamos Cajera\nEmpresa: Costa Demo\nRef. CA-01"
    text_b = "Buscamos Cajera\nEmpresa: Costa Demo\nRef. CA-02"
    text_new = "Buscamos Cajera\nEmpresa: Nueva Demo\nRef. CA-99"
    fp_a = sha256(f"text:{text_a}".encode()).hexdigest()
    fp_b = sha256(f"text:{text_b}".encode()).hexdigest()
    fp_new = sha256(f"text:{text_new}".encode()).hexdigest()

    cit_db = sample[0].with_name("cit_cache_id.db")
    store = Store(cit_db)
    store.init()
    now = service.now_us()
    with store.connect() as db:
        db.execute(
            "INSERT INTO cit_posts(id,url,published,updated,ready) VALUES('p1','https://cit.example/p1',?,?,1)",
            (now - 86_400_000_000, now - 86_400_000_000),
        )
        insert_notice(db, 1, fp_a, text_a, now)
        insert_notice(db, 2, fp_b, text_b, now)
        db.execute(
            "INSERT INTO cit_post_notices(post_id,notice_id,image_url) VALUES('p1',1,'')"
        )
        db.execute(
            "INSERT INTO cit_post_notices(post_id,notice_id,image_url) VALUES('p1',2,'')"
        )
        insert_outbox(
            db, 1, "tok-a", "pendiente", "ka", "a@example.invalid",
            "Subj A", "Body A", "<a@example.invalid>",
        )
        insert_outbox(
            db, 2, "tok-b", "borrador", "kb", "b@example.invalid",
            "Subj B", "Body B", "<b@example.invalid>",
        )

    posts = [
        Post("p3", "https://cit.example/p3", "Cajera", now + 259_200_000_000, now + 259_200_000_000, text_new, ()),
        Post("p2", "https://cit.example/p2", "Cajera", now + 172_800_000_000, now + 172_800_000_000, text_b, ()),
        Post("p1-v2", "https://cit.example/p1-v2", "Cajera", now + 86_400_000_000, now + 86_400_000_000, text_a, ()),
    ]
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "cit")
    monkeypatch.setattr(service, "read_page", lambda url: (posts, None))
    asyncio.run(search_refresh.refresh("CIT", cit_path=cit_db))

    with closing(sqlite3.connect(sample[2])) as db:
        raw_items = json.loads(
            db.execute("SELECT items FROM public_search WHERE source='CIT'").fetchone()[0]
        )
    assert {item["fingerprint"] for item in raw_items} == {fp_a, fp_b, fp_new}
    assert all("notice_id" not in item for item in raw_items)

    res = search("cajera", cit_path=cit_db)
    by_ref = {r["reference"]: r for r in res["items"]}
    assert by_ref["CA-01"]["notice_id"] == 1
    assert by_ref["CA-01"]["application_status"] == "pendiente"
    assert by_ref["CA-01"]["origins"][0]["url"] == "https://cit.example/p1-v2"
    assert "https://cit.example/p1" in by_ref["CA-01"]["origins"][0]["other_urls"]
    assert by_ref["CA-02"]["notice_id"] == 2
    assert by_ref["CA-02"]["application_status"] == "borrador"
    assert by_ref["CA-99"]["notice_id"] is None
    assert all("fingerprint" not in o for r in res["items"] for o in r["origins"])

    app = create_app(store, frozenset(), port=8766, start_workers=False)
    with TestClient(app, base_url=ORIGIN) as client:
        page = client.get("/buscar?q=cajera")
        assert page.status_code == 200
        assert 'href="/avisos/1"' in page.text
        assert 'href="/avisos/2"' in page.text
        assert 'href="/avisos/3"' not in page.text
        assert "Postulación · En cola" in page.text
        assert "Postulación · Borrador" in page.text
        assert "Ref. CA-01" in client.get("/avisos/1").text
        assert "Ref. CA-02" in client.get("/avisos/2").text

    # Re-resolve against a rebuilt synthetic DB whose integer rowids changed.
    rebuilt_db = sample[0].with_name("cit_rebuilt.db")
    rebuilt = Store(rebuilt_db)
    rebuilt.init()
    with rebuilt.connect() as db:
        insert_notice(db, 99, fp_a, text_a, now)
        insert_notice(db, 42, fp_b, text_b, now)
    res_rebuilt = search("cajera", cit_path=rebuilt_db)
    by_ref_rebuilt = {r["reference"]: r for r in res_rebuilt["items"]}
    assert by_ref_rebuilt["CA-01"]["notice_id"] == 99
    assert by_ref_rebuilt["CA-02"]["notice_id"] == 42
    assert by_ref_rebuilt["CA-99"]["notice_id"] is None

    rebuilt_app = create_app(rebuilt, frozenset(), port=8766, start_workers=False)
    with TestClient(rebuilt_app, base_url=ORIGIN) as client:
        page = client.get("/buscar?q=cajera")
        assert 'href="/avisos/99"' in page.text
        assert 'href="/avisos/42"' in page.text
        assert "Ref. CA-01" in client.get("/avisos/99").text
        assert "Ref. CA-02" in client.get("/avisos/42").text

    # Identical visible fields differing only by fingerprint must resolve separately.
    dup_db = sample[0].with_name("cit_dup.db")
    dup_store = Store(dup_db)
    dup_store.init()
    dup_text = "Buscamos Cajera\nPuerto Demo"
    with dup_store.connect() as db:
        db.execute(
            "INSERT INTO cit_posts(id,url,published,updated,ready) VALUES('pd','https://cit.example/pd',?,?,1)",
            (now, now),
        )
        insert_notice(db, 11, "fp-img-1", dup_text, now, employer="Puerto Demo")
        insert_notice(db, 22, "fp-img-2", dup_text, now, employer="Puerto Demo")
        db.execute("INSERT INTO cit_post_notices VALUES('pd',11,'')")
        db.execute("INSERT INTO cit_post_notices VALUES('pd',22,'')")
        insert_outbox(
            db, 11, "tok-11", "borrador", "k11", "x1@example.invalid",
            "S11", "B11", "<11@example.invalid>",
        )
        insert_outbox(
            db, 22, "tok-22", "pendiente", "k22", "x2@example.invalid",
            "S22", "B22", "<22@example.invalid>",
        )
    common_item = search_refresh.listing(
        "CIT",
        {"title": "Cajera", "employer": "Puerto Demo", "text": dup_text},
        url="https://cit.example/pd",
    )
    search_refresh.save(
        sample[2],
        "CIT",
        [
            dict(common_item, fingerprint="fp-img-1"),
            dict(common_item, fingerprint="fp-img-2"),
        ],
        "",
    )
    dup_res = search("puerto demo", source="CIT", cit_path=dup_db)
    by_id = {
        o["notice_id"]: o["application_status"]
        for r in dup_res["items"]
        for o in r["origins"]
    }
    assert by_id == {11: "borrador", 22: "pendiente"}

    # Cache validation rejects non-CIT fingerprints and unexpected extra keys.
    bad_cache = sample[0].with_name("bad_cache.sqlite")
    bad_item = dict(search_refresh.listing("Web", {"title": "Caja"}), fingerprint="fp1")
    search_refresh.save(bad_cache, "Web", [bad_item], "")
    entries, states = search_refresh.cached(bad_cache)
    assert entries == [] and "Actualización" in states

    bad_cit = sample[0].with_name("bad_cit_cache.sqlite")
    bad_cit_item = dict(search_refresh.listing("CIT", {"title": "Caja"}), notice_id=1)
    search_refresh.save(bad_cit, "CIT", [bad_cit_item], "")
    entries, states = search_refresh.cached(bad_cit)
    assert entries == [] and "Actualización" in states


def test_cit_legacy_fallback_requires_unique_match_on_both_sides(sample):
    def make_legacy_db(path, notice_rows, url="https://cit.example/leg"):
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript("""
                CREATE TABLE cit_notices(id,role,employer,profile,text,email,physical_only,discovered);
                CREATE TABLE cit_posts(id,published,url,ready);
                CREATE TABLE cit_post_notices(notice_id,post_id);
            """)
            db.execute("INSERT INTO cit_posts VALUES('pl',1749000000000000,?,1)", (url,))
            for notice_id, role, employer, body in notice_rows:
                db.execute(
                    "INSERT INTO cit_notices VALUES(?,?,?,'caja',?,'',0,1750000000000000)",
                    (notice_id, role, employer, body),
                )
                db.execute("INSERT INTO cit_post_notices VALUES(?,'pl')", (notice_id,))

    def make_cache_item(role="Cajera", employer="Faro Legacy", body="Se busca cajera", url="https://cit.example/leg", fp=""):
        item = search_refresh.listing(
            "CIT",
            {"title": role, "employer": employer, "text": body},
            url=url,
        )
        if fp:
            item["fingerprint"] = fp
        return item

    # Two distinct cached fingerprints with the same origin_key and one local legacy row without fingerprint.
    legacy_db = sample[0].with_name("cit_legacy_7.db")
    make_legacy_db(legacy_db, [(7, "Cajera", "Faro Legacy", "Se busca cajera")])
    base = make_cache_item()
    search_refresh.save(
        sample[2],
        "CIT",
        [dict(base, fingerprint="fp-leg-a"), dict(base, fingerprint="fp-leg-b")],
        "",
    )
    res_ambig = search("faro legacy", cit_path=legacy_db)
    assert len(res_ambig["items"]) == 3
    assert [r["notice_id"] for r in res_ambig["items"]].count(7) == 1
    assert [r["notice_id"] for r in res_ambig["items"]].count(None) == 2
    assert all("fingerprint" not in o for r in res_ambig["items"] for o in r["origins"])

    # Mixed ambiguity (one fingerprinted, one un-fingerprinted) and double un-fingerprinted ambiguity.
    search_refresh.save(sample[2], "CIT", [dict(base, fingerprint="fp-leg-a"), base], "")
    res_mixed = search("faro legacy", cit_path=legacy_db)
    assert len(res_mixed["items"]) == 3
    assert [r["notice_id"] for r in res_mixed["items"]].count(7) == 1
    assert [r["notice_id"] for r in res_mixed["items"]].count(None) == 2

    search_refresh.save(sample[2], "CIT", [base, dict(base)], "")
    res_unfp = search("faro legacy", cit_path=legacy_db)
    assert len(res_unfp["items"]) == 3
    assert [r["notice_id"] for r in res_unfp["items"]].count(7) == 1
    assert [r["notice_id"] for r in res_unfp["items"]].count(None) == 2

    # Unique match (fingerprinted, un-fingerprinted, and two reposts of the same fingerprint).
    search_refresh.save(sample[2], "CIT", [dict(base, fingerprint="fp-only")], "")
    res_unique_fp = search("faro legacy", cit_path=legacy_db)
    assert [r["notice_id"] for r in res_unique_fp["items"]] == [7]

    search_refresh.save(sample[2], "CIT", [base], "")
    res_unique_unfp = search("faro legacy", cit_path=legacy_db)
    assert [r["notice_id"] for r in res_unique_unfp["items"]] == [7]

    older = dict(base, fingerprint="fp-only", published="2025-06-01", detected="2025-06-01")
    newer = dict(base, fingerprint="fp-only", published="2025-06-02", detected="2025-06-02")
    search_refresh.save(sample[2], "CIT", [older, newer], "")
    res_repost = search("faro legacy", cit_path=legacy_db)
    assert [r["notice_id"] for r in res_repost["items"]] == [7]
    assert res_repost["items"][0]["published"] == "2025-06-02"

    # Reverse ambiguity: two local rows with identical origin_key and one cached item.
    rev_db = sample[0].with_name("cit_legacy_rev.db")
    make_legacy_db(
        rev_db,
        [
            (11, "Cajera", "Faro Legacy", "Se busca cajera"),
            (22, "Cajera", "Faro Legacy", "Se busca cajera"),
        ],
    )
    search_refresh.save(sample[2], "CIT", [dict(base, fingerprint="fp-new")], "")
    res_rev_fp = search("faro legacy", cit_path=rev_db)
    assert sorted((r["notice_id"] or 0) for r in res_rev_fp["items"]) == [0, 11, 22]

    search_refresh.save(sample[2], "CIT", [base], "")
    res_rev_unfp = search("faro legacy", cit_path=rev_db)
    assert sorted((r["notice_id"] or 0) for r in res_rev_unfp["items"]) == [0, 11, 22]
    assert all("fingerprint" not in o for r in res_rev_unfp["items"] for o in r["origins"])
    from jobbot.cit.store import Store
    from jobbot.cit.web import create_app

    rev_app = create_app(Store(rev_db), frozenset(), port=8766, start_workers=False)
    with TestClient(rev_app, base_url=ORIGIN) as client:
        page_rev = client.get("/buscar?q=faro%20legacy")
        assert page_rev.status_code == 200
        assert page_rev.text.count('href="/avisos/11"') == 1
        assert page_rev.text.count('href="/avisos/22"') == 1
        assert page_rev.text.count('href="/avisos/') == 2

    # Exact fingerprint match consumes the local row so a sibling un-fingerprinted cache row cannot double-link it.
    fp_db = sample[0].with_name("cit_fp_single.db")
    with closing(sqlite3.connect(fp_db)) as db, db:
        db.executescript("""
            CREATE TABLE cit_notices(id,fingerprint,role,employer,profile,text,email,physical_only,discovered);
            CREATE TABLE cit_posts(id,published,url,ready);
            CREATE TABLE cit_post_notices(notice_id,post_id);
        """)
        db.execute("INSERT INTO cit_posts VALUES('pl',1749000000000000,'https://cit.example/leg',1)")
        db.execute(
            "INSERT INTO cit_notices VALUES(7,'fp-exact','Cajera','Faro Legacy','caja','Se busca cajera','',0,1750000000000000)"
        )
        db.execute("INSERT INTO cit_post_notices VALUES(7,'pl')")
    search_refresh.save(sample[2], "CIT", [dict(base, fingerprint="fp-exact"), base], "")
    res_exact_plus_unfp = search("faro legacy", cit_path=fp_db)
    assert [r["notice_id"] for r in res_exact_plus_unfp["items"]] == [7]


def test_unified_launcher_and_no_workers_cli(tmp_path, monkeypatch):
    import os
    import shutil
    import types

    from jobbot import cli
    from jobbot.cit import service

    parser = cli.build_parser()
    args = parser.parse_args(["--cit-serve", "--sin-trabajadores", "--cit-port", "8766"])
    cli.validate_args(parser, args)
    assert args.sin_trabajadores and args.cit_port == 8766

    for invalid in (
        ["--cit-sync", "--sin-trabajadores"],
        ["--mail", "--sin-trabajadores"],
        ["--cit-serve", "--sin-trabajadores", "--cit-auto"],
    ):
        with pytest.raises(SystemExit) as exc:
            parsed = parser.parse_args(invalid)
            cli.validate_args(parser, parsed)
        assert exc.value.code == 2

    called = {}
    fake_uvicorn = types.SimpleNamespace(
        run=lambda app, **kw: called.update(app=app, kw=kw)
    )
    fake_web = types.SimpleNamespace(
        create_app=lambda store, profiles, *, port, start_workers=True: called.update(
            store_path=store.path, profiles=profiles, port=port, start_workers=start_workers
        )
        or "app"
    )
    monkeypatch.setitem(sys.modules, "uvicorn", fake_uvicorn)
    monkeypatch.setitem(sys.modules, "jobbot.cit.web", fake_web)
    cit_db = tmp_path / "cit_unified.db"
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.delenv("CIT_AUTO_PROFILES", raising=False)
    service.run_cit(args)
    assert called["store_path"] == cit_db
    assert called["profiles"] == frozenset()
    assert called["port"] == 8766
    assert called["start_workers"] is False
    assert called["kw"]["host"] == "127.0.0.1"
    assert called["kw"]["port"] == 8766

    with pytest.raises(ValueError, match="incompatible"):
        service.run_cit(
            types.SimpleNamespace(
                cit_auto=True, dry_run=False, cit_sync=False, cit_port=8766, sin_trabajadores=True
            )
        )

    # Test iniciar-buscador.sh in an isolated directory with a stub .venv/bin/python.
    launcher_dir = tmp_path / "launcher"
    (launcher_dir / ".venv" / "bin").mkdir(parents=True)
    launcher = launcher_dir / "iniciar-buscador.sh"
    shutil.copy2(Path(__file__).resolve().parents[1] / "iniciar-buscador.sh", launcher)
    stub = launcher_dir / ".venv" / "bin" / "python"
    stub.write_text(
        '#!/bin/sh\n'
        'if [ "${1:-}" = "-c" ]; then\n'
        '    case "${2:-}" in\n'
        f'        *dotenv_values*) exec "{sys.executable}" "$@" ;;\n'
        '        *) exit 0 ;;\n'
        '    esac\n'
        'fi\n'
        'printf "SOURCES=%s\\nATICMA=%s\\nARGS=%s\\n" "${JOBBOT_SEARCH_SOURCES-__UNSET__}" "${ATICMA_FILE-__UNSET__}" "$*"\n',
        encoding="utf-8",
    )
    stub.chmod(0o755)

    def run_launcher(extra_env, dotenv_text=None):
        dotenv_path = launcher_dir / ".env"
        if dotenv_text is None:
            dotenv_path.unlink(missing_ok=True)
        else:
            dotenv_path.write_text(dotenv_text, encoding="utf-8")
        env = {k: v for k, v in os.environ.items() if k not in ("JOBBOT_SEARCH_SOURCES", "ATICMA_FILE", "JOBBOT_PORT")}
        env.update(extra_env)
        return subprocess.check_output(["sh", str(launcher)], env=env, text=True)

    out_default = run_launcher({})
    assert "SOURCES=cit\n" in out_default
    assert "ARGS=-m jobbot --cit-serve --sin-trabajadores --despacho-manual --cit-port 8766\n" in out_default

    out_aticma = run_launcher({"ATICMA_FILE": "/tmp/sintetico.json"})
    assert "SOURCES=cit,aticma\n" in out_aticma
    assert "ATICMA=/tmp/sintetico.json\n" in out_aticma

    out_explicit = run_launcher({"ATICMA_FILE": "/tmp/sintetico.json", "JOBBOT_SEARCH_SOURCES": "aticma"})
    assert "SOURCES=aticma\n" in out_explicit

    out_disabled = run_launcher({"ATICMA_FILE": "/tmp/sintetico.json", "JOBBOT_SEARCH_SOURCES": ""})
    assert "SOURCES=\n" in out_disabled

    out_port = run_launcher({"JOBBOT_PORT": "9999"})
    assert "ARGS=-m jobbot --cit-serve --sin-trabajadores --despacho-manual --cit-port 9999\n" in out_port

    # Precedence with synthetic .env: exported env > .env > defaults, respecting explicit empty values.
    out_dotenv_aticma = run_launcher({}, 'ATICMA_FILE="/tmp/desde-env.json"\n')
    assert "SOURCES=cit,aticma\n" in out_dotenv_aticma

    out_dotenv_empty_aticma = run_launcher({}, 'ATICMA_FILE=""\n')
    assert "SOURCES=cit\n" in out_dotenv_empty_aticma

    out_dotenv_empty_sources = run_launcher({}, 'ATICMA_FILE="/tmp/desde-env.json"\nJOBBOT_SEARCH_SOURCES=""\n')
    assert "SOURCES=\n" in out_dotenv_empty_sources

    out_dotenv_sources_wins_default = run_launcher(
        {"ATICMA_FILE": "/tmp/exportado.json"},
        'JOBBOT_SEARCH_SOURCES="cit"\n',
    )
    assert "SOURCES=cit\n" in out_dotenv_sources_wins_default

    out_env_empty_sources_wins_dotenv = run_launcher(
        {"JOBBOT_SEARCH_SOURCES": ""},
        'ATICMA_FILE="/tmp/desde-env.json"\nJOBBOT_SEARCH_SOURCES="cit,aticma"\n',
    )
    assert "SOURCES=\n" in out_env_empty_sources_wins_dotenv

    out_env_sources_wins_dotenv = run_launcher(
        {"JOBBOT_SEARCH_SOURCES": "web"},
        'JOBBOT_SEARCH_SOURCES="cit"\n',
    )
    assert "SOURCES=web\n" in out_env_sources_wins_dotenv

    out_env_empty_aticma_wins_dotenv = run_launcher(
        {"ATICMA_FILE": ""},
        'ATICMA_FILE="/tmp/desde-env.json"\n',
    )
    assert "SOURCES=cit\n" in out_env_empty_aticma_wins_dotenv


def test_unified_search_to_preview_with_synthetic_aticma_no_send(sample, monkeypatch, tmp_path):
    import re
    from dataclasses import replace
    from html import unescape

    from jobbot.cit import application, service, web as cit_web
    from jobbot.cit.store import Store

    cit_db = tmp_path / "cit_preview.db"
    store = Store(cit_db)
    store.init()
    now = service.now_us()
    recipient = "rrhh-sintetico@example.com"
    sender = "postulante@example.com"
    notice_text = f"Buscamos Cajera\nEmpresa: Costa Sintetica\nRef. CS-77\nEnviar CV a {recipient}"
    with store.connect() as db:
        db.execute(
            "INSERT INTO cit_posts(id,url,published,updated,ready) VALUES('p1','https://cit.example/p1',?,?,1)",
            (now, now),
        )
        db.execute(
            """INSERT INTO cit_notices(
                id,fingerprint,text,role,employer,profile,email,phone,whatsapp,
                address,subject,evidence,reason,actionable,physical_only,phone_only,
                section_override,discarded,email_hint,historical,discovered
            ) VALUES(1,'fp-cs77',?,'Cajera','Costa Sintetica','CV_Caja_Reposicion',
                ?,'',0,'','','','',1,0,0,NULL,0,'',0,?)""",
            (notice_text, recipient, now),
        )
        db.execute("INSERT INTO cit_post_notices(post_id,notice_id,image_url) VALUES('p1',1,'')")

    aticma_file = tmp_path / "aticma_sintetico.json"
    aticma_file.write_text(
        json.dumps([{"empresa": "Norte Sintetica", "ubicacion": CITY, "sitio_web": ""}]),
        encoding="utf-8",
    )
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("ATICMA_FILE", str(aticma_file))
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "cit,aticma")
    monkeypatch.setenv("SMTP_USER", sender)
    monkeypatch.delenv("SMTP_HOST", raising=False)
    monkeypatch.delenv("SMTP_PASS", raising=False)

    monkeypatch.setitem(
        application.PROFILES,
        "CV_Caja_Reposicion",
        replace(application.PROFILES["CV_Caja_Reposicion"], summary="Perfil sintetico de prueba."),
    )
    monkeypatch.setattr(application, "perfil_configurado", lambda code: code == "CV_Caja_Reposicion")

    async def fake_pdf(_employer, _keywords, *, perfil_cv, **_kwargs):
        return f"%PDF-1.4\n%sintetico-{perfil_cv}\n".encode()

    monkeypatch.setattr(application, "compilar_cv_dinamico", fake_pdf)

    worker_calls = []

    async def fake_collect(*_args, **_kwargs):
        worker_calls.append("collect")

    async def fake_dispatch(*_args, **_kwargs):
        worker_calls.append("dispatch")

    monkeypatch.setattr(cit_web, "collect_forever", fake_collect)
    monkeypatch.setattr(cit_web, "dispatch_forever", fake_dispatch)

    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345), follow_redirects=False) as client:
        page = client.get("/buscar?q=cajera")
        assert page.status_code == 200
        assert 'href="/avisos/1"' in page.text
        assert 'name="only" value="ATICMA"' in page.text
        assert "Importar ATICMA" in page.text

        refresh_resp = client.post(
            "/buscar/actualizar?section=companies",
            headers={"Origin": ORIGIN},
            data={"token": page.context["token"], "only": "ATICMA"},
        )
        assert refresh_resp.status_code == 303
        companies = client.get("/buscar?section=companies")
        assert companies.status_code == 200
        assert "Norte Sintetica" in companies.text

        detail = client.get("/avisos/1")
        assert detail.status_code == 200
        assert "Previsualizar correo" in detail.text
        csrf = re.search(r'name="csrf" value="([^"]+)"', detail.text)[1]
        subject = unescape(re.search(r'name="subject"[^>]+value="([^"]+)"', detail.text)[1])
        body = unescape(re.search(r'name="body"[^>]*>(.*?)</textarea>', detail.text, re.S)[1])
        prepare_resp = client.post(
            "/avisos/1/preparar",
            headers={"Origin": ORIGIN},
            data={
                "csrf": csrf,
                "profile": "CV_Caja_Reposicion",
                "recipient": recipient,
                "subject": subject,
                "body": body,
                "filename": "CV_Sintetico.pdf",
            },
        )
        assert prepare_resp.status_code == 303
        preview_url = prepare_resp.headers["location"]
        assert preview_url.startswith("/avisos/1/previa/")

        preview = client.get(preview_url)
        assert preview.status_code == 200
        assert "Confirmar envío" in preview.text
        assert recipient in preview.text
        pdf_resp = client.get(preview_url + "/cv")
        assert pdf_resp.status_code == 200 and pdf_resp.content.startswith(b"%PDF-1.4")

    assert worker_calls == []
    with store.connect() as db:
        outbox = db.execute("SELECT status, mode FROM cit_outbox WHERE notice_id = 1").fetchall()
        attempts = db.execute("SELECT COUNT(*) FROM cit_attempts").fetchone()[0]
    assert [tuple(row) for row in outbox] == [("borrador", "manual")]
    assert attempts == 0
