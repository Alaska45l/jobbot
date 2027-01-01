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
        } == {("/", ("GET",)), ("/buscar", ("GET",)), ("/buscar/actualizar", ("POST",))}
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


def test_incomplete_legacy_and_missing_source(sample):
    sample[0].unlink()
    with closing(sqlite3.connect(sample[1])) as db, db:
        db.execute(
            "INSERT INTO empresas VALUES('Otra','web',NULL,'not json',NULL,NULL)"
        )
    result = search("soporte")
    assert result["total"] == 1 and result["warnings"]
    assert search(section="companies")["total"] == 2


def test_refresh_keeps_good_data_and_never_refreshes_on_get(sample, monkeypatch):
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "cit,web,aticma")
    monkeypatch.setenv("JOBBOT_WEB_SITES", "web.example")
    calls = []

    async def collect(source):
        calls.append(source)
        if source == "CIT" and len(calls) > 2:
            raise OSError("private diagnostic")
        return [
            search_refresh.listing(
                source,
                {
                    "title": "Reposición",
                    "reference": "OT-1",
                    "employer": "Ejemplo",
                    "location": CITY,
                },
            )
        ]

    monkeypatch.setattr(search_refresh, "collect", collect)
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
        assert calls == ["CIT", "Web", "CIT", "Web"]
        assert "private diagnostic" not in result.text
        assert (
            result.context["states"]["CIT"]["stamp"]
            and result.context["states"]["CIT"]["error"]
        )
        assert result.context["states"]["ATICMA"]["error"]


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
    entries = asyncio.run(search_refresh.collect("CIT"))
    assert len(entries) == 1 and entries[0]["reference"] == "FS-21"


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
        assert all(row["status"] == "Sin confirmar" for row in r.context["rows"])
        assert 'name="hide_expired" value="1" checked' in r.text
        assert client.get("/buscar?hide_expired=0").status_code == 400
        assert client.get("/buscar?section=companies&hide_expired=1").context["total"] == 1
        assert client.get("/buscar").context["total"] == 3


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
