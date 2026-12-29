"""Synthetic UI, route, security, and CLI tests for JobBot 3.1 (H3)."""

from __future__ import annotations

import json
import sqlite3
import sys
import types
from contextlib import closing
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from jobbot import search as search_mod
from jobbot import search_cli, search_refresh
from jobbot.cit import search_web, web as cit_web
from jobbot.cit.store import Store
from jobbot.cv.builder import CVCompilationError

ORIGIN = "http://127.0.0.1:8766"
HEADERS = {"Origin": ORIGIN}


def _seed_synthetic_dbs(tmp_path: Path):
    cit_db = tmp_path / "cit.db"
    catalog_db = tmp_path / "catalog.db"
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
            ) VALUES(1,'fp-cajera','Buscamos Cajera part time en Mar del Plata','Cajera','Faro Demo',
                'CV_Caja_Reposicion','jobs@faro.example','',0,'','','','Con correo',1,0,0,NULL,0,'',0,?)""",
            (now,),
        )
        db.execute(
            "INSERT INTO cit_post_notices(post_id,notice_id,image_url) VALUES('p1',1,'')"
        )
    with closing(sqlite3.connect(catalog_db)) as db, db:
        db.execute(
            "CREATE TABLE empresas(nombre,fuente,ubicacion,evidencia_scraping,fecha_scraping,dominio)"
        )
        db.execute(
            "INSERT INTO empresas VALUES(?,?,?,?,?,?)",
            (
                "Costa Demo",
                "web",
                "Mar del Plata",
                json.dumps(
                    {
                        "evidencia": {
                            "vacantes": [
                                {
                                    "title": "Reposición de góndolas",
                                    "reference": "CD-10",
                                    "profiles": ["CV_Caja_Reposicion"],
                                    "email": "rrhh@costa.example",
                                    "evidence": "<script>alert(1)</script> Jornada parcial",
                                    "source_url": "javascript:alert(2)",
                                }
                            ]
                        }
                    }
                ),
                "2026-12-20",
                "costa.example",
            ),
        )
        db.execute(
            "INSERT INTO empresas VALUES(?,?,?,?,?,?)",
            ("ATICMA Demo SRL", "aticma", "Mar del Plata", json.dumps({"vacantes": []}), "2026-12-19", "aticma.example"),
        )
    return store, cit_db, catalog_db


class _FakeTracking:
    """In-memory synthetic implementation of the INVARIANT.md tracking contract."""

    def __init__(self):
        self.profile = {
            "city": "Mar del Plata",
            "roles": ["Caja", "Reposición"],
            "skills": ["POS", "Stock"],
            "experience_months": 6,
            "shifts": ["Parcial"],
            "modalities": ["Presencial"],
            "availability": ["Inmediata"],
            "channels": ["Correo", "WhatsApp"],
            "weights": {key: 10 for key, _ in search_web.WEIGHT_FIELDS},
        }
        self.records: dict[str, dict] = {}
        self.logs: dict[str, list[dict]] = {}
        self.seen_ops: dict[str, dict] = {}
        self.raise_conflict = False
        self.raise_value_error = ""

    def get_profile(self, *, db_path=None):
        return dict(self.profile)

    def save_profile(self, data, *, db_path=None):
        if self.raise_value_error:
            raise ValueError(self.raise_value_error)
        if self.raise_conflict:
            raise RuntimeError("Perfil modificado en otra sesión.")
        self.profile = dict(data)
        return dict(self.profile)

    def list_tracking(self, *, db_path=None):
        return [dict(r) for r in self.records.values()]

    def history(self, target_id, *, db_path=None):
        return [dict(h) for h in self.logs.get(target_id, [])]

    def save_tracking(self, target_id, data, *, db_path=None):
        if self.raise_value_error:
            raise ValueError(self.raise_value_error)
        op_id = data.get("operation_id")
        if op_id and op_id in self.seen_ops:
            return dict(self.seen_ops[op_id])
        tid = target_id or f"manual-{len(self.records) + 1}"
        existing = self.records.get(tid)
        if self.raise_conflict:
            raise RuntimeError("Versión desactualizada.")
        if existing is not None and "version" in data and data["version"] != existing["version"]:
            raise RuntimeError("Versión desactualizada.")
        state = data.get("state", "guardada")
        if state in search_web.APPLIED_STATES and (not data.get("applied_on") or not data.get("channel")):
            raise ValueError("Fecha y canal obligatorios al registrar postulación.")
        rec = {
            "target_id": tid,
            "kind": data.get("kind", "espontanea" if not target_id else "vinculada"),
            "employer": data.get("employer", ""),
            "role": data.get("role", ""),
            "state": state,
            "favorite": bool(data.get("favorite", False)),
            "notes": data.get("notes", ""),
            "applied_on": data.get("applied_on", ""),
            "reminder": data.get("reminder", ""),
            "next_action": data.get("next_action", ""),
            "channel": data.get("channel", ""),
            "cv": data.get("cv", ""),
            "version": (existing["version"] + 1) if existing else 1,
        }
        self.records[tid] = rec
        self.logs.setdefault(tid, []).append(
            {
                "state": rec["state"],
                "created_at": "2026-12-27T12:30:00-03:00",
                "channel": rec["channel"],
                "applied_on": rec["applied_on"],
                "notes": rec["notes"],
            }
        )
        if op_id:
            self.seen_ops[op_id] = dict(rec)
        return dict(rec)


@pytest.fixture
def env31(tmp_path: Path, monkeypatch):
    store, cit_db, catalog_db = _seed_synthetic_dbs(tmp_path)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    for name in ("ATICMA_FILE", "JOBBOT_WEB_SITES", "JOBBOT_SEARCH_SOURCES"):
        monkeypatch.delenv(name, raising=False)
    fake = _FakeTracking()
    fake_mod = types.ModuleType("jobbot.db.tracking")
    fake_mod.STATES = search_web.TRACKING_STATES
    fake_mod.get_profile = fake.get_profile
    fake_mod.save_profile = fake.save_profile
    fake_mod.list_tracking = fake.list_tracking
    fake_mod.history = fake.history
    fake_mod.save_tracking = fake.save_tracking
    monkeypatch.setattr(search_web, "tracking_module", lambda: fake_mod)
    monkeypatch.setattr(cit_web, "tracking_module", lambda: fake_mod)
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)
    return app, store, fake, tmp_path


def _extract_csrf(html: str) -> str:
    for marker in ('name="csrf" value="', 'name="token" value="'):
        if marker in html:
            return html.split(marker, 1)[1].split('"', 1)[0]
    raise AssertionError("No CSRF token found")


def test_standalone_search_app_exposes_only_search_and_assets(tmp_path: Path, monkeypatch):
    _seed_synthetic_dbs(tmp_path)
    monkeypatch.setenv("CIT_DB_PATH", str(tmp_path / "cit.db"))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(tmp_path / "catalog.db"))
    with TestClient(search_web.create_search_app(), base_url=ORIGIN) as client:
        routes = {(r.path, tuple(sorted(r.methods))) for r in client.app.routes}
        assert routes == {
            ("/", ("GET",)), ("/buscar", ("GET",)), ("/buscar/actualizar", ("POST",)),
            ("/static/{asset_path:path}", ("GET",)),
        }
        page = client.get("/buscar?q=cajera")
        assert page.status_code == 200
        assert 'href="/historial"' not in page.text
        assert 'href="/seguimiento"' not in page.text
        assert 'href="/avisos/1"' not in page.text
        assert client.get("/buscar?sort=invalid").status_code == 400


def test_cli_sort_and_enriched_output(monkeypatch, capsys):
    enriched = {
        "items": [
            {
                "role": "Repositor",
                "employer": "Alpha",
                "location": "Mar del Plata",
                "sources": ["Web"],
                "status": "Vigente",
                "channels": ["Correo"],
                "shift": "Parcial",
                "profile": "CV_Caja_Reposicion",
                "published": "2026-12-20",
                "detected": "2026-12-20",
                "score": 40,
                "target_id": "t-low",
                "reasons": [{"criterion": "localidad", "status": "cumplido", "detail": "Mar del Plata"}],
                "tracking": {"state": "revisada"},
                "origins": [{"requirements": [], "evidence": "", "url": "", "form": ""}],
            },
            {
                "role": "Cajera",
                "employer": "Beta",
                "location": "Mar del Plata",
                "sources": ["CIT"],
                "status": "Vigente",
                "channels": ["Correo"],
                "shift": "Parcial",
                "profile": "CV_Caja_Reposicion",
                "published": "2026-12-19",
                "detected": "2026-12-19",
                "score": 92,
                "target_id": "t-high",
                "reasons": [{"criterion": "puesto", "status": "cumplido", "detail": "Caja"}],
                "tracking": {"state": "guardada"},
                "origins": [{"requirements": [], "evidence": "", "url": "", "form": ""}],
            },
        ],
        "warnings": [],
        "states": {},
        "total": 2,
        "jobs": 2,
        "companies": 0,
        "sources": 2,
    }

    def fake_search(*_args, **_kwargs):
        return {**enriched, "items": list(enriched["items"])}

    monkeypatch.setattr(search_cli, "search", fake_search)
    search_cli.run(["caja, reposición", "--orden", "score", "--json"])
    payload = json.loads(capsys.readouterr().out)
    assert [i["target_id"] for i in payload["items"]] == ["t-high", "t-low"]

    search_cli.run(["caja", "--orden", "score"])
    text_out = capsys.readouterr().out
    assert "Puntaje 92/100" in text_out
    assert "Seguimiento guardada" in text_out
    assert "[cumplido] puesto: Caja" in text_out
    assert "ID t-high" in text_out


def test_integrated_navigation_inicio_and_search_reasons(env31, monkeypatch):
    app, _store, fake, _tmp = env31
    fake.save_tracking(
        "t-rem",
        {
            "operation_id": "op-rem-1",
            "kind": "espontanea",
            "employer": "Puerto Norte",
            "role": "Comercial",
            "state": "guardada",
            "favorite": True,
            "reminder": "2026-12-26",
            "next_action": "Llamar mañana",
        },
    )
    def fake_search(*_args, **kwargs):
        return {
            "items": [
                {
                    "role": "Cajera",
                    "employer": "Faro Demo",
                    "location": "Mar del Plata",
                    "sources": ["CIT"],
                    "status": "Vigente",
                    "channels": ["Correo"],
                    "shift": "Parcial",
                    "profile": "CV_Caja_Reposicion",
                    "profiles": ["CV_Caja_Reposicion"],
                    "published": "2026-12-20",
                    "detected": "2026-12-20",
                    "review": False,
                    "notice_id": 1,
                    "application_status": "",
                    "target_id": "cit-1",
                    "score": 88,
                    "reasons": [
                        {"criterion": "puesto", "status": "cumplido", "detail": "Coincide con Caja"},
                        {"criterion": "experiencia", "status": "desconocido", "detail": "No indica mínimo"},
                        {"criterion": "jornada", "status": "deseable", "detail": "Parcial"},
                        {"criterion": "movilidad", "status": "incompatible", "detail": "Exige vehículo"},
                    ],
                    "tracking": {},
                    "origins": [
                        {
                            "source": "CIT",
                            "reference": "F-1",
                            "published": "2026-12-20",
                            "detected": "2026-12-20",
                            "modality": "Presencial",
                            "until": "",
                            "requirements": ["<script>xss</script>"],
                            "evidence": "Aviso de prueba",
                            "url": "https://cit.example/p1",
                            "form": "",
                            "other_urls": [],
                            "notice_id": 1,
                        }
                    ],
                }
            ],
            "warnings": ["ATICMA · Falló la consulta."],
            "states": {"CIT": {"stamp": "2026-12-27T10:00", "error": ""}},
            "total": 1,
            "jobs": 1,
            "companies": 1,
            "sources": 1,
        }

    def with_expired(*args, **kwargs):
        result = fake_search(*args, **kwargs)
        result["items"].append(dict(result["items"][0], role="Vencida sintética", status="Vencida"))
        return result

    monkeypatch.setattr(search_web, "search", with_expired)
    with TestClient(app, base_url=ORIGIN) as client:
        assert "Vencida sintética" not in client.get("/inicio").text
        monkeypatch.setattr(search_web, "search", fake_search)
        inicio = client.get("/inicio")
        assert inicio.status_code == 200
        for href in ("/inicio", "/buscar", "/guardadas", "/buscar?section=companies", "/", "/seguimiento", "/curriculums", "/fuentes", "/configuracion"):
            assert f'href="{href}"' in inicio.text
        for cit_href in ("/", "/telefono", "/presenciales", "/historial", "/descartados"):
            assert f'href="{cit_href}"' in inicio.text
        assert "Puerto Norte" in inicio.text
        assert "88/100" in inicio.text
        assert "ATICMA · Falló la consulta." in inicio.text
        assert "Saltar al contenido" in inicio.text
        assert 'class="mobile"' in inicio.text
        assert "script-src 'nonce-" in inicio.headers["content-security-policy"]

        buscar = client.get("/buscar?q=caja,%20reposici%C3%B3n&sort=score")
        assert buscar.status_code == 200
        assert "88/100" in buscar.text
        assert "Coincide con Caja" in buscar.text
        assert "No indica mínimo" in buscar.text
        assert "Exige vehículo" in buscar.text
        assert "<script>xss</script>" not in buscar.text
        assert 'href="/avisos/1"' in buscar.text
        assert 'href="/preparar?' in buscar.text
        assert 'href="/seguimiento/detalle?target_id=cit-1"' in buscar.text


def test_tracking_manual_validation_conflict_idempotency_and_history(env31):
    app, _store, fake, _tmp = env31
    with TestClient(app, base_url=ORIGIN) as client:
        page = client.get("/seguimiento")
        assert page.status_code == 200
        csrf = _extract_csrf(page.text)

        # Missing CSRF -> 403
        assert client.post("/seguimiento", data={"employer": "X"}, headers=HEADERS).status_code == 403
        # Bad Origin -> 403
        assert client.post("/seguimiento", data={"csrf": csrf, "employer": "X"}, headers={"Origin": "http://evil.example"}).status_code == 403
        # Cross-site fetch -> 403
        assert client.post("/seguimiento", data={"csrf": csrf, "employer": "X"}, headers={**HEADERS, "Sec-Fetch-Site": "cross-site"}).status_code == 403
        # Bad Host -> 400
        assert client.get("/seguimiento", headers={"Host": "evil.example"}).status_code == 400
        # Bad content type -> 415
        assert client.post("/seguimiento", content=b"{}", headers={**HEADERS, "Content-Type": "application/json"}).status_code == 415

        # Applied state requires applied_on and channel -> 422
        bad = client.post(
            "/seguimiento",
            data={"csrf": csrf, "operation_id": "op-bad", "target_id": "", "kind": "espontanea", "employer": "Mar SA", "state": "postulada"},
            headers=HEADERS,
        )
        assert bad.status_code == 422
        assert "fecha de postulación y canal" in bad.text.lower()

        # Valid manual creation with empty target_id
        ok = client.post(
            "/seguimiento",
            data={
                "csrf": csrf,
                "operation_id": "op-ok-1",
                "target_id": "",
                "kind": "espontanea",
                "employer": "Mar SA",
                "role": "Administración",
                "state": "postulada",
                "applied_on": "2026-12-27",
                "channel": "Correo",
                "cv": "CV_FrontOffice",
                "notes": "Enviado manualmente",
                "favorite": "1",
                "next": "/seguimiento",
            },
            headers=HEADERS,
            follow_redirects=False,
        )
        assert ok.status_code == 303
        assert len(fake.records) == 1
        tid = next(iter(fake.records))

        # Replaying same operation_id is idempotent
        dup = client.post(
            "/seguimiento",
            data={
                "csrf": csrf,
                "operation_id": "op-ok-1",
                "target_id": "",
                "kind": "espontanea",
                "employer": "Mar SA",
                "state": "postulada",
                "applied_on": "2026-12-27",
                "channel": "Correo",
            },
            headers=HEADERS,
            follow_redirects=False,
        )
        assert dup.status_code == 303
        assert len(fake.records) == 1

        # Detail shows history
        detail = client.get(f"/seguimiento/detalle?target_id={tid}")
        assert detail.status_code == 200
        assert "Enviado manualmente" in detail.text
        assert "2026-12-27T12:30:00-03:00" in detail.text

        # Stale version triggers 409 conflict preserving draft
        conflict = client.post(
            "/seguimiento",
            data={
                "csrf": csrf,
                "operation_id": "op-conflict",
                "target_id": tid,
                "kind": "espontanea",
                "employer": "Mar SA",
                "state": "entrevista",
                "applied_on": "2026-12-27",
                "channel": "Correo",
                "version": "999",
                "notes": "Mi borrador no perdido",
            },
            headers=HEADERS,
        )
        assert conflict.status_code == 409
        assert "Conflicto de edición" in conflict.text
        assert "Mi borrador no perdido" in conflict.text

        # Guardadas lists favorites
        guardadas = client.get("/guardadas?filtro=favoritas")
        assert guardadas.status_code == 200
        assert "Mar SA" in guardadas.text


def test_prepare_and_curriculums_pdf_without_sending(env31, monkeypatch):
    app, store, fake, _tmp = env31

    async def fake_compile(*_args, **_kwargs):
        return b"%PDF-1.7-synthetic"

    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", fake_compile)
    with TestClient(app, base_url=ORIGIN, client=("127.0.0.1", 12345)) as client:
        prep = client.get(
            "/preparar?target_id=web-1&role=Reposici%C3%B3n&employer=Costa%20Demo&channel=WhatsApp&profile=CV_Caja_Reposicion&notice_id=1"
        )
        assert prep.status_code == 200
        assert "nunca envía correos" in prep.text.lower()
        assert "frame-src 'self'" in prep.headers["content-security-policy"]
        assert "Abrir gestión CIT" not in prep.text
        assert "Costa Demo" in prep.text

        curriculums = client.get("/curriculums")
        assert curriculums.status_code == 200
        assert "CV_Caja_Reposicion" in curriculums.text

        pdf = client.get("/curriculums/CV_Caja_Reposicion/pdf?puesto=Caja&empresa=Costa")
        assert pdf.status_code == 200
        assert pdf.headers["content-type"] == "application/pdf"
        assert pdf.content == b"%PDF-1.7-synthetic"
        assert client.get("/curriculums/INEXISTENTE/pdf").status_code == 404

        # Zero sends and zero automatic tracking mutations
        assert not fake.records
        with store.connect() as db:
            assert db.execute("SELECT COUNT(*) FROM cit_outbox").fetchone()[0] == 0

        # Typst error returns 422 cleanly
        async def fail_compile(*_args, **_kwargs):
            raise CVCompilationError("Typst falló")

        monkeypatch.setattr(cit_web, "compilar_cv_dinamico", fail_compile)
        assert client.get("/curriculums/CV_Caja_Reposicion/pdf").status_code == 422


def test_configuracion_and_fuentes(env31, monkeypatch):
    app, _store, fake, _tmp = env31
    monkeypatch.setenv("JOBBOT_SEARCH_SOURCES", "cit,aticma")
    refreshed = []

    async def fake_refresh(only=None, *, cit_path=None):
        refreshed.append((only, cit_path))

    monkeypatch.setattr(search_web, "refresh", fake_refresh)
    with TestClient(app, base_url=ORIGIN) as client:
        cfg = client.get("/configuracion")
        assert cfg.status_code == 200
        csrf = _extract_csrf(cfg.text)
        assert "Sin experiencia" in cfg.text
        for key, _label in search_web.WEIGHT_FIELDS:
            assert f'name="weight__{key}"' in cfg.text

        # Invalid weight -> 422 preserving user input
        bad = client.post(
            "/configuracion",
            data={"csrf": csrf, "city": "Miramar", "roles": "Caja", "experience_months": "6", "weight__puesto": "150"},
            headers=HEADERS,
        )
        assert bad.status_code == 422
        assert "Miramar" in bad.text

        # Valid save updates all profile fields + weights
        saved = client.post(
            "/configuracion",
            data={
                "csrf": csrf,
                "city": "Mar del Plata",
                "roles": "Caja, Comercial, Sin experiencia",
                "skills": "POS, Ventas",
                "experience_months": "12",
                "shifts": ["Parcial", "Rotativa"],
                "modalities": ["Presencial"],
                "availability": ["Inmediata"],
                "channels": ["Correo", "WhatsApp"],
                **{f"weight__{k}": "15" for k, _ in search_web.WEIGHT_FIELDS},
            },
            headers=HEADERS,
            follow_redirects=False,
        )
        assert saved.status_code == 303
        assert fake.profile["roles"] == ["Caja", "Comercial", "Sin experiencia"]
        assert fake.profile["experience_months"] == 12
        assert len(fake.profile["weights"]) == 11

        # Fuentes manual refresh returns to /fuentes and blocks open redirects
        fuentes = client.get("/fuentes")
        assert fuentes.status_code == 200
        token = _extract_csrf(fuentes.text)
        r = client.post(
            "/buscar/actualizar",
            data={"token": token, "only": "ATICMA", "next": "/fuentes"},
            headers=HEADERS,
            follow_redirects=False,
        )
        assert r.status_code == 303
        assert r.headers["location"] == "/fuentes"
        assert refreshed and refreshed[0][0] == "ATICMA"

        evil = client.post(
            "/buscar/actualizar",
            data={"token": token, "next": "https://evil.example"},
            headers=HEADERS,
            follow_redirects=False,
        )
        assert evil.status_code == 303
        assert evil.headers["location"].startswith("/buscar?")


def test_graceful_degradation_without_tracking_module(tmp_path: Path, monkeypatch):
    store, cit_db, catalog_db = _seed_synthetic_dbs(tmp_path)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    monkeypatch.setattr(search_web, "tracking_module", lambda: None)
    monkeypatch.setattr(cit_web, "tracking_module", lambda: None)
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)
    with TestClient(app, base_url=ORIGIN) as client:
        for path in ("/inicio", "/buscar", "/guardadas", "/seguimiento", "/configuracion", "/fuentes", "/curriculums"):
            assert client.get(path).status_code == 200
        csrf = _extract_csrf(client.get("/seguimiento").text)
        assert client.post("/seguimiento", data={"csrf": csrf, "employer": "X"}, headers=HEADERS).status_code == 503
        assert client.post("/configuracion", data={"csrf": csrf, "city": "MDP"}, headers=HEADERS).status_code == 503


def test_real_backend_tracking_and_config_roundtrip(tmp_path: Path, monkeypatch):
    """Verify UI talks directly to SOL's real jobbot.db.tracking and jobbot.ranking."""
    store, cit_db, catalog_db = _seed_synthetic_dbs(tmp_path)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)
    with TestClient(app, base_url=ORIGIN) as client:
        # Save real profile with all 11 ranking weights (including ASCII antiguedad)
        cfg = client.get("/configuracion")
        assert cfg.status_code == 200
        csrf = _extract_csrf(cfg.text)
        saved_cfg = client.post(
            "/configuracion",
            data={
                "csrf": csrf,
                "city": "Mar del Plata",
                "roles": "Caja, Reposición, Atención al cliente",
                "skills": "POS, stock",
                "experience_months": "6",
                "max_age_days": "45",
                "shifts": ["Parcial"],
                "modalities": ["Presencial"],
                "availability": ["Inmediata"],
                "channels": ["Correo", "WhatsApp"],
                **{f"weight__{k}": "10" for k, _ in search_web.WEIGHT_FIELDS},
            },
            headers=HEADERS,
            follow_redirects=False,
        )
        assert saved_cfg.status_code == 303
        reloaded = client.get("/configuracion")
        assert reloaded.status_code == 200
        assert 'value="45"' in reloaded.text

        # Save manual spontaneous tracking record and reload /seguimiento & /inicio
        seg = client.get("/seguimiento")
        assert seg.status_code == 200
        csrf = _extract_csrf(seg.text)
        created = client.post(
            "/seguimiento",
            data={
                "csrf": csrf,
                "operation_id": "op-real-1",
                "target_id": "",
                "kind": "espontanea",
                "employer": "ATICMA Demo SRL",
                "role": "",
                "state": "postulada",
                "applied_on": "2026-12-27",
                "channel": "Correo",
                "reminder": "2027-01-03",
                "notes": "Persiste en SQLite real",
                "favorite": "1",
                "next": "/seguimiento",
            },
            headers=HEADERS,
            follow_redirects=False,
        )
        assert created.status_code == 303
        board = client.get("/seguimiento?kind=espontanea")
        assert board.status_code == 200
        assert "ATICMA Demo SRL" in board.text
        assert "Persiste en SQLite real" in board.text
        inicio = client.get("/inicio")
        assert inicio.status_code == 200
        assert "2027-01-03" in inicio.text
        buscar = client.get("/buscar?q=cajera&sort=score")
        assert buscar.status_code == 200
        assert "/100" in buscar.text


def _extract_input_value(html: str, name: str) -> str:
    marker = f'name="{name}"'
    idx = html.find(marker)
    assert idx != -1, f"Input {name} not found"
    tag = html[html.rfind("<", 0, idx) : html.find(">", idx) + 1]
    val_marker = 'value="'
    v_idx = tag.find(val_marker)
    if v_idx == -1:
        return ""
    return tag[v_idx + len(val_marker) :].split('"', 1)[0]


@pytest.mark.parametrize("newline", ["\n", "\r\n", "\r"], ids=["lf", "browser-crlf", "cr"])
def test_h5_partial_tracking_lifecycle_and_restart(tmp_path: Path, monkeypatch, newline):
    """Preserve all fields across guardadas -> preparar -> postulada -> buscar quick note -> restart."""
    from jobbot.db import tracking as real_tracking

    store, cit_db, catalog_db = _seed_synthetic_dbs(tmp_path)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)

    with TestClient(app, base_url=ORIGIN) as client:
        # Discover real target_id from /buscar
        items = search_mod.search("cajera", cit_path=cit_db)["items"]
        assert len(items) == 1
        tid = items[0]["target_id"]
        assert tid.startswith("vac-")

        # Seed rich saved favorite record via detail form
        detail = client.get(f"/seguimiento/detalle?target_id={tid}")
        csrf = _extract_csrf(detail.text)
        res = client.post(
            "/seguimiento",
            data={
                "csrf": csrf,
                "operation_id": _extract_input_value(detail.text, "operation_id"),
                "target_id": tid,
                "kind": "vinculada",
                "employer": "Faro Demo",
                "role": "Cajera",
                "state": "guardada",
                "favorite": ["0", "1"],
                "notes": f"Nota inicial H5{newline}Segunda línea",
                "reminder": "2027-01-10",
                "next_action": "Revisar horarios",
                "channel": "WhatsApp",
                "cv": "CV_Caja_Reposicion",
                "next": f"/seguimiento/detalle?target_id={tid}",
            },
            headers=HEADERS,
            follow_redirects=False,
        )
        assert res.status_code == 303

        # Toggle guardada -> por_preparar from /guardadas without sending other fields
        guardadas = client.get("/guardadas?filtro=guardada")
        assert guardadas.status_code == 200
        assert "Faro Demo" in guardadas.text
        g_idx = guardadas.text.find('value="por_preparar"')
        assert g_idx != -1
        g_form = guardadas.text[guardadas.text.rfind("<form", 0, g_idx) : guardadas.text.find("</form>", g_idx) + 7]
        res = client.post(
            "/seguimiento",
            data={
                "csrf": _extract_input_value(g_form, "csrf"),
                "operation_id": _extract_input_value(g_form, "operation_id"),
                "target_id": _extract_input_value(g_form, "target_id"),
                "version": _extract_input_value(g_form, "version"),
                "state": _extract_input_value(g_form, "state"),
                "next": _extract_input_value(g_form, "next"),
            },
            headers=HEADERS,
            follow_redirects=False,
        )
        assert res.status_code == 303
        rec = real_tracking.list_tracking()[0]
        assert rec["state"] == "por_preparar"
        assert rec["favorite"] is True
        assert rec["notes"] == "Nota inicial H5\nSegunda línea"
        assert rec["reminder"] == "2027-01-10"
        assert rec["next_action"] == "Revisar horarios"
        assert rec["channel"] == "WhatsApp"
        assert rec["cv"] == "CV_Caja_Reposicion"

        # /preparar preloads existing values and preserves all fields on 422
        prep = client.get(f"/preparar?target_id={tid}")
        assert prep.status_code == 200
        assert '>Nota inicial H5\nSegunda línea</textarea>' in prep.text
        assert "2027-01-10" in prep.text
        assert "Revisar horarios" in prep.text
        assert "Favorita" in prep.text
        assert 'value="WhatsApp"' in prep.text
        assert 'value="CV_Caja_Reposicion"' in prep.text

        p_idx = prep.text.find('action="/seguimiento"')
        p_form = prep.text[prep.text.rfind("<form", 0, p_idx) : prep.text.find("</form>", p_idx) + 7]
        bad = client.post(
            "/seguimiento",
            data={
                "csrf": _extract_input_value(p_form, "csrf"),
                "operation_id": _extract_input_value(p_form, "operation_id"),
                "target_id": tid,
                "version": _extract_input_value(p_form, "version"),
                "cv": "CV_Caja_Reposicion",
                "channel": "WhatsApp",
                "state": "postulada",
                "applied_on": "",
                "notes": "Nota antes de error",
            },
            headers=HEADERS,
        )
        assert bad.status_code == 422
        assert "2027-01-10" in bad.text
        assert "Revisar horarios" in bad.text
        assert "Nota antes de error" in bad.text
        assert 'name="favorite" value="1" checked' in bad.text

        # Submit postulada with applied_on from /preparar
        ok = client.post(
            "/seguimiento",
            data={
                "csrf": _extract_input_value(p_form, "csrf"),
                "operation_id": "op-prep-postulada",
                "target_id": tid,
                "version": _extract_input_value(p_form, "version"),
                "cv": "CV_Caja_Reposicion",
                "channel": "WhatsApp",
                "state": "postulada",
                "applied_on": "2026-12-27",
                "notes": "Postulada manual H5",
                "next": f"/seguimiento/detalle?target_id={tid}",
            },
            headers=HEADERS,
            follow_redirects=False,
        )
        assert ok.status_code == 303

        favorites = client.get("/guardadas?filtro=favoritas")
        assert "Faro Demo" in favorites.text
        assert "Dejar guardada" not in favorites.text

        # /buscar quick note must NOT downgrade postulada and uncheck favorite via sentinel
        buscar = client.get("/buscar?q=cajera")
        assert buscar.status_code == 200
        b_idx = buscar.text.find('action="/seguimiento"')
        b_form = buscar.text[buscar.text.rfind("<form", 0, b_idx) : buscar.text.find("</form>", b_idx) + 7]
        assert 'name="state"' not in b_form
        assert 'name="favorite" value="0"' in b_form
        assert "Postulada" in b_form
        res = client.post(
            "/seguimiento",
            data={
                "csrf": _extract_input_value(b_form, "csrf"),
                "operation_id": _extract_input_value(b_form, "operation_id"),
                "target_id": tid,
                "version": _extract_input_value(b_form, "version"),
                "notes": f"Nota actualizada en buscar{newline}Llamar",
                "favorite": "0",
                "next": "/buscar?q=cajera",
            },
            headers=HEADERS,
            follow_redirects=False,
        )
        assert res.status_code == 303

    # Restart app against the exact same temporary SQLite files
    restarted_store = Store(cit_db)
    restarted_app = cit_web.create_app(restarted_store, frozenset(), port=8766, start_workers=False)
    with TestClient(restarted_app, base_url=ORIGIN) as client:
        rec = real_tracking.list_tracking()[0]
        assert rec["state"] == "postulada"
        assert rec["applied_on"] == "2026-12-27"
        assert rec["favorite"] is False
        assert rec["notes"] == "Nota actualizada en buscar\nLlamar"
        assert rec["reminder"] == "2027-01-10"
        assert rec["next_action"] == "Revisar horarios"
        assert rec["channel"] == "WhatsApp"
        assert rec["cv"] == "CV_Caja_Reposicion"
        detail = client.get(f"/seguimiento/detalle?target_id={tid}")
        assert detail.status_code == 200
        assert "Nota actualizada en buscar" in detail.text
        assert "2027-01-10" in detail.text
        assert "Revisar horarios" in detail.text
        assert "Postulada" in detail.text


def test_h5_new_emp_detail_defaults_to_espontanea(tmp_path: Path, monkeypatch):
    """Opening /seguimiento/detalle?target_id=emp-... fixes kind=espontanea and saves without 422."""
    from jobbot.db import tracking as real_tracking

    store, cit_db, catalog_db = _seed_synthetic_dbs(tmp_path)
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)
    with TestClient(app, base_url=ORIGIN) as client:
        tid = "emp-aticma-demo"
        detail = client.get(f"/seguimiento/detalle?target_id={tid}")
        assert detail.status_code == 200
        assert 'name="kind" value="espontanea"' in detail.text
        assert 'readonly value="Espontánea"' in detail.text
        assert 'name="role" value=""' in detail.text
        saved = client.post(
            "/seguimiento",
            data={
                "csrf": _extract_csrf(detail.text),
                "operation_id": _extract_input_value(detail.text, "operation_id"),
                "target_id": tid,
                "kind": "espontanea",
                "employer": "ATICMA Demo SRL",
                "role": "",
                "state": "guardada",
                "notes": "Espontánea directa",
                "favorite": "0",
                "next": f"/seguimiento/detalle?target_id={tid}",
            },
            headers=HEADERS,
            follow_redirects=False,
        )
        assert saved.status_code == 303
        rec = real_tracking.list_tracking()[0]
        assert rec["target_id"] == tid
        assert rec["kind"] == "espontanea"
        assert rec["role"] == ""
        assert rec["employer"] == "ATICMA Demo SRL"


def test_h5_search_uses_profile_city_and_explicit_empty(tmp_path: Path, monkeypatch):
    """Integrated /buscar defaults to editable profile city (Miramar) and honors explicit city=."""
    store, cit_db, catalog_db = _seed_synthetic_dbs(tmp_path)
    with closing(sqlite3.connect(catalog_db)) as db, db:
        db.execute(
            "INSERT INTO empresas VALUES(?,?,?,?,?,?)",
            (
                "Miramar Demo",
                "web",
                "Miramar",
                json.dumps(
                    {
                        "evidencia": {
                            "vacantes": [
                                {"title": "Atención al cliente", "reference": "MM-1", "source_url": "https://miramar.example/1"}
                            ]
                        }
                    }
                ),
                "2026-12-21",
                "miramar.example",
            ),
        )
    monkeypatch.setenv("CIT_DB_PATH", str(cit_db))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog_db))
    app = cit_web.create_app(store, frozenset(), port=8766, start_workers=False)
    with TestClient(app, base_url=ORIGIN) as client:
        cfg = client.get("/configuracion")
        csrf = _extract_csrf(cfg.text)
        res = client.post(
            "/configuracion",
            data={"csrf": csrf, "city": "Miramar", "roles": "Atención al cliente, Caja"},
            headers=HEADERS,
            follow_redirects=False,
        )
        assert res.status_code == 303

        inicio = client.get("/inicio")
        assert inicio.status_code == 200
        assert 'value="Miramar"' in inicio.text

        assert "Miramar Demo" in inicio.text
        assert "Faro Demo" not in inicio.text

        # Default integrated /buscar applies profile city Miramar
        default_search = client.get("/buscar")
        assert default_search.status_code == 200
        assert 'value="Miramar"' in default_search.text
        assert "Miramar Demo" in default_search.text
        assert "Faro Demo" not in default_search.text

        # Explicit empty city shows all localities
        all_cities = client.get("/buscar?city=")
        assert all_cities.status_code == 200
        assert "Miramar Demo" in all_cities.text
        assert "Faro Demo" in all_cities.text

        # Explicit override works
        mdp = client.get("/buscar?city=Mar+del+Plata")
        assert mdp.status_code == 200
        assert "Faro Demo" in mdp.text
        assert "Miramar Demo" not in mdp.text


def test_h5_pdf_iframe_csp_same_origin_only(env31, monkeypatch):
    """Inline CV PDF allows same-origin framing; downloads, errors, and HTML stay frame-ancestors 'none'."""
    app, _store, _fake, _tmp = env31

    async def fake_compile(*_args, **_kwargs):
        return b"%PDF-1.7-iframe-test"

    monkeypatch.setattr(cit_web, "compilar_cv_dinamico", fake_compile)
    with TestClient(app, base_url=ORIGIN) as client:
        prep = client.get("/preparar?profile=CV_Caja_Reposicion&role=Caja&employer=Demo")
        assert prep.status_code == 200
        assert "frame-ancestors 'none'" in prep.headers["content-security-policy"]
        assert "frame-src 'self'" in prep.headers["content-security-policy"]
        assert "<iframe" in prep.text
        assert "Abrir PDF ↗" in prep.text

        pdf_inline = client.get("/curriculums/CV_Caja_Reposicion/pdf?puesto=Caja&empresa=Demo")
        assert pdf_inline.status_code == 200
        assert pdf_inline.headers["content-type"] == "application/pdf"
        assert "frame-ancestors 'self'" in pdf_inline.headers["content-security-policy"]
        assert pdf_inline.headers["x-content-type-options"] == "nosniff"
        assert pdf_inline.headers["cache-control"] == "no-store"

        pdf_dl = client.get("/curriculums/CV_Caja_Reposicion/pdf?descargar=yes")
        assert pdf_dl.status_code == 200
        assert "frame-ancestors 'none'" in pdf_dl.headers["content-security-policy"]

        bad_pdf = client.get("/curriculums/INEXISTENTE/pdf")
        assert bad_pdf.status_code == 404
        assert "frame-ancestors 'none'" in bad_pdf.headers["content-security-policy"]

        for path in ("/inicio", "/buscar", "/guardadas", "/seguimiento", "/curriculums", "/fuentes", "/configuracion"):
            resp = client.get(path)
            assert resp.status_code == 200
            assert "frame-ancestors 'none'" in resp.headers["content-security-policy"]
