"""Regresiones locales de revisión, concurrencia y fallo abrupto."""

from __future__ import annotations

import asyncio
import os
import smtplib
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import time

import pytest

from jobbot.cv import profiles
from jobbot.db import applications, manager
from jobbot.outreach import mailer, wa_sender
from jobbot.outreach.addresses import validar_destinatario
from jobbot.outreach.transport import enviar_smtp

RECIPIENT = "rrhh@empresa.test"
SENDER = "persona@sender.test"
NUMBER = "+5492235555555"
PROFILE = "CV_Soporte_IT"
URL = "https://empresa.test/trabajo"


@pytest.fixture
def campaign(tmp_path, monkeypatch):
    db = tmp_path / "jobbot.db"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(db))
    monkeypatch.setenv("JOBBOT_CANDIDATE_FILE", "")
    monkeypatch.setenv("SMTP_USER", SENDER)
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    monkeypatch.setattr("tempfile.tempdir", str(tmp_path))
    monkeypatch.setattr(profiles, "CANDIDATE_CONFIGURED", True)
    monkeypatch.setattr(profiles, "perfil_configurado", lambda profile: profile == PROFILE)
    monkeypatch.setattr(mailer.ConfigSMTP, "from_env", lambda: mailer.ConfigSMTP(
        "smtp.test", 587, SENDER, "simulada", "Persona de prueba", "",
    ))

    async def compile_pdf(*args, **kwargs):
        assert kwargs["perfil_cv"] == PROFILE
        return b"%PDF-archivo de prueba"

    monkeypatch.setattr(mailer, "compilar_cv_dinamico", compile_pdf)
    manager.init_db()
    company_id = manager.persistir_scrape(
        nombre="Empresa de prueba", dominio="empresa.test", rubro="servicios IT",
        perfil_cv=PROFILE, score=80,
        contactos=[(RECIPIENT, "RRHH", 1), (NUMBER, "WhatsApp", 3)],
        evidencia={"contactos": [
            {"valor": RECIPIENT, "tipo": "RRHH", "confianza": "verificada", "fuente_url": URL},
            {"valor": NUMBER, "tipo": "WhatsApp", "confianza": "sin_verificar", "fuente_url": URL},
        ]},
    )
    return company_id


def test_dry_run_uses_no_transport_or_credentials(campaign, monkeypatch):
    def prohibited(*args, **kwargs):
        raise AssertionError("La simulación no consulta al proveedor")

    monkeypatch.setattr(mailer.ConfigSMTP, "from_env", prohibited)
    monkeypatch.setattr(mailer, "enviar_smtp", prohibited)
    monkeypatch.delenv("SMTP_USER", raising=False)
    result = asyncio.run(mailer.procesar_envios_pendientes(dry_run=True, empresa_id=campaign))
    assert result["preparadas"] == 1 and result["revision"] is None and result["aceptadas"] == 0
    wa = asyncio.run(wa_sender.procesar_envios_wa(dry_run=True, empresa_id=campaign))
    assert wa["preparados"] == 1 and wa["revisiones"][0]["url"].startswith(f"https://wa.me/{NUMBER[1:]}?")
    with manager.get_connection() as conn:
        assert conn.execute("SELECT COUNT(*) FROM postulaciones").fetchone()[0] == 0


def test_review_dispatches_exact_artifact_once(campaign, monkeypatch):
    transmissions = []

    def smtp_stub(config, recipient, payload):
        transmissions.append((config.user, recipient, payload))
        return "aceptado", "SMTP simulado"

    monkeypatch.setattr(mailer, "enviar_smtp", smtp_stub)
    result = asyncio.run(mailer.procesar_envios_pendientes(empresa_id=campaign))
    review = result["revision"]
    eml = Path(review["ruta"])
    assert eml.stat().st_mode & 0o777 == 0o600
    approved = eml.read_bytes()
    with pytest.raises(applications.RevisionInvalida):
        asyncio.run(mailer.procesar_envios_pendientes(empresa_id=campaign, enviar=True, confirmacion="incorrecta"))
    result = asyncio.run(mailer.procesar_envios_pendientes(empresa_id=campaign, enviar=True, confirmacion=review["token"]))
    assert result["aceptadas"] == 1
    assert not eml.exists()
    with pytest.raises(applications.RevisionInvalida):
        asyncio.run(mailer.procesar_envios_pendientes(empresa_id=campaign, enviar=True, confirmacion=review["token"]))
    assert transmissions == [(SENDER, RECIPIENT, approved)]
    with manager.get_connection() as conn:
        row = conn.execute("SELECT estado, eml, destinatario, message_id FROM postulaciones").fetchone()
        assert tuple(row)[:3] == ("aceptado", None, RECIPIENT)
        assert row["message_id"].encode() in approved


def test_altered_review_cannot_reach_transport(campaign):
    review = asyncio.run(mailer.procesar_envios_pendientes(empresa_id=campaign))["revision"]
    Path(review["ruta"]).write_text("Revisión alterada", encoding="utf-8")
    with pytest.raises(applications.RevisionInvalida, match="archivo de revisión cambió"):
        asyncio.run(mailer.procesar_envios_pendientes(empresa_id=campaign, enviar=True, confirmacion=review["token"]))


def test_conflicting_openings_do_not_prepare_sector_fallback(campaign):
    with manager.get_connection() as conn:
        conn.execute("""
            UPDATE empresas SET evidencia_scraping = json_set(evidencia_scraping, '$.evidencia', json(?))
            WHERE id = ?
        """, ('{"vacantes":[{"puesto":"QA"},{"puesto":"Barista"}],"perfil_vacante":null}', campaign))
    result = asyncio.run(mailer.procesar_envios_pendientes(empresa_id=campaign))
    assert result["candidatas"] == [] and "vacantes" in result["detalle"]


def test_exclusion_invalidates_prepared_revision(campaign):
    review = asyncio.run(mailer.procesar_envios_pendientes(empresa_id=campaign))["revision"]
    mailer.excluir_destinatario(RECIPIENT.upper())
    assert applications.esta_excluido(RECIPIENT)
    with pytest.raises(applications.RevisionInvalida):
        asyncio.run(mailer.procesar_envios_pendientes(empresa_id=campaign, enviar=True, confirmacion=review["token"]))
    result = asyncio.run(mailer.procesar_envios_pendientes(empresa_id=campaign))
    assert result["omitidas"] == 1 and "excluido" in result["detalle"]
    mailer.reincorporar_destinatario(RECIPIENT)
    assert not applications.esta_excluido(RECIPIENT)


def test_explicit_review_required_with_verified_contact(campaign):
    with manager.get_connection() as conn:
        conn.execute("UPDATE empresas SET evidencia_scraping = '{}' WHERE id = ?", (campaign,))
    result = asyncio.run(mailer.procesar_envios_pendientes(empresa_id=campaign))
    assert result["candidatas"] == [] and "verificado" in result["detalle"]


def test_concurrent_claims_allow_one_reservation(campaign):
    review = asyncio.run(mailer.procesar_envios_pendientes(empresa_id=campaign))["revision"]

    def claim(_):
        try:
            return applications.reclamar_revision(campaign, review["token"], SENDER, None)["id"]
        except applications.RevisionInvalida:
            return None

    with ThreadPoolExecutor(max_workers=8) as pool:
        reservations = list(pool.map(claim, range(8)))
    assert sum(result is not None for result in reservations) == 1


def _run_child(script, *args):
    source = Path(__file__).resolve().parents[1] / "src"
    return subprocess.run(
        [sys.executable, "-c", script, *map(str, args)],
        env={**os.environ, "PYTHONPATH": str(source)}, check=False, timeout=10,
    )


def test_abrupt_exit_preserves_reservation_and_rolls_back_uncommitted_write(campaign):
    review = asyncio.run(mailer.procesar_envios_pendientes(empresa_id=campaign))["revision"]
    worker = _run_child("""
import os, sys
from jobbot.db.applications import reclamar_revision
from jobbot.db.manager import get_connection
reclamar_revision(int(sys.argv[1]), sys.argv[2], sys.argv[3], None)
with get_connection() as db:
    db.execute("UPDATE empresas SET score = -1 WHERE id = ?", (int(sys.argv[1]),))
    os._exit(91)
""", campaign, review["token"], SENDER)
    assert worker.returncode == 91
    with manager.get_connection() as conn:
        assert conn.execute("SELECT score FROM empresas WHERE id = ?", (campaign,)).fetchone()[0] == 80
        assert conn.execute("SELECT estado FROM postulaciones").fetchone()[0] == "enviando"
        conn.execute("UPDATE postulaciones SET iniciada = ?", (int(time()) - applications.UNCERTAIN_AFTER - 1,))
    with pytest.raises(applications.RevisionInvalida):
        applications.reclamar_revision(campaign, review["token"], SENDER, None)
    with manager.get_connection() as conn:
        assert conn.execute("SELECT estado, eml FROM postulaciones").fetchone()[:] == ("incierto", None)
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def test_failed_contact_write_rolls_back_scoring(campaign):
    with pytest.raises(ValueError):
        manager.persistir_scrape(
            nombre="Empresa de prueba", dominio="empresa.test", score=10,
            contactos=[("hola@empresa.test", "General", -1)],
        )
    assert manager.get_empresa_by_dominio("empresa.test")["score"] == 80


@pytest.mark.parametrize("address", ["A <b@host.test>", "a@host.test,b@host.test", "x\n@y.test", "x@localhost", "a..b@host.test"])
def test_rejects_non_single_recipient(address):
    with pytest.raises(ValueError):
        validar_destinatario(address)


@pytest.mark.parametrize("code,expected", [(250, "aceptado"), (451, "temporal"), (550, "rechazado")])
def test_explicit_smtp_status_with_tls(code, expected, monkeypatch):
    class SMTPStub:
        def __init__(self, *args, context, **kwargs):
            assert context.check_hostname

        def login(self, user, password):
            assert user == SENDER

        def mail(self, _sender):
            return 250, b"ok"

        def rcpt(self, recipient):
            assert recipient == RECIPIENT
            return 250, b"ok"

        def data(self, _payload):
            return code, b"simulado"

        def close(self):
            raise OSError("Desconexión posterior a DATA")

    monkeypatch.setattr(smtplib, "SMTP_SSL", SMTPStub)
    result = enviar_smtp(mailer.ConfigSMTP("smtp.test", 465, SENDER, "clave", "Persona", ""), RECIPIENT, b"stub")
    assert result[0] == expected
