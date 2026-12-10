"""Evita que pruebas ordinarias carguen un perfil privado o abran SMTP real."""

import os
import smtplib

import pytest

os.environ["JOBBOT_CANDIDATE_FILE"] = ""


@pytest.fixture(autouse=True)
def block_smtp(monkeypatch):
    def prohibited(*args, **kwargs):
        raise AssertionError("SMTP real no está habilitado en las pruebas")

    monkeypatch.setattr(smtplib, "SMTP", prohibited)
    monkeypatch.setattr(smtplib, "SMTP_SSL", prohibited)
