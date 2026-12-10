"""Transporte SMTP compartido con clasificación por fase del protocolo."""

from __future__ import annotations

import smtplib
import ssl
from contextlib import suppress
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from jobbot.outreach.mailer import ConfigSMTP


def _smtp_result(code: int, stage: str) -> tuple[str, str]:
    outcome = "temporal" if 400 <= code < 500 else "rechazado"
    return outcome, f"SMTP {code} en {stage}"


def enviar_smtp(config: ConfigSMTP, destinatario: str, payload: bytes) -> tuple[str, str]:
    """Devuelve la respuesta de SMTP, manteniendo incierta una caída durante DATA."""
    context = ssl.create_default_context()
    smtp = None
    stage = "conexión"
    try:
        if config.port == 465:
            smtp = smtplib.SMTP_SSL(config.host, config.port, timeout=20, context=context)
        else:
            smtp = smtplib.SMTP(config.host, config.port, timeout=20)
            stage = "TLS"
            smtp.starttls(context=context)
        stage = "autenticación"
        smtp.login(config.user, config.password)
        stage = "remitente"
        code, _ = smtp.mail(config.user)
        if code != 250:
            return _smtp_result(code, stage)
        stage = "destinatario"
        code, _ = smtp.rcpt(destinatario)
        if code not in (250, 251, 252):
            return _smtp_result(code, stage)
        stage = "DATA"
        code, _ = smtp.data(payload)
        if code == 250:
            return "aceptado", "El servidor SMTP aceptó el mensaje"
        return _smtp_result(code, stage)
    except smtplib.SMTPResponseException as exc:
        return _smtp_result(exc.smtp_code, stage)
    except (ssl.SSLError, smtplib.SMTPNotSupportedError):
        if stage == "DATA":
            return "incierto", "La conexión TLS falló durante DATA"
        return "rechazado", f"Revisá la configuración de {stage}"
    except (OSError, smtplib.SMTPException):
        if stage == "DATA":
            return "incierto", "La conexión se interrumpió durante DATA"
        return "temporal", f"La conexión se interrumpió durante {stage}"
    finally:
        if smtp is not None:
            # La sesión se cierra sin reinterpretar el resultado de DATA.
            with suppress(OSError):
                smtp.close()
