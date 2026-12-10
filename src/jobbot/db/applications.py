"""Borradores revisables y reserva duradera antes de un intento SMTP."""

from __future__ import annotations

import secrets
import sqlite3
from time import time

from jobbot.db.manager import COOLDOWN_DAYS, get_connection, ruta_base


REVIEW_AGE = 24 * 60 * 60
UNCERTAIN_AFTER = 15 * 60
DAILY_LIMIT = 10

_DDL = (
    """
    CREATE TABLE IF NOT EXISTS postulaciones (
        id INTEGER PRIMARY KEY,
        empresa_id INTEGER NOT NULL REFERENCES empresas(id),
        contacto_id INTEGER NOT NULL REFERENCES contactos(id),
        token TEXT NOT NULL UNIQUE,
        perfil TEXT NOT NULL,
        fecha_scraping TEXT NOT NULL,
        destinatario TEXT NOT NULL,
        clave_destinatario TEXT NOT NULL,
        remitente TEXT NOT NULL,
        asunto TEXT NOT NULL,
        message_id TEXT NOT NULL UNIQUE,
        estado TEXT NOT NULL CHECK (estado IN (
            'borrador', 'enviando', 'aceptado', 'temporal', 'rechazado', 'incierto', 'obsoleto'
        )),
        creada INTEGER NOT NULL,
        iniciada INTEGER,
        finalizada INTEGER,
        detalle TEXT NOT NULL DEFAULT '',
        ruta_eml TEXT NOT NULL,
        eml BLOB
    ) STRICT
    """,
    "CREATE INDEX IF NOT EXISTS postulaciones_empresa ON postulaciones(empresa_id, estado, iniciada)",
    "CREATE INDEX IF NOT EXISTS postulaciones_destinatario ON postulaciones(clave_destinatario, estado, iniciada)",
    "CREATE INDEX IF NOT EXISTS postulaciones_intentos ON postulaciones(iniciada)",
    """
    CREATE TABLE IF NOT EXISTS destinatarios_excluidos (
        clave_destinatario TEXT PRIMARY KEY,
        fecha INTEGER NOT NULL
    ) STRICT
    """,
)


class RevisionInvalida(ValueError):
    """El borrador no puede pasar a transporte."""


def init_applications(conn: sqlite3.Connection) -> None:
    for statement in _DDL:
        conn.execute(statement)


def exclusion(destinatario: str, excluido: bool) -> None:
    clave = destinatario.casefold()
    with get_connection() as conn:
        if excluido:
            conn.execute("INSERT OR IGNORE INTO destinatarios_excluidos VALUES (?, ?)", (clave, int(time())))
            conn.execute("""
                UPDATE postulaciones SET estado = 'obsoleto', eml = NULL, detalle = 'Destinatario excluido'
                WHERE clave_destinatario = ? AND estado = 'borrador'
            """, (clave,))
        else:
            conn.execute("DELETE FROM destinatarios_excluidos WHERE clave_destinatario = ?", (clave,))


def esta_excluido(destinatario: str) -> bool:
    path = ruta_base()
    if not path.is_file():
        return False
    with get_connection(path) as conn:
        if conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'destinatarios_excluidos'").fetchone() is None:
            return False
        return _esta_excluido(conn, destinatario.casefold())


def _esta_excluido(conn: sqlite3.Connection, clave_destinatario: str) -> bool:
    return conn.execute("""
        SELECT 1 FROM destinatarios_excluidos WHERE clave_destinatario = ?
    """, (clave_destinatario,)).fetchone() is not None


def _bloqueo(conn: sqlite3.Connection, empresa_id: int, clave: str, now: int) -> str:
    if _esta_excluido(conn, clave):
        return "El destinatario está excluido."
    cooldown = now - COOLDOWN_DAYS * 86_400
    if conn.execute("""
        SELECT 1 FROM campanas_envios
        WHERE empresa_id = ? AND unixepoch(fecha_envio) >= ?
          AND (estado IN ('enviado', 'pendiente', 'respondido') OR estado = '')
        LIMIT 1
    """, (empresa_id, cooldown)).fetchone():
        return "La empresa figura en el historial reciente."
    if conn.execute("""
        SELECT 1 FROM postulaciones
        WHERE (empresa_id = ? OR clave_destinatario = ?) AND (
            estado IN ('enviando', 'incierto') OR (estado = 'aceptado' AND iniciada >= ?)
            OR (estado = 'temporal' AND iniciada >= ?)
        ) LIMIT 1
    """, (empresa_id, clave, cooldown, now - UNCERTAIN_AFTER)).fetchone():
        return "Hay un intento reciente o pendiente de verificar."
    return ""


def bloqueo_postulacion(empresa_id: int, destinatario: str, *, conn: sqlite3.Connection | None = None) -> str:
    if conn is not None:
        return _bloqueo(conn, empresa_id, destinatario.casefold(), int(time()))
    with get_connection() as conn:
        return _bloqueo(conn, empresa_id, destinatario.casefold(), int(time()))


def _limpiar_estados(conn: sqlite3.Connection, now: int) -> None:
    conn.execute("""
        UPDATE postulaciones
        SET estado = 'incierto', finalizada = ?, eml = NULL, detalle = 'Intento interrumpido'
        WHERE estado = 'enviando' AND iniciada < ?
    """, (now, now - UNCERTAIN_AFTER))
    conn.execute("""
        UPDATE postulaciones SET estado = 'obsoleto', detalle = 'Borrador vencido', eml = NULL
        WHERE estado = 'borrador' AND creada < ?
    """, (now - REVIEW_AGE,))


def guardar_revision(
    *, empresa_id: int, contacto_id: int, perfil: str, fecha_scraping: str,
    destinatario: str, remitente: str, asunto: str, message_id: str, ruta_eml: str, eml: bytes,
) -> str:
    now = int(time())
    token = secrets.token_hex(16)
    clave = destinatario.casefold()
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _limpiar_estados(conn, now)
        blocked = _bloqueo(conn, empresa_id, clave, now)
        if blocked:
            raise RevisionInvalida(blocked)
        conn.execute("""
            UPDATE postulaciones SET estado = 'obsoleto', detalle = 'Borrador reemplazado', eml = NULL
            WHERE empresa_id = ? AND estado = 'borrador'
        """, (empresa_id,))
        conn.execute("""
            INSERT INTO postulaciones (
                empresa_id, contacto_id, token, perfil, fecha_scraping, destinatario, clave_destinatario,
                remitente, asunto, message_id, estado, creada, ruta_eml, eml
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'borrador', ?, ?, ?)
        """, (empresa_id, contacto_id, token, perfil, fecha_scraping, destinatario, clave,
              remitente, asunto, message_id, now, ruta_eml, eml))
    return token


def reclamar_revision(
    empresa_id: int, token: str, remitente: str, fuente: str | None,
) -> sqlite3.Row:
    now = int(time())
    # La recuperación se confirma incluso cuando el borrador pedido ya no existe.
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _limpiar_estados(conn, now)
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("""
            SELECT p.*, e.evidencia_scraping FROM postulaciones p
            JOIN empresas e ON e.id = p.empresa_id
            JOIN contactos c ON c.id = p.contacto_id AND c.empresa_id = e.id
            WHERE p.empresa_id = ? AND p.token = ? AND p.estado = 'borrador' AND p.eml IS NOT NULL
              AND p.creada >= ? AND p.remitente = ? AND (? IS NULL OR e.fuente = ?)
              AND p.perfil = e.perfil_cv AND p.fecha_scraping = e.fecha_scraping
              AND e.estado_scraping = 'ok' AND c.tipo = 'RRHH'
              AND LOWER(c.email_o_link) = LOWER(p.destinatario)
        """, (empresa_id, token, now - REVIEW_AGE, remitente, fuente, fuente)).fetchone()
        if row is None:
            raise RevisionInvalida("El borrador venció, cambió o ya fue utilizado. Prepará una revisión nueva.")
        blocked = _bloqueo(conn, empresa_id, row["clave_destinatario"], now)
        if blocked:
            raise RevisionInvalida(blocked)
        attempts = conn.execute("SELECT COUNT(*) FROM postulaciones WHERE iniciada >= ?", (now - REVIEW_AGE,)).fetchone()[0]
        if attempts >= DAILY_LIMIT:
            raise RevisionInvalida("Se alcanzó el límite local de intentos SMTP en 24 horas.")
        if conn.execute("SELECT 1 FROM postulaciones WHERE estado = 'enviando' LIMIT 1").fetchone():
            raise RevisionInvalida("Hay un intento SMTP en curso.")
        conn.execute("UPDATE postulaciones SET estado = 'enviando', iniciada = ? WHERE id = ?", (now, row["id"]))
        return row


def finalizar_revision(postulacion_id: int, estado: str, detalle: str) -> None:
    if estado not in {"aceptado", "temporal", "rechazado", "incierto"}:
        raise ValueError("Estado SMTP inválido")
    with get_connection() as conn:
        conn.execute("""
            UPDATE postulaciones SET estado = ?, detalle = ?, finalizada = ?, eml = NULL
            WHERE id = ? AND estado IN ('enviando', 'incierto')
        """, (estado, detalle, int(time()), postulacion_id))
