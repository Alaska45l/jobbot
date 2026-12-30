"""Persistencia y transiciones atómicas del flujo CIT."""

from __future__ import annotations

import os
import secrets
import sqlite3
from collections.abc import Callable
from contextlib import closing
from dataclasses import astuple, dataclass
from pathlib import Path
from time import time, time_ns

from jobbot.cit.extract import Notice, has_phone_only, read_channels
from jobbot.cit.source import Post
from jobbot.db.manager import get_connection

HOUR = 3600
DAY = 24 * HOUR
AUTO_MAX_AGE = 2 * DAY
DEDUPE_AGE = 30 * DAY
PREVIEW_AGE = DAY
SMTP_ATTEMPT_TIMEOUT = 15 * 60
MOVE_SECTIONS = ("telefono", "presenciales")


def now_us() -> int:
    return time_ns() // 1000


SCHEMA = """
CREATE TABLE IF NOT EXISTS cit_cursor (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    updated INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS cit_posts (
    id TEXT PRIMARY KEY,
    url TEXT NOT NULL,
    published INTEGER NOT NULL,
    updated INTEGER NOT NULL,
    ready INTEGER NOT NULL CHECK (ready IN (0, 1))
) STRICT;

CREATE TABLE IF NOT EXISTS cit_notices (
    id INTEGER PRIMARY KEY,
    fingerprint TEXT NOT NULL UNIQUE,
    text TEXT NOT NULL,
    role TEXT NOT NULL,
    employer TEXT NOT NULL,
    profile TEXT NOT NULL,
    email TEXT NOT NULL,
    phone TEXT NOT NULL,
    whatsapp INTEGER NOT NULL,
    address TEXT NOT NULL,
    subject TEXT NOT NULL,
    evidence TEXT NOT NULL,
    reason TEXT NOT NULL,
    actionable INTEGER NOT NULL,
    physical_only INTEGER NOT NULL DEFAULT 0 CHECK (physical_only IN (0, 1)),
    phone_only INTEGER NOT NULL DEFAULT 0 CHECK (phone_only IN (0, 1)),
    section_override TEXT CHECK (section_override IN ('telefono', 'presenciales')),
    discarded INTEGER NOT NULL DEFAULT 0 CHECK (discarded IN (0, 1)),
    email_hint TEXT NOT NULL DEFAULT '',
    historical INTEGER NOT NULL,
    discovered INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS cit_discard_intents (
    notice_id INTEGER PRIMARY KEY REFERENCES cit_notices(id) ON DELETE CASCADE,
    fingerprint TEXT NOT NULL,
    catalog TEXT NOT NULL,
    target_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    catalog_version INTEGER NOT NULL,
    token TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS cit_post_notices (
    post_id TEXT NOT NULL REFERENCES cit_posts(id),
    notice_id INTEGER NOT NULL REFERENCES cit_notices(id),
    image_url TEXT NOT NULL,
    PRIMARY KEY (post_id, notice_id)
) STRICT;
CREATE INDEX IF NOT EXISTS cit_post_notices_notice ON cit_post_notices(notice_id);

CREATE TABLE IF NOT EXISTS cit_outbox (
    notice_id INTEGER PRIMARY KEY REFERENCES cit_notices(id),
    token TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL CHECK (status IN (
        'borrador', 'pendiente', 'enviando', 'aceptado', 'rechazado', 'incierto', 'obsoleto'
    )),
    mode TEXT NOT NULL CHECK (mode IN ('manual', 'auto')),
    created INTEGER NOT NULL,
    next_attempt INTEGER NOT NULL,
    dedupe_key TEXT NOT NULL,
    recipient TEXT NOT NULL,
    sender TEXT NOT NULL,
    profile TEXT NOT NULL,
    subject TEXT NOT NULL,
    body TEXT NOT NULL,
    filename TEXT NOT NULL,
    pdf BLOB,
    message_id TEXT NOT NULL UNIQUE,
    detail TEXT NOT NULL DEFAULT '',
    attempts INTEGER NOT NULL DEFAULT 0,
    cv_ref TEXT NOT NULL DEFAULT '',
    cv_revision INTEGER,
    target_id TEXT NOT NULL DEFAULT ''
) STRICT;
CREATE INDEX IF NOT EXISTS cit_outbox_dispatch ON cit_outbox(status, next_attempt);
CREATE INDEX IF NOT EXISTS cit_outbox_dedupe ON cit_outbox(dedupe_key, status, created);

CREATE TABLE IF NOT EXISTS cit_attempts (
    id INTEGER PRIMARY KEY,
    notice_id INTEGER NOT NULL REFERENCES cit_notices(id),
    token TEXT NOT NULL,
    started INTEGER NOT NULL,
    outcome TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT ''
) STRICT;
CREATE INDEX IF NOT EXISTS cit_attempts_started ON cit_attempts(started);
CREATE INDEX IF NOT EXISTS cit_attempts_notice_token ON cit_attempts(notice_id, token);
"""

_ACTIVE_POST = """
    SELECT 1 FROM cit_post_notices pn JOIN cit_posts p ON p.id = pn.post_id
    WHERE pn.notice_id = n.id AND p.ready = 1
"""
_LATEST_POST = """
    SELECT MAX(p.published) FROM cit_post_notices pn JOIN cit_posts p ON p.id = pn.post_id
    WHERE pn.notice_id = n.id AND p.ready = 1
"""
_CONTACT_SECTION = """
    COALESCE(n.section_override, CASE
        WHEN n.physical_only = 1 THEN 'presenciales'
        WHEN n.phone_only = 1 THEN 'telefono'
        ELSE 'avisos'
    END)
"""
_NOTICE = f"""
    SELECT n.*, o.status, o.detail, o.recipient AS queued_recipient, o.subject AS queued_subject, o.profile AS queued_profile,
           CASE WHEN o.status = 'aceptado' THEN 'historial' WHEN n.discarded = 1 THEN 'descartados'
                ELSE {_CONTACT_SECTION} END AS section,
           CASE WHEN o.status = 'aceptado' THEN COALESCE((
                SELECT MAX(a.started) FROM cit_attempts a
                WHERE a.notice_id = n.id AND a.token = o.token AND a.outcome = 'aceptado'
           ), o.created) * 1000000 END AS sent_at,
           ({_LATEST_POST}) AS published,
           (SELECT p.url FROM cit_post_notices pn JOIN cit_posts p ON p.id = pn.post_id
            WHERE pn.notice_id = n.id AND p.ready = 1 ORDER BY p.published DESC, p.id LIMIT 1) AS source_url,
           (SELECT pn.image_url FROM cit_post_notices pn JOIN cit_posts p ON p.id = pn.post_id
            WHERE pn.notice_id = n.id AND p.ready = 1 ORDER BY p.published DESC, p.id LIMIT 1) AS image_url
    FROM cit_notices n LEFT JOIN cit_outbox o ON o.notice_id = n.id
"""


class Conflict(ValueError):
    """El aviso o borrador cambió desde que se abrió."""


@dataclass(frozen=True, slots=True)
class DispatchPause:
    until: int
    daily_limit_reached: bool


def _dispatch_pause(conn: sqlite3.Connection, now: int, daily_limit: int, interval: int) -> DispatchPause | None:
    attempts = conn.execute("""
        SELECT started FROM cit_attempts WHERE started >= ? ORDER BY started DESC LIMIT ?
    """, (now - DAY, daily_limit)).fetchall()
    if not attempts:
        return None
    interval_ends = attempts[0]["started"] + interval
    if len(attempts) == daily_limit:
        # El segundo del borde todavía cuenta dentro de la ventana.
        limit_ends = attempts[-1]["started"] + DAY + 1
        return DispatchPause(max(limit_ends, interval_ends), daily_limit_reached=True)
    if interval_ends > now:
        return DispatchPause(interval_ends, daily_limit_reached=False)
    return None


@dataclass(frozen=True, slots=True)
class Draft:
    recipient: str
    sender: str
    profile: str
    subject: str
    body: str
    filename: str
    pdf: bytes
    message_id: str
    dedupe_key: str
    cv_ref: str = ""


@dataclass(frozen=True, slots=True)
class DiscardDecision:
    catalog: Path
    target_id: str
    operation_id: str
    catalog_version: int
    write: Callable[[], None]


def _apply_discard(conn: sqlite3.Connection, notice_id: int, discarded: bool) -> None:
    conn.execute("""
        UPDATE cit_notices SET discarded = ?, actionable = 0 WHERE id = ? AND discarded != ?
    """, (discarded, notice_id, discarded))
    # Restoring a notice must never make an old pending entry eligible again.
    conn.execute("""
        UPDATE cit_outbox SET status = 'obsoleto', detail = 'El aviso fue descartado'
        WHERE notice_id = ? AND status = 'pendiente'
    """, (notice_id,))


def _recover_discard(conn: sqlite3.Connection, intent: sqlite3.Row) -> None:
    from jobbot.search import connect

    with closing(connect(Path(intent["catalog"]))) as catalog:
        has_journal = catalog.execute("""
            SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'jobbot_discard_ops'
        """).fetchone()
        # Ignore replays older than the version observed when the intent was registered.
        decision = catalog.execute("""
            SELECT d.discarded FROM jobbot_discard_ops op JOIN jobbot_discards d USING (target_id)
            WHERE op.target_id = ? AND op.operation_id = ?
              AND json_extract(op.snapshot, '$.version') >= ?
        """, (intent["target_id"], intent["operation_id"], intent["catalog_version"])).fetchone() if has_journal else None
    if decision is not None:
        notice = conn.execute("""
            SELECT n.fingerprint, o.status FROM cit_notices n LEFT JOIN cit_outbox o ON o.notice_id = n.id
            WHERE n.id = ?
        """, (intent["notice_id"],)).fetchone()
        if notice is None or notice["fingerprint"] != intent["fingerprint"] or notice["status"] in ("enviando", "aceptado"):
            raise Conflict("El aviso cambió. No se pudo recuperar su descarte.")
        _apply_discard(conn, intent["notice_id"], bool(decision["discarded"]))
    conn.execute("DELETE FROM cit_discard_intents WHERE notice_id = ?", (intent["notice_id"],))


class Store:
    def __init__(self, path: Path):
        self.path = path

    def connect(self):
        return get_connection(self.path)

    def init(self) -> None:
        descriptor = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
        os.close(descriptor)
        with self.connect() as conn:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.executescript("BEGIN IMMEDIATE;\n" + SCHEMA + "\nCOMMIT;")
            conn.execute("BEGIN IMMEDIATE")
            columns = {row["name"] for row in conn.execute("PRAGMA table_info(cit_notices)")}
            if "physical_only" not in columns:
                conn.execute("""
                    ALTER TABLE cit_notices ADD COLUMN physical_only INTEGER NOT NULL DEFAULT 0
                        CHECK (physical_only IN (0, 1))
                """)
                rows = conn.execute("SELECT id, text FROM cit_notices WHERE reason != 'Publicidad'")
                physical = [(row["id"],) for row in rows if read_channels(row["text"]).physical_only]
                conn.executemany("UPDATE cit_notices SET physical_only = 1 WHERE id = ?", physical)
            if "discarded" not in columns:
                conn.execute("ALTER TABLE cit_notices ADD COLUMN discarded INTEGER NOT NULL DEFAULT 0 CHECK (discarded IN (0, 1))")
            if "email_hint" not in columns:
                conn.execute("ALTER TABLE cit_notices ADD COLUMN email_hint TEXT NOT NULL DEFAULT ''")
            if "phone_only" not in columns:
                conn.execute("ALTER TABLE cit_notices ADD COLUMN phone_only INTEGER NOT NULL DEFAULT 0 CHECK (phone_only IN (0, 1))")
                rows = conn.execute("SELECT id, text, phone FROM cit_notices WHERE email = '' AND email_hint = '' AND reason != 'Publicidad'")
                phone_only = [(row["id"],) for row in rows if has_phone_only(
                    row["text"], phone=row["phone"], email="",
                )]
                conn.executemany("UPDATE cit_notices SET phone_only = 1 WHERE id = ?", phone_only)
            if "section_override" not in columns:
                conn.execute("""
                    ALTER TABLE cit_notices ADD COLUMN section_override TEXT
                        CHECK (section_override IN ('telefono', 'presenciales'))
                """)
            outbox_columns = {row["name"] for row in conn.execute("PRAGMA table_info(cit_outbox)")}
            if "cv_ref" not in outbox_columns:
                conn.execute("ALTER TABLE cit_outbox ADD COLUMN cv_ref TEXT NOT NULL DEFAULT ''")
            if "cv_revision" not in outbox_columns:
                conn.execute("ALTER TABLE cit_outbox ADD COLUMN cv_revision INTEGER")
            if "target_id" not in outbox_columns:
                conn.execute("ALTER TABLE cit_outbox ADD COLUMN target_id TEXT NOT NULL DEFAULT ''")
            for intent in conn.execute("SELECT * FROM cit_discard_intents").fetchall():
                try:
                    _recover_discard(conn, intent)
                except (sqlite3.Error, Conflict):
                    # An unresolved intent continues to block dispatch.
                    continue

    def cursor(self) -> int | None:
        with self.connect() as conn:
            row = conn.execute("SELECT updated FROM cit_cursor WHERE id = 1").fetchone()
            return row["updated"] if row else None

    def advance(self, updated: int) -> None:
        with self.connect() as conn:
            conn.execute("""
                INSERT INTO cit_cursor VALUES (1, ?)
                ON CONFLICT(id) DO UPDATE SET updated = MAX(updated, excluded.updated)
            """, (updated,))

    def begin_post(self, post: Post) -> bool:
        with self.connect() as conn:
            result = conn.execute("""
                INSERT INTO cit_posts (id, url, published, updated, ready) VALUES (?, ?, ?, ?, 0)
                ON CONFLICT(id) DO UPDATE SET
                    url = excluded.url, published = excluded.published, updated = excluded.updated, ready = 0
                WHERE cit_posts.updated < excluded.updated
                   OR (cit_posts.updated = excluded.updated AND cit_posts.ready = 0)
            """, (post.source_id, post.url, post.published, post.updated))
            return result.rowcount == 1

    def known(self, fingerprint: str) -> int | None:
        with self.connect() as conn:
            row = conn.execute("SELECT id FROM cit_notices WHERE fingerprint = ?", (fingerprint,)).fetchone()
            return row["id"] if row else None

    @staticmethod
    def _insert_notice(conn, fingerprint: str, notice: Notice, historical: bool) -> int:
        phone_only = has_phone_only(notice.text, phone=notice.phone, email=notice.email or notice.email_hint)
        conn.execute("""
            INSERT INTO cit_notices (
                fingerprint, text, role, employer, profile, email, phone, whatsapp,
                address, subject, evidence, reason, actionable, physical_only, email_hint, phone_only, historical, discovered
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(fingerprint) DO NOTHING
        """, (fingerprint, *astuple(notice), phone_only, historical, now_us()))
        return conn.execute("SELECT id FROM cit_notices WHERE fingerprint = ?", (fingerprint,)).fetchone()["id"]

    def save_notice(self, fingerprint: str, notice: Notice, historical: bool) -> int:
        with self.connect() as conn:
            return self._insert_notice(conn, fingerprint, notice, historical)

    def import_reviewed_notice(self, fingerprint: str, notice: Notice, *, url: str, published: int) -> int:
        """Persist one reviewed cache origin for manual preparation, outside automatic dispatch."""
        post_id = f"reviewed-cache:{fingerprint}"
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                "SELECT id, discarded FROM cit_notices WHERE fingerprint = ?", (fingerprint,),
            ).fetchone()
            if existing is not None:
                imported = conn.execute(
                    "SELECT 1 FROM cit_post_notices WHERE post_id = ? AND notice_id = ?",
                    (post_id, existing["id"]),
                ).fetchone()
                if imported and not existing["discarded"]:
                    return existing["id"]
                raise Conflict("El aviso ya existe en CIT. Revisá su vínculo o estado en gestión CIT.")
            notice_id = self._insert_notice(conn, fingerprint, notice, historical=True)
            conn.execute(
                "INSERT INTO cit_posts (id, url, published, updated, ready) VALUES (?, ?, ?, ?, 1)",
                (post_id, url, published, now_us()),
            )
            conn.execute("INSERT INTO cit_post_notices VALUES (?, ?, '')", (post_id, notice_id))
            return notice_id

    def finish_post(self, post: Post, notices: dict[int, str]) -> None:
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            result = conn.execute("""
                UPDATE cit_posts SET ready = 1 WHERE id = ? AND updated = ? AND ready = 0
            """, (post.source_id, post.updated))
            if result.rowcount != 1:
                return
            conn.execute("DELETE FROM cit_post_notices WHERE post_id = ?", (post.source_id,))
            conn.executemany("INSERT INTO cit_post_notices VALUES (?, ?, ?)", (
                (post.source_id, notice, url) for notice, url in notices.items()
            ))
            conn.execute(f"""
                UPDATE cit_outbox SET status = 'obsoleto', detail = 'El aviso original fue reemplazado', pdf = NULL
                WHERE status IN ('borrador', 'pendiente') AND EXISTS (
                    SELECT 1 FROM cit_notices n WHERE n.id = cit_outbox.notice_id
                    AND NOT EXISTS ({_ACTIVE_POST})
                    AND NOT EXISTS (
                        SELECT 1 FROM cit_post_notices pn JOIN cit_posts p ON p.id = pn.post_id
                        WHERE pn.notice_id = n.id AND p.ready = 0
                    )
                )
            """)

    def get_notice(self, notice_id: int) -> sqlite3.Row | None:
        with self.connect() as conn:
            return conn.execute(f"{_NOTICE} WHERE n.id = ?", (notice_id,)).fetchone()

    def get_reconciled_notice(self, notice_id: int) -> sqlite3.Row | None:
        """Read the CIT state for a new Explore action after resolving any prior intent."""
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            pending = conn.execute("SELECT * FROM cit_discard_intents WHERE notice_id = ?", (notice_id,)).fetchone()
            if pending is not None:
                _recover_discard(conn, pending)
            notice = conn.execute(f"{_NOTICE} WHERE n.id = ?", (notice_id,)).fetchone()
            # Persist recovery even if validation of the new action subsequently fails.
            conn.commit()
            return notice

    def list_notices(self, page: int, *, section: str | None = None) -> list[sqlite3.Row]:
        with self.connect() as conn:
            return conn.execute(f"""
                WITH board AS (
                    {_NOTICE}
                    WHERE n.reason != 'Publicidad' AND (n.discarded = 1 OR EXISTS ({_ACTIVE_POST}) OR o.status IS NOT NULL)
                )
                SELECT * FROM board
                WHERE section = ? OR (? IS NULL AND section IN ('avisos', 'telefono', 'presenciales'))
                ORDER BY COALESCE(sent_at, discovered) DESC, id DESC LIMIT 51 OFFSET ?
            """, (section, section, (page - 1) * 50)).fetchall()

    def status_counts(self) -> sqlite3.Row:
        with self.connect() as conn:
            return conn.execute(f"""
                SELECT COUNT(*) AS total,
                       COUNT(*) FILTER (WHERE o.status IS NULL OR o.status IN ('borrador', 'obsoleto', 'rechazado', 'incierto')) AS review,
                       COUNT(*) FILTER (WHERE o.status IN ('pendiente', 'enviando')) AS queued,
                       COUNT(*) FILTER (WHERE o.status = 'aceptado') AS accepted,
                       COUNT(*) FILTER (WHERE o.status IS NOT 'aceptado' AND {_CONTACT_SECTION} = 'presenciales') AS physical,
                       COUNT(*) FILTER (WHERE o.status IS NOT 'aceptado' AND {_CONTACT_SECTION} = 'telefono') AS phone
                FROM cit_notices n LEFT JOIN cit_outbox o ON o.notice_id = n.id
                WHERE n.reason != 'Publicidad' AND (n.discarded = 0 OR o.status = 'aceptado')
                  AND (EXISTS ({_ACTIVE_POST}) OR o.status IS NOT NULL)
            """).fetchone()

    def dispatch_pause(self, *, daily_limit: int, interval: int) -> DispatchPause | None:
        with self.connect() as conn:
            return _dispatch_pause(conn, int(time()), daily_limit, interval)

    def move_notice(self, notice_id: int, section: str | None) -> None:
        if section is not None and section not in MOVE_SECTIONS:
            raise ValueError("Sección de avisos inválida.")
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(f"""
                SELECT {_CONTACT_SECTION} AS section, n.section_override, o.status
                FROM cit_notices n LEFT JOIN cit_outbox o ON o.notice_id = n.id
                WHERE n.id = ? AND n.reason != 'Publicidad' AND n.discarded = 0
                  AND (EXISTS ({_ACTIVE_POST}) OR o.status IS NOT NULL)
            """, (notice_id,)).fetchone()
            if row is None:
                raise Conflict("El aviso dejó de estar disponible.")
            if row["status"] in ("pendiente", "enviando", "aceptado"):
                raise Conflict("El aviso está en cola o tiene un envío en curso o registrado.")
            current = row["section"] if section is not None else row["section_override"]
            if current != section:
                conn.execute("UPDATE cit_notices SET section_override = ?, actionable = 0 WHERE id = ?", (section, notice_id))

    def set_discarded(
        self, notice_id: int, discarded: bool, *,
        expected_fingerprint: str | None = None, expected_discarded: bool | None = None,
        synchronize: Callable[[], DiscardDecision | None] | None = None,
    ) -> None:
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            pending = conn.execute("SELECT * FROM cit_discard_intents WHERE notice_id = ?", (notice_id,)).fetchone()
            if pending is not None:
                _recover_discard(conn, pending)
            row = conn.execute("""
                SELECT n.discarded, n.fingerprint, o.status FROM cit_notices n
                LEFT JOIN cit_outbox o ON o.notice_id = n.id
                WHERE n.id = ? AND n.reason != 'Publicidad'
            """, (notice_id,)).fetchone()
            if row is None:
                raise Conflict("El aviso dejó de estar disponible.")
            if expected_fingerprint is not None:
                expected_states = {expected_discarded, discarded} if pending is not None else {expected_discarded}
                if row["fingerprint"] != expected_fingerprint or row["discarded"] not in expected_states:
                    raise Conflict("El aviso cambió. Volvé a abrirlo.")
                if row["status"] == "aceptado":
                    raise Conflict("La postulación ya figura en el historial.")
            if row["status"] == "enviando":
                raise Conflict("El envío está en curso. Volvé a intentar cuando termine.")
            decision = synchronize() if synchronize is not None else None
            if decision is not None:
                catalog = decision.catalog.resolve()
                if catalog == self.path.resolve():
                    raise Conflict("CIT y Explorar necesitan bases separadas para sincronizar el descarte.")
                # Make the journal readable even if the first catalog write never starts.
                descriptor = os.open(catalog, os.O_CREAT | os.O_RDWR, 0o600)
                os.close(descriptor)
                token = secrets.token_hex(16)
                conn.execute("""
                    INSERT INTO cit_discard_intents VALUES (?, ?, ?, ?, ?, ?, ?)
                """, (
                    notice_id, row["fingerprint"], str(catalog), decision.target_id,
                    decision.operation_id.strip(), decision.catalog_version, token,
                ))
                # Keep the queue guard durable before the other database can commit.
                conn.commit()
                conn.execute("BEGIN IMMEDIATE")
                intent = conn.execute("""
                    SELECT * FROM cit_discard_intents WHERE notice_id = ? AND token = ?
                """, (notice_id, token)).fetchone()
                if intent is None:
                    raise Conflict("El aviso cambió. Volvé a abrirlo.")
                try:
                    decision.write()
                except (RuntimeError, ValueError):
                    # A rejected or stale form can release its guard if the journal is readable.
                    _recover_discard(conn, intent)
                    conn.commit()
                    raise
            _apply_discard(conn, notice_id, discarded)
            if decision is not None:
                conn.execute("DELETE FROM cit_discard_intents WHERE notice_id = ?", (notice_id,))

    def defer_profile(self, notice_id: int) -> None:
        with self.connect() as conn:
            conn.execute("""
                UPDATE cit_notices SET actionable = 0, reason = 'Perfil de la vacante pendiente de confirmar'
                WHERE id = ? AND NOT EXISTS (SELECT 1 FROM cit_outbox WHERE notice_id = ?)
            """, (notice_id, notice_id))

    def auto_candidates(self, profiles: frozenset[str], limit: int) -> list[sqlite3.Row]:
        cutoff = (int(time()) - AUTO_MAX_AGE) * 1_000_000
        if not profiles:
            return []
        placeholders = ", ".join("?" for _ in profiles)
        with self.connect() as conn:
            pending = conn.execute("""
                SELECT COUNT(*) FROM cit_outbox WHERE mode = 'auto' AND status IN ('pendiente', 'enviando')
            """).fetchone()[0]
            return conn.execute(f"""
                {_NOTICE}
                WHERE n.actionable = 1 AND n.discarded = 0 AND {_CONTACT_SECTION} = 'avisos' AND n.historical = 0 AND o.notice_id IS NULL
                  AND NOT EXISTS (SELECT 1 FROM cit_discard_intents i WHERE i.notice_id = n.id)
                  AND n.profile IN ({placeholders}) AND ({_LATEST_POST}) >= ?
                ORDER BY n.discovered, n.id LIMIT ?
            """, (*sorted(profiles), cutoff, max(0, limit - pending))).fetchall()

    def _check_duplicate(self, conn: sqlite3.Connection, notice_id: int, key: str) -> None:
        if not key:
            return
        duplicate = conn.execute("""
            SELECT 1 FROM cit_outbox
            WHERE notice_id != ? AND dedupe_key = ?
                AND (status IN ('pendiente', 'enviando', 'incierto')
                     OR (status = 'aceptado' AND created >= ?))
        """, (notice_id, key, int(time()) - DEDUPE_AGE)).fetchone()
        if duplicate:
            raise Conflict("Ya hay una postulación para el mismo puesto, correo y referencia.")

    def save_draft(
        self, notice_id: int, draft: Draft, *, automatic: bool = False,
        cv_revision: int | None = None, target_id: str = "",
    ) -> str:
        token = secrets.token_urlsafe(24)
        now = int(time())
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            available = conn.execute(f"""
                SELECT n.actionable, {_CONTACT_SECTION} AS section, n.historical, n.profile,
                       ({_LATEST_POST}) AS published, o.status
                FROM cit_notices n LEFT JOIN cit_outbox o ON o.notice_id = n.id
                WHERE n.id = ? AND n.reason != 'Publicidad' AND n.discarded = 0
                  AND NOT EXISTS (SELECT 1 FROM cit_discard_intents i WHERE i.notice_id = n.id)
            """, (notice_id,)).fetchone()
            if not available or not available["published"]:
                raise Conflict("El aviso dejó de estar disponible.")
            if available["section"] != "avisos":
                raise Conflict("El aviso está en una sección de entrega directa.")
            if automatic:
                if draft.cv_ref:
                    raise Conflict("El envío automático no admite un adjunto personalizado.")
                eligible = (
                    available["status"] is None and available["actionable"] and not available["historical"]
                    and available["profile"] == draft.profile
                    and available["published"] >= (now - AUTO_MAX_AGE) * 1_000_000
                )
            else:
                eligible = available["status"] in (None, "borrador", "rechazado", "obsoleto")
            if not eligible:
                raise Conflict("El aviso ya tiene una postulación en curso o pasó a revisión.")

            if automatic:
                try:
                    self._check_duplicate(conn, notice_id, draft.dedupe_key)
                except Conflict as exc:
                    conn.execute("UPDATE cit_notices SET actionable = 0, reason = ? WHERE id = ?", (str(exc), notice_id))
                    return ""
            conn.execute("DELETE FROM cit_outbox WHERE notice_id = ?", (notice_id,))
            conn.execute("""
                INSERT INTO cit_outbox (
                    notice_id, token, status, mode, created, next_attempt, recipient, sender,
                    profile, subject, body, filename, pdf, message_id, dedupe_key, cv_ref, cv_revision, target_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                notice_id, token, "pendiente" if automatic else "borrador",
                "auto" if automatic else "manual", now, now, *astuple(draft), cv_revision, target_id
            ))
        return token

    def preview(self, notice_id: int, token: str | None = None) -> sqlite3.Row | None:
        with self.connect() as conn:
            return conn.execute("""
                SELECT * FROM cit_outbox WHERE notice_id = ? AND (? IS NULL OR token = ?)
                    AND status = 'borrador' AND created >= ?
            """, (notice_id, token, token, int(time()) - PREVIEW_AGE)).fetchone()

    def confirm(self, notice_id: int, token: str) -> None:
        now = int(time())
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            draft = conn.execute(f"""
                SELECT o.* FROM cit_outbox o JOIN cit_notices n ON n.id = o.notice_id
                WHERE n.id = ? AND o.token = ? AND o.status = 'borrador'
                  AND o.created >= ? AND n.discarded = 0 AND {_CONTACT_SECTION} = 'avisos' AND EXISTS ({_ACTIVE_POST})
                  AND NOT EXISTS (SELECT 1 FROM cit_discard_intents i WHERE i.notice_id = n.id)
            """, (notice_id, token, now - PREVIEW_AGE)).fetchone()
            if not draft:
                raise Conflict("El borrador cambió, venció o ya fue confirmado.")
            self._check_duplicate(conn, notice_id, draft["dedupe_key"])
            conn.execute("""
                UPDATE cit_outbox SET status = 'pendiente', created = ?, next_attempt = ?
                WHERE notice_id = ?
            """, (now, now, notice_id))

    def claim(self, profiles: frozenset[str], *, daily_limit: int, interval: int) -> sqlite3.Row | None:
        now = int(time())
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("""
                UPDATE cit_outbox SET status = 'incierto', pdf = NULL, detail = 'El proceso se interrumpió durante el envío'
                WHERE status = 'enviando' AND next_attempt < ?
            """, (now - SMTP_ATTEMPT_TIMEOUT,))
            conn.execute("""
                UPDATE cit_attempts SET outcome = 'incierto', detail = 'Proceso interrumpido'
                WHERE outcome = 'enviando' AND started < ?
            """, (now - SMTP_ATTEMPT_TIMEOUT,))
            conn.execute("""
                UPDATE cit_outbox SET status = 'obsoleto', pdf = NULL, detail = 'La vista previa venció'
                WHERE status = 'borrador' AND created < ?
                  AND notice_id NOT IN (SELECT notice_id FROM cit_discard_intents)
            """, (now - PREVIEW_AGE,))
            conn.execute(f"""
                UPDATE cit_outbox SET status = 'obsoleto', pdf = NULL, detail = 'Venció el plazo de envío automático'
                WHERE status = 'pendiente' AND mode = 'auto' AND EXISTS (
                    SELECT 1 FROM cit_notices n WHERE n.id = cit_outbox.notice_id AND ({_LATEST_POST}) < ?
                )
                  AND notice_id NOT IN (SELECT notice_id FROM cit_discard_intents)
            """, ((now - AUTO_MAX_AGE) * 1_000_000,))
            if daily_limit <= 0 or _dispatch_pause(conn, now, daily_limit, interval):
                return None
            if conn.execute("SELECT 1 FROM cit_outbox WHERE status = 'enviando' LIMIT 1").fetchone():
                return None
            placeholders = ", ".join("?" for _ in profiles) or "NULL"
            row = conn.execute(f"""
                SELECT o.* FROM cit_outbox o JOIN cit_notices n ON n.id = o.notice_id
                WHERE o.status = 'pendiente' AND o.next_attempt <= ? AND n.discarded = 0 AND EXISTS ({_ACTIVE_POST})
                  AND NOT EXISTS (SELECT 1 FROM cit_discard_intents i WHERE i.notice_id = n.id)
                  AND (o.mode = 'manual' OR (n.physical_only = 0 AND o.profile IN ({placeholders})))
                ORDER BY (o.mode = 'auto'), o.created, o.notice_id LIMIT 1
            """, (now, *sorted(profiles))).fetchone()
            if row is None:
                return None
            conn.execute("""
                UPDATE cit_outbox SET status = 'enviando', attempts = attempts + 1, next_attempt = ? WHERE notice_id = ?
            """, (now, row["notice_id"]))
            result = conn.execute("""
                INSERT INTO cit_attempts (notice_id, token, started, outcome) VALUES (?, ?, ?, 'enviando')
            """, (row["notice_id"], row["token"], now))
            return conn.execute("""
                SELECT o.*, ? AS attempt_id FROM cit_outbox o WHERE notice_id = ?
            """, (result.lastrowid, row["notice_id"])).fetchone()

    def finish_attempt(self, row: sqlite3.Row, outcome: str, detail: str) -> None:
        single = row["mode"] == "manual" and os.getenv("JOBBOT_MANUAL_SINGLE_ATTEMPT") == "1"
        retrying = outcome == "temporal" and row["attempts"] < 3 and not single
        status = "pendiente" if retrying else ("rechazado" if outcome == "temporal" else outcome)
        next_attempt = int(time()) + 60 * 2 ** row["attempts"] if retrying else 0
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("""
                UPDATE cit_attempts SET outcome = ?, detail = ?
                WHERE id = ? AND outcome IN ('enviando', 'incierto')
            """, (outcome, detail, row["attempt_id"]))
            conn.execute("""
                UPDATE cit_outbox SET status = ?, detail = ?, next_attempt = ?,
                    pdf = CASE WHEN ? = 'pendiente' THEN pdf ELSE NULL END
                WHERE notice_id = ? AND token = ? AND status IN ('enviando', 'incierto')
            """, (status, detail, next_attempt, status, row["notice_id"], row["token"]))
