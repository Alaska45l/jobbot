"""
db_manager.py — JobBot Database Engine
Motor de base de datos SQLite para el sistema JobBot.

Python: 3.11+
Dependencias: stdlib únicamente (sqlite3, logging, contextlib, typing)
"""

import sqlite3
import re
import logging
import contextlib
import json
import os
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from jobbot.cv.profiles import PROFILES, PROFILE_ALIASES

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("jobbot.db_manager")

_PROJECT_ROOT = Path(__file__).resolve().parents[3]
DB_PATH = (_PROJECT_ROOT if (_PROJECT_ROOT / "pyproject.toml").is_file() else Path.cwd()) / "jobbot.db"
_DB_OVERRIDE: ContextVar[Path | None] = ContextVar("jobbot_database", default=None)
COOLDOWN_DAYS: int = 90

_PROFILE_LITERALS = ", ".join(f"'{code}'" for code in (*PROFILES, *PROFILE_ALIASES))
_PROFILE_CHECK = re.compile(r"CHECK\s*\(\s*perfil_cv\s+IN\s*\(([^)]*)\)\s*\)", re.IGNORECASE)
_SIN_CAMBIO = object()

_DDL_STATEMENTS: tuple[str, ...] = (
    f"""
    CREATE TABLE IF NOT EXISTS empresas (
        id             INTEGER PRIMARY KEY AUTOINCREMENT,
        nombre         TEXT    NOT NULL,
        dominio        TEXT    NOT NULL UNIQUE,
        rubro          TEXT,
        perfil_cv      TEXT    CHECK(perfil_cv IN ({_PROFILE_LITERALS})),
        score          INTEGER NOT NULL DEFAULT 0,
        fecha_scraping TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
    ) STRICT;
    """,

    """
    CREATE TABLE IF NOT EXISTS contactos (
        id            INTEGER PRIMARY KEY AUTOINCREMENT,
        empresa_id    INTEGER NOT NULL REFERENCES empresas(id) ON DELETE CASCADE,
        email_o_link  TEXT    NOT NULL UNIQUE,
        tipo          TEXT    NOT NULL CHECK(tipo IN ('RRHH', 'General', 'WhatsApp')),
        prioridad     INTEGER NOT NULL CHECK(prioridad BETWEEN 0 AND 3)
    ) STRICT;
    """,

    """
    CREATE TABLE IF NOT EXISTS campanas_envios (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        empresa_id   INTEGER NOT NULL REFERENCES empresas(id) ON DELETE CASCADE,
        fecha_envio  TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
        cv_enviado   TEXT    NOT NULL,
        asunto_usado TEXT    NOT NULL,
        estado       TEXT    NOT NULL DEFAULT 'pendiente'
                             CHECK(estado IN ('pendiente', 'enviado', 'rebotado', 'respondido'))
    ) STRICT;
    """,

    "CREATE INDEX IF NOT EXISTS idx_empresas_score   ON empresas(score DESC);",
    "CREATE INDEX IF NOT EXISTS idx_contactos_emp    ON contactos(empresa_id);",
    "CREATE INDEX IF NOT EXISTS idx_envios_emp_fecha ON campanas_envios(empresa_id, fecha_envio DESC);",
)


@contextlib.contextmanager
def usar_base(path: Path):
    """Limita la conexión implícita al contexto de una ejecución."""
    token = _DB_OVERRIDE.set(path)
    try:
        yield
    finally:
        _DB_OVERRIDE.reset(token)


def ruta_base() -> Path:
    configured = os.getenv("JOBBOT_DB_PATH")
    return _DB_OVERRIDE.get() or (Path(configured).expanduser().resolve() if configured else DB_PATH)


@contextlib.contextmanager
def get_connection(db_path: Path | None = None):
    """
    Abre y cierra una conexión SQLite de forma segura.

    v1.2 — cambios:
      - timeout: 10 → 30s. Con concurrencia=5 en Playwright, hay hasta 5
        writers simultáneos. WAL solo permite un writer a la vez; los otros
        4 esperan. 10s podía lanzar OperationalError bajo carga normal.
      - PRAGMA journal_mode y synchronous eliminados: se configuran una
        sola vez en init_db. Emitirlos por conexión era overhead puro.
      - foreign_keys se mantiene por conexión (SQLite lo resetea en cada una).

    Yields:
        sqlite3.Connection con row_factory = sqlite3.Row.
    """
    conn: Optional[sqlite3.Connection] = None
    try:
        conn = sqlite3.connect(
            database=str(db_path if db_path is not None else ruta_base()),
            detect_types=sqlite3.PARSE_DECLTYPES | sqlite3.PARSE_COLNAMES,
            timeout=30,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON;")
        yield conn
        conn.commit()
    except BaseException as exc:
        if conn:
            conn.rollback()
        if isinstance(exc, sqlite3.Error):
            logger.debug("Error de base de datos (%s)", type(exc).__name__)
        raise
    finally:
        if conn:
            conn.close()


def _ampliar_perfiles_cv(conn: sqlite3.Connection) -> None:
    """Reconstruye la tabla con el CHECK actualizado conservando sus datos."""
    sql = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'empresas'"
    ).fetchone()[0]
    check = _PROFILE_CHECK.search(sql)
    if not check:
        return
    presentes = set(re.findall(r"'([^']+)'", check[1]))
    nuevos = (PROFILES.keys() | PROFILE_ALIASES.keys()) - presentes
    if not nuevos:
        return

    valores = ", ".join([check[1].strip(), *(f"'{code}'" for code in sorted(nuevos))])
    schema_sql = sql[:check.start(1)] + valores + sql[check.end(1):]
    dependencies = conn.execute("""
        SELECT sql FROM sqlite_master WHERE tbl_name = 'empresas'
            AND type IN ('index', 'trigger') AND sql IS NOT NULL
        ORDER BY type, name
    """).fetchall()
    columns = ", ".join(
        '"' + row["name"].replace('"', '""') + '"'
        for row in conn.execute("PRAGMA table_xinfo(empresas)") if row["hidden"] == 0
    )
    sequence = conn.execute("SELECT seq FROM sqlite_sequence WHERE name = 'empresas'").fetchone()
    conn.execute("CREATE TABLE empresas_migracion_cv " + schema_sql[schema_sql.index("("):])
    conn.execute(f"INSERT INTO empresas_migracion_cv ({columns}) SELECT {columns} FROM empresas")
    conn.execute("DROP TABLE empresas")
    conn.execute("ALTER TABLE empresas_migracion_cv RENAME TO empresas")
    if sequence:
        conn.execute("DELETE FROM sqlite_sequence WHERE name = 'empresas'")
        conn.execute("INSERT INTO sqlite_sequence(name, seq) VALUES ('empresas', ?)", (sequence[0],))
    for row in dependencies:
        conn.execute(row[0])


def init_db(db_path: Path | None = None) -> None:
    """
    Crea las tablas e índices si no existen y configura los PRAGMAs
    de rendimiento una sola vez por base de datos.
    """
    from jobbot.db.applications import init_applications
    from jobbot.db.tracking import init_tracking

    db_path = db_path if db_path is not None else ruta_base()
    descriptor = os.open(db_path, os.O_CREAT | os.O_RDWR, 0o600)
    os.close(descriptor)
    with get_connection(db_path) as conn:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.execute("PRAGMA legacy_alter_table = ON")
        conn.execute("BEGIN IMMEDIATE")
        for statement in _DDL_STATEMENTS:
            conn.execute(statement)
        _ampliar_perfiles_cv(conn)

        # --- Migration: add ATICMA columns ---
        _aticma_columns = (
            ("descripcion_aticma", "TEXT DEFAULT ''"),
            ("direccion",          "TEXT DEFAULT ''"),
            ("ubicacion",          "TEXT DEFAULT ''"),
            ("telefono",           "TEXT DEFAULT ''"),
            ("keywords_scraped",   "TEXT DEFAULT ''"),
            ("descripcion_scraped","TEXT DEFAULT ''"),
            ("tiene_vacantes",     "INTEGER DEFAULT 0"),
            ("fuente",             "TEXT DEFAULT 'dorking'"),
            ("origen_url",         "TEXT NOT NULL DEFAULT ''"),
            ("evidencia_scraping", "TEXT NOT NULL DEFAULT ''"),
            ("estado_scraping",    "TEXT NOT NULL DEFAULT ''"),
            ("ultimo_intento_scraping", "TEXT"),
        )
        existing = {row["name"] for row in conn.execute("PRAGMA table_info(empresas)")}
        for col_name, col_def in _aticma_columns:
            if col_name not in existing:
                conn.execute(f"ALTER TABLE empresas ADD COLUMN {col_name} {col_def};")
                logger.info("Migration: columna '%s' agregada a empresas.", col_name)

        legacy_campaign = {row["name"] for row in conn.execute("PRAGMA table_info(campanas_envios)")}
        for column in ("estado", "asunto_usado"):
            if column not in legacy_campaign:
                conn.execute(f"ALTER TABLE campanas_envios ADD COLUMN {column} TEXT NOT NULL DEFAULT ''")
        init_applications(conn)
        init_tracking(conn)

        if conn.execute("PRAGMA foreign_key_check").fetchone() is not None:
            raise sqlite3.IntegrityError("La migración encontró relaciones inválidas en SQLite")

    logger.info("Base de datos inicializada en: %s", db_path)


def upsert_empresa(
    nombre: str,
    dominio: str,
    rubro: Optional[str] = None,
    perfil_cv: Optional[str] = None,
    score: int = 0,
    es_seed: bool = False,
    origen_url: str | None = None,
) -> int:
    """
    Inserta o actualiza una empresa por dominio.
    Si es_seed=True (Dorking), solo inserta si no existe y le pone fecha antigua
    para no activar el cooldown de scraping falso, y no sobreescribe scores.
    """
    if not dominio or not dominio.strip():
        raise ValueError("El dominio no puede estar vacío.")

    dominio = dominio.strip().lower()

    params = {
        "nombre":    nombre.strip(),
        "dominio":   dominio,
        "rubro":     rubro,
        "perfil_cv": perfil_cv,
        "score":     score,
        "fecha":     datetime.now(tz=timezone.utc).isoformat(),
        "origen":    origen_url or "",
    }

    if es_seed:
        sql_ejecutar = """
            INSERT INTO empresas (nombre, dominio, rubro, perfil_cv, score, fecha_scraping, origen_url)
            VALUES (:nombre, :dominio, :rubro, :perfil_cv, :score, '2000-01-01T00:00:00Z', :origen)
            ON CONFLICT(dominio) DO UPDATE SET origen_url = excluded.origen_url
            WHERE empresas.origen_url = '' AND excluded.origen_url != '';
        """
    else:
        sql_ejecutar = """
            INSERT INTO empresas (nombre, dominio, rubro, perfil_cv, score, fecha_scraping)
            VALUES (:nombre, :dominio, :rubro, :perfil_cv, :score, :fecha)
            ON CONFLICT(dominio) DO UPDATE SET
                nombre         = excluded.nombre,
                rubro          = excluded.rubro,
                perfil_cv      = excluded.perfil_cv,
                score          = excluded.score,
                fecha_scraping = excluded.fecha_scraping;
        """

    sql_select = "SELECT id FROM empresas WHERE dominio = ? LIMIT 1;"

    with get_connection() as conn:
        conn.execute(sql_ejecutar, params)
        row = conn.execute(sql_select, (dominio,)).fetchone()
        row_id: int = row[0] if row else 0

    logger.info("Empresa upserted | dominio=%s | id=%d | score=%d | seed=%s", dominio, row_id, score, es_seed)
    return row_id


def get_empresa_by_dominio(dominio: str) -> Optional[sqlite3.Row]:
    """Recupera una empresa por su dominio."""
    sql = "SELECT * FROM empresas WHERE dominio = ? LIMIT 1;"
    with get_connection() as conn:
        return conn.execute(sql, (dominio.strip().lower(),)).fetchone()


def get_empresas_ordenadas_por_score(min_score: int = 0, limit: int = 200) -> list[sqlite3.Row]:
    """Retorna empresas ordenadas de mayor a menor score."""
    sql = """
        SELECT * FROM empresas
        WHERE score >= ?
        ORDER BY score DESC
        LIMIT ?;
    """
    with get_connection() as conn:
        return conn.execute(sql, (min_score, limit)).fetchall()


def update_score(empresa_id: int, nuevo_score: int) -> None:
    """Actualiza el score de una empresa por ID."""
    sql = "UPDATE empresas SET score = ? WHERE id = ?;"
    with get_connection() as conn:
        conn.execute(sql, (nuevo_score, empresa_id))
    logger.debug("Score actualizado | empresa_id=%d | score=%d", empresa_id, nuevo_score)


def insert_contacto(
    empresa_id: int,
    email_o_link: str,
    tipo: str,
    prioridad: int,
) -> Optional[int]:
    """
    Inserta un contacto vinculado a una empresa.
    Silencia conflictos de unicidad (IGNORE) para ser idempotente.

    Tipos válidos: 'RRHH' | 'General' | 'WhatsApp'

    Raises:
        ValueError: Si los parámetros son inválidos.
    """
    with get_connection() as conn:
        return _insert_contacto(conn, empresa_id, email_o_link, tipo, prioridad)


def _insert_contacto(
    conn: sqlite3.Connection, empresa_id: int, email_o_link: str, tipo: str, prioridad: int,
) -> int | None:
    if tipo not in ("RRHH", "General", "WhatsApp"):
        raise ValueError(f"Tipo de contacto inválido: '{tipo}'.")
    if prioridad not in range(4):
        raise ValueError(f"Prioridad fuera de rango: {prioridad}.")
    if not email_o_link or not email_o_link.strip():
        raise ValueError("email_o_link no puede estar vacío.")

    sql = """
        INSERT INTO contactos (empresa_id, email_o_link, tipo, prioridad)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(email_o_link) DO UPDATE SET tipo = excluded.tipo, prioridad = excluded.prioridad
        WHERE contactos.empresa_id = excluded.empresa_id AND (
            excluded.prioridad < contactos.prioridad OR
            (excluded.tipo = 'RRHH' AND contactos.tipo = 'General')
        )
        RETURNING id;
    """
    row = conn.execute(sql, (empresa_id, email_o_link.strip(), tipo, prioridad)).fetchone()
    return row[0] if row else None


def persistir_scrape(
    *, nombre: str, dominio: str, rubro: str | None = None,
    perfil_cv: str | None = None, score: int = 0,
    contactos: tuple[tuple[str, str, int], ...] | list[tuple[str, str, int]] = (),
    evidencia: dict | None = None,
) -> int:
    """Confirma la clasificación y sus contactos en la misma transacción."""
    fecha = datetime.now(tz=timezone.utc).isoformat()
    payload = json.dumps(evidencia, ensure_ascii=False, sort_keys=True) if evidencia is not None else ""
    with get_connection() as conn:
        row_id = conn.execute("""
            INSERT INTO empresas (
                nombre, dominio, rubro, perfil_cv, score, fecha_scraping,
                evidencia_scraping, estado_scraping, ultimo_intento_scraping
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 'ok', ?)
            ON CONFLICT(dominio) DO UPDATE SET
                rubro = COALESCE(NULLIF(empresas.rubro, ''), excluded.rubro),
                perfil_cv = excluded.perfil_cv, score = excluded.score,
                fecha_scraping = excluded.fecha_scraping,
                evidencia_scraping = excluded.evidencia_scraping,
                estado_scraping = 'ok', ultimo_intento_scraping = excluded.ultimo_intento_scraping
            RETURNING id
        """, (nombre, dominio.strip().lower(), rubro, perfil_cv, score, fecha, payload, fecha)).fetchone()[0]
        for valor, tipo, prioridad in contactos:
            _insert_contacto(conn, row_id, valor, tipo, prioridad)

    return row_id


def registrar_fallo_scrape(dominio: str, estado: str) -> None:
    """Conserva el resultado anterior y registra el último intento fallido."""
    with get_connection() as conn:
        conn.execute("""
            UPDATE empresas SET estado_scraping = ?, ultimo_intento_scraping = ? WHERE dominio = ?
        """, (estado[:100], datetime.now(tz=timezone.utc).isoformat(), dominio.strip().lower()))


def get_dominios_para_scrape(limite: int = 5000, *, forzar: bool = False) -> list[sqlite3.Row]:
    """Prioriza semillas nuevas y empresas que llevan más tiempo sin revisarse."""
    from jobbot.config import COOLDOWN_SCRAPING_DAYS

    now = datetime.now(tz=timezone.utc)
    cutoff = (now - timedelta(days=COOLDOWN_SCRAPING_DAYS)).isoformat()
    retry_after = (now - timedelta(hours=1)).isoformat()
    blocked_retry_after = (now - timedelta(days=1)).isoformat()
    with get_connection() as conn:
        return conn.execute("""
            SELECT * FROM empresas WHERE COALESCE(fuente, 'dorking') != 'aticma'
                AND dominio NOT LIKE '%.local'
                AND (? OR (
                    fecha_scraping <= ? AND (ultimo_intento_scraping IS NULL OR ultimo_intento_scraping <=
                        CASE WHEN estado_scraping = 'bloqueado' THEN ? ELSE ? END)
                ))
            ORDER BY COALESCE(ultimo_intento_scraping, fecha_scraping), id LIMIT ?
        """, (forzar, cutoff, blocked_retry_after, retry_after, limite)).fetchall()


def get_contactos_by_empresa(empresa_id: int) -> list[sqlite3.Row]:
    """Retorna emails y WhatsApp de una empresa ordenados por prioridad."""
    sql = """
        SELECT * FROM contactos
        WHERE empresa_id = ?
          AND tipo IN ('RRHH', 'General', 'WhatsApp')
        ORDER BY prioridad, email_o_link, id;
    """
    with get_connection() as conn:
        return conn.execute(sql, (empresa_id,)).fetchall()


def registrar_envio(
    empresa_id: int,
    cv_enviado: str,
    asunto_usado: str,
    estado: str = "enviado",
) -> int:
    """Registra un envío de campaña en el historial."""
    estados_validos = {"pendiente", "enviado", "rebotado", "respondido"}
    if estado not in estados_validos:
        raise ValueError(f"Estado inválido: '{estado}'. Válidos: {estados_validos}")

    sql = """
        INSERT INTO campanas_envios (empresa_id, cv_enviado, asunto_usado, estado)
        VALUES (?, ?, ?, ?);
    """
    with get_connection() as conn:
        cursor = conn.execute(sql, (empresa_id, cv_enviado, asunto_usado, estado))
        row_id: int = cursor.lastrowid  # type: ignore[assignment]

    logger.info(
        "Envío registrado | empresa_id=%d | cv=%s | estado=%s | id=%d",
        empresa_id, cv_enviado, estado, row_id,
    )
    return row_id


def get_asuntos_usados_by_empresa(empresa_id: int) -> set[str]:
    """Retorna los asuntos ya usados para una empresa."""
    sql = "SELECT asunto_usado FROM campanas_envios WHERE empresa_id = ?;"
    with get_connection() as conn:
        rows = conn.execute(sql, (empresa_id,)).fetchall()
    return {str(row["asunto_usado"]) for row in rows}


def actualizar_estado_envio(envio_id: int, nuevo_estado: str) -> None:
    """Actualiza el estado de un envío existente."""
    estados_validos = {"pendiente", "enviado", "rebotado", "respondido"}
    if nuevo_estado not in estados_validos:
        raise ValueError(f"Estado inválido: '{nuevo_estado}'.")

    sql = "UPDATE campanas_envios SET estado = ? WHERE id = ?;"
    with get_connection() as conn:
        conn.execute(sql, (nuevo_estado, envio_id))
    logger.info("Estado actualizado | envio_id=%d | nuevo_estado=%s", envio_id, nuevo_estado)


def esta_en_cooldown(empresa_id: int, cooldown_days: int = COOLDOWN_DAYS) -> bool:
    """
    Verifica si una empresa recibió un envío dentro del período de cooldown.
    Previene spam y posibles blacklistings.
    """
    cutoff: str = (
        datetime.now(tz=timezone.utc) - timedelta(days=cooldown_days)
    ).isoformat()

    sql = """
        SELECT 1 FROM campanas_envios
        WHERE empresa_id = ?
          AND fecha_envio >= ?
          AND estado IN ('enviado', 'pendiente')
        LIMIT 1;
    """
    with get_connection() as conn:
        resultado = conn.execute(sql, (empresa_id, cutoff)).fetchone()

    en_cooldown = resultado is not None
    logger.debug(
        "Cooldown check | empresa_id=%d | en_cooldown=%s | ventana=%d días",
        empresa_id, en_cooldown, cooldown_days,
    )
    return en_cooldown


def get_empresas_listas_para_envio(
    min_score: int = 55,
    cooldown_days: int = COOLDOWN_DAYS,
    limit: int = 100,
) -> list[sqlite3.Row]:
    """
    Retorna empresas con score suficiente que NO están en cooldown.
    Usa una sola query con LEFT JOIN para mayor eficiencia.
    """
    cutoff: str = (
        datetime.now(tz=timezone.utc) - timedelta(days=cooldown_days)
    ).isoformat()

    sql = """
        SELECT e.*
        FROM empresas e
        LEFT JOIN campanas_envios ce
            ON ce.empresa_id = e.id
            AND ce.fecha_envio >= :cutoff
            AND ce.estado IN ('enviado', 'pendiente')
        WHERE e.score >= :min_score
          AND ce.id IS NULL
        ORDER BY e.score DESC
        LIMIT :limit;
    """
    with get_connection() as conn:
        rows = conn.execute(sql, {
            "cutoff":    cutoff,
            "min_score": min_score,
            "limit":     limit,
        }).fetchall()

    logger.info(
        "Empresas listas para envío: %d (min_score=%d, cooldown=%d días)",
        len(rows), min_score, cooldown_days,
    )
    return rows


# ---------------------------------------------------------------------------
# ATICMA-specific CRUD
# ---------------------------------------------------------------------------

def upsert_empresa_aticma(
    nombre: str,
    dominio: str,
    descripcion: str = "",
    direccion: str = "",
    ubicacion: str = "",
    telefono: str = "",
    perfil_cv: Optional[str] = None,
    score: int = 55,
    *,
    email: str | None = None,
    contact_type: str = "General",
    contact_priority: int = 2,
    legacy_domain: str | None = None,
    synthetic_domain: str | None = None,
    origen_url: str | None = None,
) -> int:
    """
    Inserta o actualiza una empresa ATICMA.
    Score por defecto 55 (pre-calificadas, aptas para envío).
    """
    if not dominio or not dominio.strip():
        raise ValueError("El dominio no puede estar vacío.")

    dominio = dominio.strip().lower()
    params = {
        "nombre":    nombre.strip(),
        "dominio":   dominio,
        "rubro":     None,
        "perfil_cv": perfil_cv,
        "score":     score,
        "fecha":     datetime.now(tz=timezone.utc).isoformat(),
        "desc":      descripcion,
        "dir":       direccion,
        "ubi":       ubicacion,
        "tel":       telefono,
        "fuente":    "aticma",
        "origen":    origen_url or "",
    }

    sql = """
        INSERT INTO empresas (
            nombre, dominio, rubro, perfil_cv, score, fecha_scraping,
            descripcion_aticma, direccion, ubicacion, telefono, fuente, origen_url
        )
        VALUES (
            :nombre, :dominio, :rubro, :perfil_cv, :score,
            '2000-01-01T00:00:00Z',
            :desc, :dir, :ubi, :tel, :fuente, :origen
        )
        ON CONFLICT(dominio) DO UPDATE SET
            nombre              = excluded.nombre,
            perfil_cv           = CASE WHEN empresas.fecha_scraping > '2001-01-01T00:00:00Z'
                                      THEN empresas.perfil_cv
                                      ELSE COALESCE(excluded.perfil_cv, empresas.perfil_cv) END,
            descripcion_aticma  = COALESCE(NULLIF(excluded.descripcion_aticma, ''), empresas.descripcion_aticma),
            direccion           = COALESCE(NULLIF(excluded.direccion, ''), empresas.direccion),
            ubicacion           = COALESCE(NULLIF(excluded.ubicacion, ''), empresas.ubicacion),
            telefono            = COALESCE(NULLIF(excluded.telefono, ''), empresas.telefono),
            origen_url          = COALESCE(NULLIF(excluded.origen_url, ''), empresas.origen_url),
            fuente              = 'aticma';
    """

    sql_select = "SELECT id FROM empresas WHERE dominio = ? LIMIT 1;"

    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        target = conn.execute("SELECT 1 FROM empresas WHERE dominio = ?", (dominio,)).fetchone()
        if target is None:
            for alias in (legacy_domain, synthetic_domain):
                if not alias or not alias.endswith(".local") or alias == dominio:
                    continue
                existing = conn.execute("SELECT id, nombre FROM empresas WHERE dominio = ?", (alias,)).fetchone()
                if not existing or existing["nombre"].strip().casefold() != nombre.strip().casefold():
                    continue
                if dominio.endswith(".local"):
                    params["dominio"] = dominio = alias
                else:
                    conn.execute("UPDATE empresas SET dominio = ? WHERE id = ?", (dominio, existing["id"]))
                break
            else:
                if dominio.endswith(".local"):
                    known_domains = [
                        row["dominio"] for row in conn.execute("""
                            SELECT dominio, nombre FROM empresas
                            WHERE fuente = 'aticma' AND dominio NOT LIKE '%.local'
                        """) if row["nombre"].strip().casefold() == nombre.strip().casefold()
                    ]
                    if len(known_domains) == 1:
                        params["dominio"] = dominio = known_domains[0]
        conn.execute(sql, params)
        row = conn.execute(sql_select, (dominio,)).fetchone()
        row_id: int = row[0] if row else 0
        if email:
            _insert_contacto(conn, row_id, email, contact_type, contact_priority)

    logger.info(
        "Empresa ATICMA upserted | nombre=%s | dominio=%s | id=%d",
        nombre, dominio, row_id,
    )
    return row_id


def update_empresa_scraped_data(
    empresa_id: int,
    keywords_scraped: str = "",
    descripcion_scraped: str = "",
    tiene_vacantes: bool = False,
    perfil_cv: str | None | object = _SIN_CAMBIO,
    score: Optional[int] = None,
    *,
    contactos: tuple[tuple[str, str, int], ...] | list[tuple[str, str, int]] = (),
    evidencia: dict | None = None,
) -> None:
    """Actualiza los datos extraídos del scraping para una empresa ATICMA."""
    fecha = datetime.now(tz=timezone.utc).isoformat()
    parts = [
        "keywords_scraped = ?",
        "descripcion_scraped = ?",
        "tiene_vacantes = ?",
        "fecha_scraping = ?",
        "ultimo_intento_scraping = ?",
        "estado_scraping = 'ok'",
    ]
    values: list = [
        keywords_scraped,
        descripcion_scraped,
        int(tiene_vacantes),
        fecha,
        fecha,
    ]

    if perfil_cv is not _SIN_CAMBIO:
        parts.append("perfil_cv = ?")
        values.append(perfil_cv)
    if score is not None:
        parts.append("score = ?")
        values.append(score)
    if evidencia is not None:
        parts.append("evidencia_scraping = ?")
        values.append(json.dumps(evidencia, ensure_ascii=False, sort_keys=True))

    values.append(empresa_id)
    sql = f"UPDATE empresas SET {', '.join(parts)} WHERE id = ?;"

    with get_connection() as conn:
        conn.execute(sql, values)
        for valor, tipo, prioridad in contactos:
            _insert_contacto(conn, empresa_id, valor, tipo, prioridad)

    logger.info(
        "Datos scrapeados actualizados | empresa_id=%d | vacantes=%s",
        empresa_id, tiene_vacantes,
    )


def get_empresas_aticma_pendientes(
    limit: int = 100,
    *,
    after_id: int = 0,
    force: bool = False,
) -> list[sqlite3.Row]:
    """
    Retorna empresas ATICMA que aún no fueron scrapeadas (fecha antigua)
    o que no tienen datos de scraping.
    """
    from jobbot.config import COOLDOWN_SCRAPING_DAYS

    now = datetime.now(tz=timezone.utc)
    cutoff = (now - timedelta(days=COOLDOWN_SCRAPING_DAYS)).isoformat()
    retry_after = (now - timedelta(hours=1)).isoformat()
    blocked_retry_after = (now - timedelta(days=1)).isoformat()
    sql = """
        SELECT * FROM empresas
        WHERE fuente = 'aticma'
          AND id > ? AND dominio NOT LIKE '%.local'
          AND (? OR (
              fecha_scraping <= ? AND (ultimo_intento_scraping IS NULL OR ultimo_intento_scraping <=
                  CASE WHEN estado_scraping = 'bloqueado' THEN ? ELSE ? END)
          ))
        ORDER BY id
        LIMIT ?;
    """
    with get_connection() as conn:
        return conn.execute(sql, (after_id, force, cutoff, blocked_retry_after, retry_after, limit)).fetchall()


def get_empresas_aticma_listas_para_envio(
    cooldown_days: int = COOLDOWN_DAYS,
    limit: int = 100,
) -> list[sqlite3.Row]:
    """
    Retorna empresas ATICMA listas para envío (no en cooldown).
    Las empresas ATICMA están pre-calificadas, no requieren min_score.
    """
    cutoff: str = (
        datetime.now(tz=timezone.utc) - timedelta(days=cooldown_days)
    ).isoformat()

    sql = """
        SELECT e.*
        FROM empresas e
        LEFT JOIN campanas_envios ce
            ON ce.empresa_id = e.id
            AND ce.fecha_envio >= :cutoff
            AND ce.estado IN ('enviado', 'pendiente')
        WHERE e.fuente = 'aticma'
          AND e.fecha_scraping > '2001-01-01T00:00:00Z'
          AND ce.id IS NULL
          AND EXISTS (
              SELECT 1
              FROM contactos c
              WHERE c.empresa_id = e.id
                AND c.tipo IN ('RRHH', 'General')
                AND c.email_o_link LIKE '%@%'
          )
        ORDER BY e.nombre ASC
        LIMIT :limit;
    """
    with get_connection() as conn:
        rows = conn.execute(sql, {
            "cutoff": cutoff,
            "limit":  limit,
        }).fetchall()

    logger.info(
        "Empresas ATICMA listas para envío: %d (cooldown=%d días)",
        len(rows), cooldown_days,
    )
    return rows


def get_empresas_aticma_stats() -> dict[str, int]:
    """Estadísticas de empresas ATICMA para la TUI."""
    sql = """
        SELECT
            COUNT(*)                                                  AS total,
            SUM(CASE WHEN keywords_scraped != '' THEN 1 ELSE 0 END)  AS scrapeadas,
            SUM(CASE WHEN tiene_vacantes = 1 THEN 1 ELSE 0 END)      AS con_vacantes,
            SUM(CASE WHEN perfil_cv = 'CV_IT_QA' THEN 1 ELSE 0 END)  AS cv_it_qa,
            SUM(CASE WHEN perfil_cv = 'CV_BackOffice' THEN 1 ELSE 0 END) AS cv_backoffice,
            SUM(CASE WHEN perfil_cv = 'CV_Ciencia' THEN 1 ELSE 0 END)    AS cv_ciencia
        FROM empresas
        WHERE fuente = 'aticma';
    """
    try:
        with get_connection() as conn:
            row = conn.execute(sql).fetchone()
            return {
                "total":         int(row["total"]         or 0),
                "scrapeadas":    int(row["scrapeadas"]    or 0),
                "con_vacantes":  int(row["con_vacantes"]  or 0),
                "cv_it_qa":      int(row["cv_it_qa"]      or 0),
                "cv_backoffice": int(row["cv_backoffice"] or 0),
                "cv_ciencia":    int(row["cv_ciencia"]    or 0),
            }
    except Exception:
        return {
            "total": 0, "scrapeadas": 0, "con_vacantes": 0,
            "cv_it_qa": 0, "cv_backoffice": 0, "cv_ciencia": 0,
        }


if __name__ == "__main__":
    init_db()
    emp_id = upsert_empresa(
        nombre="TechMDP SRL", dominio="techmdp.com.ar",
        rubro="software", perfil_cv="CV_IT_QA", score=90,
    )
    insert_contacto(emp_id, "rrhh@techmdp.com.ar", tipo="RRHH", prioridad=1)
    print(f"Empresa ID: {emp_id}")
    print(f"En cooldown: {esta_en_cooldown(emp_id)}")
    listas = get_empresas_listas_para_envio(min_score=50)
    print(f"Empresas listas para envío: {len(listas)}")
