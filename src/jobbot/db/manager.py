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

DB_PATH = Path(__file__).resolve().parents[3] / "jobbot.db"
COOLDOWN_DAYS: int = 90

_PROFILE_LITERALS = ", ".join(f"'{code}'" for code in (*PROFILES, *PROFILE_ALIASES))
_PROFILE_CHECK = re.compile(r"CHECK\s*\(\s*perfil_cv\s+IN\s*\(([^)]*)\)\s*\)", re.IGNORECASE)

_DDL_STATEMENTS: tuple[str, ...] = (
    "PRAGMA foreign_keys = ON;",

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
def get_connection(db_path: Path = DB_PATH):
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
            database=str(db_path),
            detect_types=sqlite3.PARSE_DECLTYPES | sqlite3.PARSE_COLNAMES,
            timeout=30,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON;")
        yield conn
        conn.commit()
    except sqlite3.Error as exc:
        if conn:
            conn.rollback()
        logger.exception("Error de base de datos: %s", exc)
        raise
    finally:
        if conn:
            conn.close()


def _ampliar_perfiles_cv(conn: sqlite3.Connection) -> None:
    """Amplía el CHECK existente sin reconstruir tablas ni perder relaciones."""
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

    # El cambio afecta solo a la restricción. Incrementar schema_version
    # obliga a SQLite a releerla antes de validar la migración.
    valores = ", ".join([check[1].strip(), *(f"'{code}'" for code in sorted(nuevos))])
    schema_sql = sql[:check.start(1)] + valores + sql[check.end(1):]
    version = conn.execute("PRAGMA schema_version").fetchone()[0]
    conn.execute("PRAGMA writable_schema = ON")
    try:
        conn.execute(
            "UPDATE sqlite_master SET sql = ? WHERE type = 'table' AND name = 'empresas'",
            (schema_sql,),
        )
        conn.execute(f"PRAGMA schema_version = {version + 1}")
    finally:
        conn.execute("PRAGMA writable_schema = OFF")

    if conn.execute("PRAGMA quick_check").fetchone()[0] != "ok":
        raise sqlite3.DatabaseError("Falló la validación de perfiles de CV en SQLite")


def init_db(db_path: Path = DB_PATH) -> None:
    """
    Crea las tablas e índices si no existen y configura los PRAGMAs
    de rendimiento una sola vez por base de datos.
    """
    with get_connection(db_path) as conn:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        conn.execute("PRAGMA cache_size = -8000;")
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
        )
        for col_name, col_def in _aticma_columns:
            try:
                conn.execute(f"ALTER TABLE empresas ADD COLUMN {col_name} {col_def};")
                logger.info("Migration: columna '%s' agregada a empresas.", col_name)
            except sqlite3.OperationalError:
                pass  # Column already exists

    logger.info("Base de datos inicializada en: %s", db_path)


def upsert_empresa(
    nombre: str,
    dominio: str,
    rubro: Optional[str] = None,
    perfil_cv: Optional[str] = None,
    score: int = 0,
    es_seed: bool = False,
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
    }

    if es_seed:
        sql_ejecutar = """
            INSERT OR IGNORE INTO empresas (nombre, dominio, rubro, perfil_cv, score, fecha_scraping)
            VALUES (:nombre, :dominio, :rubro, :perfil_cv, :score, '2000-01-01T00:00:00Z');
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
    if tipo not in ("RRHH", "General", "WhatsApp"):
        raise ValueError(f"Tipo de contacto inválido: '{tipo}'.")
    if prioridad not in range(4):
        raise ValueError(f"Prioridad fuera de rango: {prioridad}.")
    if not email_o_link or not email_o_link.strip():
        raise ValueError("email_o_link no puede estar vacío.")

    sql = """
        INSERT OR IGNORE INTO contactos (empresa_id, email_o_link, tipo, prioridad)
        VALUES (?, ?, ?, ?);
    """
    with get_connection() as conn:
        cursor = conn.execute(sql, (empresa_id, email_o_link.strip(), tipo, prioridad))
        row_id = cursor.lastrowid if cursor.rowcount > 0 else None

    if row_id:
        logger.info(
            "Contacto insertado | empresa_id=%d | tipo=%s | prioridad=%d",
            empresa_id, tipo, prioridad,
        )
    else:
        logger.debug("Contacto duplicado ignorado | email_o_link=%s", email_o_link)

    return row_id


def get_contactos_by_empresa(empresa_id: int) -> list[sqlite3.Row]:
    """Retorna emails y WhatsApp de una empresa ordenados por prioridad."""
    sql = """
        SELECT * FROM contactos
        WHERE empresa_id = ?
          AND tipo IN ('RRHH', 'General', 'WhatsApp')
        ORDER BY prioridad ASC;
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
    }

    sql = """
        INSERT INTO empresas (
            nombre, dominio, rubro, perfil_cv, score, fecha_scraping,
            descripcion_aticma, direccion, ubicacion, telefono, fuente
        )
        VALUES (
            :nombre, :dominio, :rubro, :perfil_cv, :score,
            '2000-01-01T00:00:00Z',
            :desc, :dir, :ubi, :tel, :fuente
        )
        ON CONFLICT(dominio) DO UPDATE SET
            nombre              = excluded.nombre,
            perfil_cv           = COALESCE(excluded.perfil_cv, empresas.perfil_cv),
            descripcion_aticma  = excluded.descripcion_aticma,
            direccion           = excluded.direccion,
            ubicacion           = excluded.ubicacion,
            telefono            = excluded.telefono,
            fuente              = 'aticma';
    """

    sql_select = "SELECT id FROM empresas WHERE dominio = ? LIMIT 1;"

    with get_connection() as conn:
        conn.execute(sql, params)
        row = conn.execute(sql_select, (dominio,)).fetchone()
        row_id: int = row[0] if row else 0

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
    perfil_cv: Optional[str] = None,
    score: Optional[int] = None,
) -> None:
    """Actualiza los datos extraídos del scraping para una empresa ATICMA."""
    parts = [
        "keywords_scraped = ?",
        "descripcion_scraped = ?",
        "tiene_vacantes = ?",
        "fecha_scraping = ?",
    ]
    values: list = [
        keywords_scraped,
        descripcion_scraped,
        int(tiene_vacantes),
        datetime.now(tz=timezone.utc).isoformat(),
    ]

    if perfil_cv is not None:
        parts.append("perfil_cv = ?")
        values.append(perfil_cv)
    if score is not None:
        parts.append("score = ?")
        values.append(score)

    values.append(empresa_id)
    sql = f"UPDATE empresas SET {', '.join(parts)} WHERE id = ?;"

    with get_connection() as conn:
        conn.execute(sql, values)

    logger.info(
        "Datos scrapeados actualizados | empresa_id=%d | vacantes=%s",
        empresa_id, tiene_vacantes,
    )


def get_empresas_aticma_pendientes(
    limit: int = 100,
) -> list[sqlite3.Row]:
    """
    Retorna empresas ATICMA que aún no fueron scrapeadas (fecha antigua)
    o que no tienen datos de scraping.
    """
    sql = """
        SELECT * FROM empresas
        WHERE fuente = 'aticma'
          AND (fecha_scraping <= '2001-01-01T00:00:00Z'
               OR keywords_scraped = '' OR keywords_scraped IS NULL)
        ORDER BY nombre ASC
        LIMIT ?;
    """
    with get_connection() as conn:
        return conn.execute(sql, (limit,)).fetchall()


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
