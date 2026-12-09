"""Database smoke tests."""

import sqlite3

import pytest

from jobbot.db.manager import init_db, insert_contacto


def test_init_db_tmp_path(tmp_path) -> None:
    db_path = tmp_path / "jobbot.db"
    init_db(db_path)
    assert db_path.exists()


def test_insert_contacto_rejects_linkedin() -> None:
    with pytest.raises(ValueError):
        insert_contacto(1, "https://www.linkedin.com/company/example", "LinkedIn", 2)


def test_upgrade_existing_profiles_preserves_campaigns_and_contacts(tmp_path) -> None:
    from jobbot.db.manager import get_connection

    path = tmp_path / "previous.db"
    with get_connection(path) as db:
        db.executescript("""
            CREATE TABLE empresas (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                nombre TEXT NOT NULL,
                dominio TEXT NOT NULL UNIQUE,
                rubro TEXT,
                perfil_cv TEXT CHECK(perfil_cv IN (
                    'CV_Tech', 'CV_Admin_IT', 'CV_Hybrid', 'CV_IT_QA', 'CV_BackOffice', 'CV_Ciencia'
                )),
                score INTEGER NOT NULL DEFAULT 0,
                fecha_scraping TEXT NOT NULL DEFAULT '2025-01-01',
                descripcion_aticma TEXT DEFAULT ''
            ) STRICT;
            CREATE TABLE contactos (
                id INTEGER PRIMARY KEY,
                empresa_id INTEGER REFERENCES empresas(id) ON DELETE CASCADE,
                email_o_link TEXT UNIQUE, tipo TEXT, prioridad INTEGER
            ) STRICT;
            CREATE TABLE campanas_envios (
                id INTEGER PRIMARY KEY,
                empresa_id INTEGER REFERENCES empresas(id) ON DELETE CASCADE,
                fecha_envio TEXT, cv_enviado TEXT
            ) STRICT;
            INSERT INTO empresas VALUES (
                21, 'Tienda anterior', 'vieja.test', 'retail', 'CV_Tech', 55, '2025-01-01', 'Descripción'
            );
            INSERT INTO contactos VALUES (3, 21, 'rrhh@vieja.test', 'RRHH', 1);
            INSERT INTO campanas_envios VALUES (4, 21, '2025-01-01', 'CV_Tech');
        """)

    init_db(path)
    init_db(path)
    with get_connection(path) as db:
        db.execute(
            "INSERT INTO empresas (nombre, dominio, perfil_cv) VALUES ('Hotel', 'hotel.test', ?)",
            ("CV_Recepcion_Hotelera",),
        )
        assert tuple(db.execute(
            "SELECT id, perfil_cv, descripcion_aticma FROM empresas WHERE dominio = 'vieja.test'"
        ).fetchone()) == (21, "CV_Tech", "Descripción")
        assert db.execute("SELECT empresa_id FROM contactos").fetchone()[0] == 21
        assert db.execute("SELECT empresa_id FROM campanas_envios").fetchone()[0] == 21
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        assert db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint failed"):
            db.execute("UPDATE empresas SET perfil_cv = 'CV_Desconocido'")
