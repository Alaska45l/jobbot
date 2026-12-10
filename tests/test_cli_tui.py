from io import StringIO
from pathlib import Path

import pytest
from rich.console import Console

from jobbot import cli
from jobbot.core import orchestrator
from jobbot.db import manager as db
from jobbot.tui.dashboard import BotState, bot_state_from_phase, generate_dashboard, outreach_report


@pytest.mark.parametrize("options", [
    ["--mail", "--enviar"],
    ["--mail", "--empresa", "1", "--enviar", "--confirmar", "token", "--dry-run"],
    ["--wa", "--empresa", "1"],
    ["--aticma", "--concurrencia", "0"],
    ["--mail", "--limite", "-1"],
    ["--mail", "--min-score", "101"],
])
def test_cli_valida_antes_de_inicializar(options, monkeypatch):
    def no_execute(_args):
        pytest.fail("El CLI ejecutó una combinación inválida.")

    monkeypatch.setattr(cli, "_run_catalogue", no_execute)
    monkeypatch.setattr("sys.argv", ["jobbot", *options])
    with pytest.raises(SystemExit) as exit_info:
        cli.main()
    assert exit_info.value.code == 2


def test_cli_detecta_directorio_invalido_antes_de_crear_base(tmp_path, monkeypatch):
    database = tmp_path / "real.sqlite"
    directory = tmp_path / "bad.json"
    directory.write_text("{}", encoding="utf-8")
    monkeypatch.setenv("JOBBOT_DB_PATH", str(database))
    monkeypatch.setattr("sys.argv", ["jobbot", "--aticma", "--aticma-file", str(directory)])
    with pytest.raises(SystemExit) as exit_info:
        cli.main()
    assert exit_info.value.code == 1
    assert not database.exists()


@pytest.mark.parametrize("mode", ["mail", "wa", "aticma", "auto"])
def test_dry_run_lee_copia_sqlite_y_descarta_sus_escrituras(mode, tmp_path, monkeypatch):
    database = tmp_path / "real.sqlite"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(database))
    db.init_db()
    db.upsert_empresa(nombre="Histórica", dominio="historica.example", es_seed=True)

    paths: list[Path] = []

    async def simulated_execution(args):
        assert args.dry_run
        paths.append(db.ruta_base())
        assert db.ruta_base() != database
        assert db.get_empresa_by_dominio("historica.example") is not None
        db.upsert_empresa(nombre="Temporal", dominio="temporal.example", es_seed=True)

    monkeypatch.setattr(orchestrator, "_async_main", simulated_execution)
    directory = tmp_path / "socios.json"
    directory.write_text("[]", encoding="utf-8")
    extra = ["--aticma-file", str(directory)] if mode == "aticma" else []
    monkeypatch.setattr("sys.argv", ["jobbot", f"--{mode}", "--dry-run", *extra])
    cli.main()
    assert len(paths) == 1 and not paths[0].exists()
    assert db.ruta_base() == database
    assert db.get_empresa_by_dominio("temporal.example") is None


@pytest.mark.parametrize("width", [80, 100])
def test_tablero_muestra_mascota_y_telemetria_en_terminal_angosta(width):
    buffer = StringIO()
    console = Console(file=buffer, width=width, height=24, color_system=None)
    console.print(generate_dashboard(
        BotState.MAILING, {"mail_prepared": 2, "mail_accepted": 1}, [],
        terminal_width=width,
    ))
    rendered = buffer.getvalue()
    assert "TELEMETRY ARRAY" in rendered
    assert "SMTP ACCEPTED" in rendered
    assert "SMTP REVIEW" in rendered
    assert bot_state_from_phase("ATICMA: revisando postulaciones por correo") == BotState.MAILING


def test_reporte_formatea_token_y_explicacion_aticma():
    buffer = StringIO()
    console = Console(file=buffer, width=120, color_system=None)
    console.print(outreach_report({
        "revision": {"ruta": "/tmp/borrador.eml", "empresa_id": 42, "token": "prueba"},
        "evidencia": {
            "score_total": 65,
            "evidencia": {
                "dimensiones": {"localidad": 15, "compatibilidad": 5},
                "fuentes": ["https://socia.example/carreras"],
            },
        },
    }, mode="aticma"))
    rendered = buffer.getvalue()
    assert "--aticma --empresa 42 --enviar --confirmar prueba" in rendered
    assert "localidad +15" in rendered
    assert "https://socia.example/carreras" in rendered
