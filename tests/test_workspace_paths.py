"""JB-016 regression coverage for opt-in local workspace paths."""

import asyncio
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from jobbot.cit.store import Store
from jobbot.search import listing, paths, search, workspace_paths
from jobbot.search_refresh import save
from tests.test_search32 import TODAY, add_notice, cit_item


@pytest.fixture
def personal_paths(tmp_path, monkeypatch):
    cit = tmp_path / "cit-personal.db"
    catalog = tmp_path / "catalog-personal.db"
    monkeypatch.setenv("CIT_DB_PATH", str(cit))
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    return cit, catalog, tmp_path / "jobbot-search.sqlite"


def seed(space: Path, label: str):
    store = Store(space / "jobbot-cit.db")
    store.init()
    role = f"Tornero {label}"
    add_notice(store, 1, cit_item(role, f"synthetic-{label}", evidence=f"Buscamos {role}"))
    with closing(sqlite3.connect(space / "jobbot.db")) as db, db:
        db.execute(
            "CREATE TABLE empresas(nombre, fuente, ubicacion, evidencia_scraping, fecha_scraping, dominio)"
        )
        db.execute("INSERT INTO empresas VALUES (?, ?, ?, ?, ?, ?)", (
            "Taller ficticio", "web", "Batán",
            json.dumps({"vacantes": [{"title": f"Soldador {label}", "url": "https://demo.example/soldador"}]}),
            "2026-12-26", "demo.example",
        ))
    save(space / "jobbot-search.sqlite", "ATICMA", [
        listing("ATICMA", {"role": f"Cocinero {label}"}, url="https://demo.example/cocinero"),
    ], "")


def test_two_concurrent_searches_use_only_their_own_three_files(tmp_path, personal_paths):
    names = ("Norte", "Sur")
    for name in names:
        space = tmp_path / name
        space.mkdir()
        seed(space, name)

    async def run():
        barrier = asyncio.Barrier(2)

        async def read(name):
            with workspace_paths(tmp_path, name):
                expected = tuple(
                    tmp_path / name / filename
                    for filename in ("jobbot-cit.db", "jobbot.db", "jobbot-search.sqlite")
                )
                await barrier.wait()
                assert paths() == expected
                assert os.environ["CIT_DB_PATH"] == str(personal_paths[0])
                assert os.environ["JOBBOT_DB_PATH"] == str(personal_paths[1])
                result = await asyncio.to_thread(search, city="", today=TODAY)
                assert {(item["sources"][0], item["role"]) for item in result["items"]} == {
                    ("CIT", f"Tornero {name}"), ("Web", f"Soldador {name}"), ("ATICMA", f"Cocinero {name}"),
                }
                return expected

        tasks = [asyncio.create_task(read(name)) for name in names]
        assert paths() == personal_paths
        first, second = await asyncio.gather(*tasks)
        assert set(first).isdisjoint(second)

    asyncio.run(run())
    assert paths() == personal_paths
    assert not any(path.exists() for path in personal_paths)


@pytest.mark.parametrize("bad_id", ["", ".", "..", "../otro", "Con/ruta", "/ruta", "a\\b", " a", "x" * 65])
def test_invalid_workspace_id_never_enters_personal_scope(tmp_path, personal_paths, bad_id):
    with pytest.raises(ValueError, match="Identificador"):
        with workspace_paths(tmp_path, bad_id):
            pytest.fail("Se abrió un contexto inválido.")
    assert paths() == personal_paths


def test_missing_directory_relative_root_and_file_are_rejected(tmp_path, personal_paths):
    (tmp_path / "Archivo").touch()
    for root, name in ((tmp_path, "Ausente"), (tmp_path, "Archivo"), (Path("."), "Archivo")):
        with pytest.raises(ValueError):
            with workspace_paths(root, name):
                pytest.fail("Se abrió una ruta inválida.")
    assert paths() == personal_paths


@pytest.mark.parametrize("alias", ["directory", "database", "sqlite-sidecar", "hard-link"])
def test_workspace_does_not_accept_files_aliased_into_another_space(tmp_path, personal_paths, alias):
    outside = tmp_path / "Otro"
    outside.mkdir()
    real = outside / "jobbot.db"
    real.touch()
    space = tmp_path / "Candidato"
    if alias == "directory":
        space.symlink_to(outside, target_is_directory=True)
    else:
        space.mkdir()
        if alias == "hard-link":
            (space / "jobbot.db").hardlink_to(real)
        else:
            target = "jobbot.db-wal" if alias == "sqlite-sidecar" else "jobbot.db"
            (space / target).symlink_to(real)
    with pytest.raises(ValueError):
        with workspace_paths(tmp_path, "Candidato"):
            pytest.fail("Se abrió un espacio con rutas compartidas.")
    assert paths() == personal_paths


def test_nested_scope_restores_previous_context_after_error(tmp_path, personal_paths):
    (tmp_path / "Exterior").mkdir()
    (tmp_path / "Interior").mkdir()
    with workspace_paths(tmp_path, "Exterior"):
        exterior = paths()
        with pytest.raises(RuntimeError, match="Falla de prueba"):
            with workspace_paths(tmp_path, "Interior"):
                assert paths() != exterior and paths() != personal_paths
                raise RuntimeError("Falla de prueba")
        with pytest.raises(ValueError):
            with workspace_paths(tmp_path, "Ausente"):
                pytest.fail("Se abrió un espacio ausente.")
        assert paths() == exterior
    assert paths() == personal_paths


@pytest.mark.parametrize(("argument", "path_index"), [("cit_path", 0), ("tracking_db", 1)])
def test_search_rejects_explicit_personal_database_inside_workspace(
    tmp_path, personal_paths, argument, path_index,
):
    (tmp_path / "Espacio").mkdir()
    with workspace_paths(tmp_path, "Espacio"):
        with pytest.raises(ValueError, match="espacio activo"):
            search(**{argument: personal_paths[path_index]})
        assert not search(**{argument: paths()[path_index]})["items"]
