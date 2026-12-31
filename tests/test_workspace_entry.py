"""JB-019 coverage for the internal workspace search entry point."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from jobbot import search_cli
from jobbot.search import paths, workspace_paths
from tests.test_workspace_paths import personal_paths, seed


def test_workspace_entry_isolates_concurrent_local_queries(tmp_path, personal_paths, monkeypatch):
    names = ("Norte", "Sur")
    for name in names:
        space = tmp_path / name
        space.mkdir()
        seed(space, name)

    barrier = Barrier(2, timeout=10)
    run_search = search_cli._run_search

    def concurrent_search(args):
        barrier.wait()
        return run_search(args)

    monkeypatch.setattr(search_cli, "_run_search", concurrent_search)
    with ThreadPoolExecutor(max_workers=2) as executor:
        searches = {
            name: executor.submit(
                search_cli.search_workspace,
                root=tmp_path,
                workspace_id=name,
                q="Soldador",
                city="",
                source="Web",
            )
            for name in names
        }
        for name, future in searches.items():
            result = future.result()
            assert [(item["sources"], item["role"]) for item in result["items"]] == [
                (["Web"], f"Soldador {name}"),
            ]
    assert paths() == personal_paths
    assert not any(path.exists() for path in personal_paths)


def test_workspace_entry_rejects_foreign_paths_before_query(tmp_path, personal_paths, monkeypatch):
    root = tmp_path / "espacios"
    root.mkdir()
    outside = tmp_path / "Fuera"
    outside.mkdir()
    (root / "Ajeno").symlink_to(outside, target_is_directory=True)

    def unexpected_search(args):
        pytest.fail("La consulta no debe empezar con un espacio inválido.")

    monkeypatch.setattr(search_cli, "_run_search", unexpected_search)
    for workspace_id in ("Ajeno", "../Fuera", "Ausente"):
        with pytest.raises(ValueError):
            search_cli.search_workspace(root=root, workspace_id=workspace_id)
        assert paths() == personal_paths
    assert not any(path.exists() for path in personal_paths)


def test_workspace_entry_restores_caller_scope_after_query_error(
    tmp_path, personal_paths, monkeypatch,
):
    for name in ("Exterior", "Interior"):
        (tmp_path / name).mkdir()

    def failing_search(args):
        assert paths()[1] == tmp_path / "Interior" / "jobbot.db"
        raise RuntimeError("Falla sintética")

    monkeypatch.setattr(search_cli, "_run_search", failing_search)
    with workspace_paths(tmp_path, "Exterior"):
        original = paths()
        with pytest.raises(RuntimeError, match="Falla sintética"):
            search_cli.search_workspace(root=tmp_path, workspace_id="Interior")
        assert paths() == original
    assert paths() == personal_paths
