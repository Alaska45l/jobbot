"""JB-020 coverage for the internal workspace tracking entry point."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from jobbot.db import tracking
from jobbot.search import paths, workspace_paths

TARGET = "vac-sintetica"


@pytest.fixture
def personal_catalog(tmp_path, monkeypatch):
    catalog = tmp_path / "personal.db"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(catalog))
    return catalog


def read_workspace(**kwargs):
    from jobbot.workspace_tracking import read_workspace_tracking

    return read_workspace_tracking(**kwargs)


def seed(root, name, city, state):
    folder = root / name
    folder.mkdir()
    with workspace_paths(root, name):
        profile = tracking.save_profile({"city": city})
        other = tracking.save_tracking("otra-vacante", {"operation_id": "otra", "state": "nueva"})
        record = tracking.save_tracking(TARGET, {"operation_id": "crear", "state": state})
    return profile, other, record


def test_workspace_tracking_isolates_concurrent_reads(tmp_path, personal_catalog, monkeypatch):
    expected = {
        "Norte": seed(tmp_path, "Norte", "Batán", "guardada"),
        "Sur": seed(tmp_path, "Sur", "Miramar", "revisada"),
    }
    barrier = Barrier(2, timeout=5)
    get_profile = tracking.get_profile

    def concurrent_profile(*args, **kwargs):
        barrier.wait()
        return get_profile(*args, **kwargs)

    monkeypatch.setattr(tracking, "get_profile", concurrent_profile)
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = {
            name: executor.submit(read_workspace, root=tmp_path, workspace_id=name, target_id=TARGET)
            for name in expected
        }
        for name, future in futures.items():
            profile, other, record = expected[name]
            result = future.result()
            assert result["profile"] == profile
            assert result["tracking"] == [other, record]
            assert [(event["target_id"], event["state"]) for event in result["history"]] == [
                (TARGET, record["state"]),
            ]
    assert paths()[1] == personal_catalog
    assert not personal_catalog.exists()


def test_workspace_tracking_rejects_foreign_paths_before_reading(tmp_path, personal_catalog, monkeypatch):
    root = tmp_path / "espacios"
    root.mkdir()
    outside = tmp_path / "Fuera"
    outside.mkdir()
    (root / "Ajeno").symlink_to(outside, target_is_directory=True)
    (root / "Catalogo").mkdir()
    (root / "Catalogo" / "jobbot.db").symlink_to(personal_catalog)

    def unexpected_read(*args, **kwargs):
        pytest.fail("El espacio inválido no debe iniciar lecturas de seguimiento.")

    for reader in ("get_profile", "list_tracking", "history"):
        monkeypatch.setattr(tracking, reader, unexpected_read)
    for name in ("Ajeno", "Catalogo", "../Fuera", "Ausente"):
        with pytest.raises(ValueError):
            read_workspace(root=root, workspace_id=name, target_id=TARGET)
        assert paths()[1] == personal_catalog
    assert not personal_catalog.exists()


def test_workspace_tracking_restores_caller_scope_after_read_error(
    tmp_path, personal_catalog, monkeypatch,
):
    for name in ("Exterior", "Interior"):
        (tmp_path / name).mkdir()

    def failing_history(target_id, **kwargs):
        assert target_id == TARGET
        assert paths()[1] == tmp_path / "Interior" / "jobbot.db"
        raise RuntimeError("Falla sintética")

    monkeypatch.setattr(tracking, "history", failing_history)
    with workspace_paths(tmp_path, "Exterior"):
        original = paths()
        with pytest.raises(RuntimeError, match="Falla sintética"):
            read_workspace(root=tmp_path, workspace_id="Interior", target_id=TARGET)
        assert paths() == original
    assert paths()[1] == personal_catalog


def test_workspace_tracking_preserves_existing_data_and_does_not_create_missing_catalog(
    tmp_path, personal_catalog,
):
    profile, other, record = seed(tmp_path, "Poblado", "Batán", "guardada")
    populated = tmp_path / "Poblado"
    before = {file.name: (file.read_bytes(), file.stat().st_mtime_ns) for file in populated.iterdir()}
    result = read_workspace(root=tmp_path, workspace_id="Poblado", target_id=TARGET)
    assert result["profile"] == profile
    assert result["tracking"] == [other, record]
    assert len(result["history"]) == 1
    assert {file.name: (file.read_bytes(), file.stat().st_mtime_ns) for file in populated.iterdir()} == before

    empty = tmp_path / "Vacio"
    empty.mkdir()
    result = read_workspace(root=tmp_path, workspace_id="Vacio", target_id=TARGET)
    assert result == {"profile": tracking.get_profile(), "tracking": [], "history": []}
    assert not list(empty.iterdir())
    assert not personal_catalog.exists()


def test_workspace_tracking_requires_explicit_root_workspace_and_target(tmp_path):
    from jobbot.workspace_tracking import read_workspace_tracking

    required = {"root": tmp_path, "workspace_id": "Espacio", "target_id": TARGET}
    for omitted in required:
        with pytest.raises(TypeError, match=omitted):
            read_workspace_tracking(**{k: v for k, v in required.items() if k != omitted})

    (tmp_path / "Espacio").mkdir()
    with pytest.raises(ValueError, match="objetivo"):
        read_workspace_tracking(root=tmp_path, workspace_id="Espacio", target_id=" ")
