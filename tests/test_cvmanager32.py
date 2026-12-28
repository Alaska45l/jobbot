"""Synthetic tests for the separate private CV profile manager."""

import os
from pathlib import Path
import stat

import pytest

from jobbot.cv import manager
from jobbot.cv.profiles import CVProfile


def contact():
    return {
        "nombre": "Candidata Sintética",
        "ubicacion": "Miramar",
        "email": "candidata@example.test",
        "telefono": "2230000000",
        "portfolio": "",
        "github": "",
    }


def profile(*, title="Cajera y repositora", summary="Perfil de prueba"):
    return {
        "code": "CV_Caja_Reposicion",
        "title": title,
        "summary": summary,
        "accent": "#234B72",
        "experience": [{
            "name": "Almacén Demo",
            "period": "2024–2025",
            "detail": "Experiencia sintética",
            "points": ["Atención al público", "Control de stock"],
        }],
        "education": [{"name": "Secundario completo", "period": "2020"}],
        "skills": ["Caja", "Reposición"],
        "idiomas": "Español",
        "projects": [],
        "sections": ["experience", "education", "skills"],
        "show_portfolio": False,
        "show_github": False,
        "show_photo": False,
        "food_handling": False,
        "emphasis": ["atención"],
    }


def test_lifecycle_reopen_and_never_mix_demo_profiles(tmp_path):
    directory = tmp_path / "private-cv"
    store_path = directory / "manager.json"
    source = tmp_path / "candidate-original-synthetic.json"
    source_bytes = b'{"synthetic":"untouched"}'
    source.write_bytes(source_bytes)
    source.chmod(0o600)

    first = manager.ProfileManager(store_path)
    assert first.snapshot()["profiles"] == []
    assert not directory.exists()
    assert not store_path.exists()
    assert first.list_profiles() == []

    shared = first.set_shared_contact(contact(), expected_version=0)
    assert shared["version"] == 1
    base = first.create_profile("CV Comercio", profile(), expected_version=1)
    assert base["version"] == 1 and base["store_version"] == 2
    assert first.set_default(base["id"], expected_version=2)["version"] == 3

    copy = first.duplicate_profile(base["id"], expected_version=3)
    assert copy["id"] != base["id"] and copy["name"] == "CV Comercio (copia)"
    assert copy["store_version"] == 4
    renamed = first.rename_profile(copy["id"], "CV Comercio para caja", expected_version=4)
    assert renamed["name"] == "CV Comercio para caja" and renamed["version"] == 2
    edited = first.edit_profile(
        copy["id"], profile(title="Caja y atención al cliente", summary="Versión editada"),
        expected_version=5,
    )
    assert edited["version"] == 3 and edited["store_version"] == 6
    with pytest.raises(manager.VersionConflict):
        first.rename_profile(copy["id"], "Edición obsoleta", expected_version=5)
    assert first.snapshot()["version"] == 6

    archived = first.archive_profile(copy["id"], expected_version=6)
    assert archived["archived"] is True and archived["store_version"] == 7
    assert [item["id"] for item in first.list_profiles()] == [base["id"]]
    assert {item["id"] for item in first.list_profiles(include_archived=True)} == {base["id"], copy["id"]}

    render_data = first.get_render_data(base["id"])
    assert render_data["contact"] == contact()
    assert isinstance(render_data["profile"], CVProfile)
    assert render_data["profile"].title == "Cajera y repositora"
    with pytest.raises(manager.ManagerError, match="archivado"):
        first.get_render_data(copy["id"])

    reopened = manager.ProfileManager(store_path)
    assert reopened.default_profile()["id"] == base["id"]
    assert reopened.snapshot()["version"] == 7
    assert source.read_bytes() == source_bytes
    assert stat.S_IMODE(store_path.stat().st_mode) == 0o600
    assert stat.S_IMODE(store_path.with_name(store_path.name + ".lock").stat().st_mode) == 0o600
    assert stat.S_IMODE(store_path.parent.stat().st_mode) == 0o700


def test_archiving_default_clears_selection_without_deleting(tmp_path):
    store = manager.ProfileManager(tmp_path / "private" / "profiles.json")
    store.create_profile("CV Demo", profile(), expected_version=0, contact=contact())
    selected = store.set_default(store.list_profiles()[0]["id"], expected_version=1)
    assert selected["version"] == 2
    profile_id = selected["default_id"]
    archived = store.archive_profile(profile_id, expected_version=2)
    assert archived["store_version"] == 3
    assert store.default_profile() is None
    assert store.list_profiles() == []
    assert store.get_profile(profile_id)["archived"] is True
    with pytest.raises(manager.ManagerError, match="archivado"):
        store.set_default(profile_id, expected_version=3)


def test_validation_and_stale_edits_do_not_write(tmp_path):
    path = tmp_path / "private" / "profiles.json"
    store = manager.ProfileManager(path)
    with pytest.raises(manager.ManagerError, match="perfil compartido"):
        store.create_profile("CV Demo", profile(), expected_version=0)
    store.create_profile("CV Demo", profile(), expected_version=0, contact=contact())
    before = store.snapshot()
    with pytest.raises(manager.ManagerError):
        store.edit_profile(before["profiles"][0]["id"], profile(title=""), expected_version=1)
    assert store.snapshot() == before
    with pytest.raises(manager.VersionConflict):
        store.create_profile("CV Obsoleto", profile(), expected_version=0, contact=contact())
    assert store.snapshot() == before


def test_failed_atomic_replace_keeps_previous_file(tmp_path, monkeypatch):
    path = tmp_path / "private" / "profiles.json"
    store = manager.ProfileManager(path)
    created = store.create_profile("CV Demo", profile(), expected_version=0, contact=contact())
    previous = path.read_bytes()
    real_replace = os.replace

    def fail_replace(source, destination):
        if Path(destination) == path:
            raise OSError("synthetic atomic replace failure")
        return real_replace(source, destination)

    monkeypatch.setattr(manager.os, "replace", fail_replace)
    with pytest.raises(manager.ManagerError, match="No se pudo guardar"):
        store.rename_profile(created["id"], "CV Renombrado", expected_version=1)
    monkeypatch.setattr(manager.os, "replace", real_replace)
    assert path.read_bytes() == previous
    assert store.get_profile(created["id"])["name"] == "CV Demo"
    assert not list(path.parent.glob("*.tmp"))


def test_public_store_permissions_are_rejected(tmp_path):
    store = manager.ProfileManager(tmp_path / "private" / "profiles.json")
    store.create_profile("CV Demo", profile(), expected_version=0, contact=contact())
    store.path.chmod(0o644)
    with pytest.raises(manager.ManagerError, match="archivo privado"):
        store.snapshot()
