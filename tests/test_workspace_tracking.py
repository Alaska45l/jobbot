import asyncio
from pathlib import Path

import pytest

from jobbot.db import tracking
from jobbot.search import paths, workspace_paths


TARGET = "vac-sintetica"


def test_concurrent_workspaces_keep_profile_state_and_history_separate(tmp_path, monkeypatch):
    personal = tmp_path / "personal.db"
    monkeypatch.setenv("JOBBOT_DB_PATH", str(personal))
    personal_profile = tracking.save_profile({"city": "Necochea"})
    personal_record = tracking.save_tracking(TARGET, {"operation_id": "crear", "state": "nueva"})
    for name in ("uno", "dos"):
        (tmp_path / name).mkdir()

    async def run():
        start = asyncio.Barrier(2)
        written = asyncio.Barrier(2)

        async def update(name, city, state):
            with workspace_paths(tmp_path, name):
                catalog = paths()[1]
                await start.wait()
                assert await asyncio.to_thread(tracking.list_tracking) == []
                profile = await asyncio.to_thread(tracking.save_profile, {"city": city}, db_path=catalog)
                record = await asyncio.to_thread(
                    tracking.save_tracking, TARGET,
                    {"operation_id": "crear", "state": state, "notes": city},
                )
                await written.wait()
                assert await asyncio.to_thread(tracking.get_profile) == profile
                assert await asyncio.to_thread(tracking.list_tracking, db_path=catalog) == [record]
                events = await asyncio.to_thread(tracking.history, TARGET)
                assert [(event["operation_id"], event["state"], event["notes"]) for event in events] == [
                    ("crear", state, city),
                ]
                assert profile["city"] == city

        await asyncio.wait_for(
            asyncio.gather(update("uno", "Batán", "guardada"), update("dos", "Miramar", "revisada")),
            timeout=5,
        )

    asyncio.run(run())
    assert tracking.get_profile() == personal_profile
    assert tracking.list_tracking() == [personal_record]
    assert [event["state"] for event in tracking.history(TARGET)] == ["nueva"]

    other = tmp_path / "otro-personal.db"
    explicit_profile = tracking.save_profile({"city": "Balcarce"}, db_path=other)
    assert tracking.get_profile(db_path=other) == explicit_profile
    assert tracking.get_profile() == personal_profile


def test_tracking_rejects_foreign_path_before_checking_or_opening_it(tmp_path, monkeypatch):
    (tmp_path / "uno").mkdir()
    foreign = tmp_path / "otro.db"
    foreign.touch()
    original_is_file = Path.is_file
    original_open = tracking.os.open

    def is_file(path):
        assert path != foreign
        return original_is_file(path)

    def open_file(path, *args, **kwargs):
        assert path != foreign
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "is_file", is_file)
    monkeypatch.setattr(tracking.os, "open", open_file)
    with workspace_paths(tmp_path, "uno"):
        for reader in (tracking.get_profile, tracking.list_tracking):
            with pytest.raises(ValueError, match="espacio activo"):
                reader(db_path=foreign)
        with pytest.raises(ValueError, match="espacio activo"):
            tracking.history(TARGET, db_path=foreign)
        with pytest.raises(ValueError, match="espacio activo"):
            tracking.save_profile({"city": "Batán"}, db_path=foreign)
        with pytest.raises(ValueError, match="espacio activo"):
            tracking.save_tracking(TARGET, {"operation_id": "crear"}, db_path=foreign)
