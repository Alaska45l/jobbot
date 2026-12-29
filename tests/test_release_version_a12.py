"""Version checks with a synthetic installation and no server startup."""

import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tomllib

import pytest

from jobbot import __version__


@pytest.mark.parametrize(("installed", "package", "reinstall"), [
    ("3.3.1", "3.3.1", False),
    ("3.1.1", "3.3.1", True),  # An editable checkout changed, but its installed metadata didn't.
    ("3.3.1", "3.1.1", True),
])
def test_launcher_checks_installed_and_imported_versions(tmp_path, installed, package, reinstall):
    repo = Path(__file__).resolve().parents[1]
    version = tomllib.loads((repo / "pyproject.toml").read_text())["project"]["version"]
    assert version == __version__ == "3.3.1"
    shutil.copy2(repo / "iniciar-buscador.sh", tmp_path)
    stub = tmp_path / ".venv" / "bin" / "python"
    stub.parent.mkdir(parents=True)
    stub.write_text(
        '#!/bin/sh\n'
        'case "$1" in\n'
        f'  -c) exec {shlex.quote(sys.executable)} "$@" ;;\n'
        '  -m) printf "%s\\n" "$2" ;;\n'
        'esac\n'
    )
    stub.chmod(0o755)
    (tmp_path / "jobbot.py").write_text(f"__version__ = {package!r}\n")
    dist = tmp_path / f"jobbot-{installed}.dist-info"
    dist.mkdir()
    (dist / "METADATA").write_text(f"Name: jobbot\nVersion: {installed}\n")

    result = subprocess.run(
        ["sh", str(tmp_path / "iniciar-buscador.sh")],
        env={**os.environ, "JOBBOT_SEARCH_SOURCES": "", "PYTHONPATH": str(tmp_path)},
        check=True, capture_output=True, text=True,
    )
    assert result.stdout.splitlines()[-1] == "jobbot"
    assert ("pip" in result.stdout.splitlines()) is reinstall
