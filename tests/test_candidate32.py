"""Candidate path and demo-profile resolution with disposable synthetic files."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path


_INSPECT = r'''
import json
from jobbot.cv import profiles
profile = profiles.get_profile("CV_Caja_Reposicion")
barista = profiles.get_profile("CV_Barista")
print(json.dumps({
    "configured": profiles.CANDIDATE_CONFIGURED,
    "contact_name": profiles.CONTACT["nombre"],
    "contact_email": profiles.CONTACT["email"],
    "profile_count": len(profiles.PROFILES),
    "configured_caja": profiles.perfil_configurado("CV_Caja_Reposicion"),
    "configured_caja_alias": profiles.perfil_configurado("CV_Caja"),
    "caja_code": profile.code,
    "caja_title": profile.title,
    "caja_summary": profile.summary,
    "caja_skills": list(profile.skills),
    "caja_sections": list(profile.sections),
    "caja_experience_count": len(profile.experience),
    "barista_configured": profiles.perfil_configurado("CV_Barista"),
    "barista_summary": barista.summary,
    "demo_codes": sorted(code for code in profiles.PROFILES if not profiles.perfil_configurado(code)),
}, ensure_ascii=False))
'''


def _candidate(*, full_profile: bool) -> dict:
    profile = {
        "code": "CV_Caja_Reposicion",
        "title": "Caja y reposición · CV sintético",
    }
    if full_profile:
        profile.update({
            "summary": "Perfil completo sintético para pruebas locales.",
            "accent": "#2A5A70",
            "experience": [{
                "name": "Comercio de prueba",
                "period": "2021–2024",
                "detail": "Experiencia sintética en caja.",
                "points": ["Cobro de demostración", "Reposición sintética"],
            }],
            "education": [{"name": "Estudios sintéticos"}],
            "skills": ["Caja", "Control de stock"],
            "idiomas": "Español",
            "sections": ["experience", "education", "skills", "idiomas"],
            "emphasis": ["Atención al cliente"],
        })
    return {
        "version": 1,
        "contacto": {
            "nombre": "Candidata de prueba",
            "ubicacion": "Mar del Plata, Argentina",
            "email": "candidata@example.test",
            "telefono": "",
            "portfolio": "",
            "github": "",
        },
        "perfiles": [profile],
    }


def _write_candidate(path: Path, payload: dict) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    if os.name == "posix":
        path.chmod(0o600)
    return path


def _import_profiles(cwd: Path, home: Path, candidate_value: str | None) -> subprocess.CompletedProcess[str]:
    repo = Path(__file__).resolve().parents[1]
    env = {
        "HOME": str(home),
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(repo / "src"),
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHON_DOTENV_DISABLED": "1",
    }
    if candidate_value is not None:
        env["JOBBOT_CANDIDATE_FILE"] = candidate_value
    return subprocess.run(
        [sys.executable, "-c", _INSPECT],
        cwd=cwd,
        env=env,
        text=True,
        capture_output=True,
        check=False,
        timeout=10,
    )


def _summary(result: subprocess.CompletedProcess[str]) -> dict:
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def test_explicit_launcher_path_loads_complete_synthetic_profile(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    candidate = _write_candidate(home / "candidate.json", _candidate(full_profile=True))

    # Match the launcher's environment contract while keeping cwd/HOME disposable.
    data = _summary(_import_profiles(tmp_path, home, "~/candidate.json"))

    assert data["configured"] is True
    assert data["contact_name"] == "Candidata de prueba"
    assert data["contact_email"] == "candidata@example.test"
    assert data["caja_code"] == "CV_Caja_Reposicion"
    assert data["caja_title"] == "Caja y reposición · CV sintético"
    assert data["caja_experience_count"] == 1
    assert data["caja_skills"] == ["Caja", "Control de stock"]
    assert data["configured_caja"] is True
    assert data["configured_caja_alias"] is True
    assert candidate.is_relative_to(home)


def test_default_local_path_loads_partial_profile_and_leaves_other_profiles_demo(tmp_path: Path) -> None:
    cwd = tmp_path / "workspace"
    home = tmp_path / "home"
    cwd.mkdir()
    home.mkdir()
    path = _write_candidate(cwd / ".jobbot" / "candidato.json", _candidate(full_profile=False))

    data = _summary(_import_profiles(cwd, home, None))

    assert path.is_relative_to(cwd)
    assert data["configured"] is True
    assert data["caja_title"] == "Caja y reposición · CV sintético"
    assert data["caja_summary"] == ""
    assert data["caja_skills"] == []
    assert data["caja_sections"] == ["experience", "education", "projects", "skills", "idiomas"]
    assert data["caja_experience_count"] == 0
    assert data["barista_configured"] is False
    assert "demostración" in data["barista_summary"].casefold()
    assert data["profile_count"] == 12


def test_absent_candidate_uses_demo_catalogue_without_creating_candidate_files(tmp_path: Path) -> None:
    cwd = tmp_path / "empty-workspace"
    home = tmp_path / "home"
    cwd.mkdir()
    home.mkdir()

    data = _summary(_import_profiles(cwd, home, None))

    assert data["configured"] is False
    assert data["contact_name"] == "Candidato de demostración"
    assert data["contact_email"] == "candidato@example.test"
    assert data["profile_count"] == 12
    assert data["configured_caja"] is False
    assert "demostración" in data["caja_summary"].casefold()
    assert len(data["demo_codes"]) == 12
    assert not (cwd / ".jobbot" / "candidato.json").exists()


def test_missing_explicit_candidate_path_fails_safely_instead_of_using_demo(tmp_path: Path) -> None:
    cwd = tmp_path / "workspace"
    home = tmp_path / "home"
    cwd.mkdir()
    home.mkdir()
    missing = home / "not-created.json"

    result = _import_profiles(cwd, home, "~/not-created.json")

    assert result.returncode != 0
    assert "Configuración del candidato inválida" in result.stderr
    assert str(home) not in result.stderr
    assert not missing.exists()
