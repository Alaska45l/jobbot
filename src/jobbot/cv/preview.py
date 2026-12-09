"""Genera los PDF de vista previa con el mismo compilador que usa JobBot."""

from __future__ import annotations

import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from jobbot.cv.builder import PROJECT_ROOT, compilar_cv_dinamico
from jobbot.cv.profiles import PROFILES


async def regenerate_previews(output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".cv-preview-", dir=output_dir) as staging_dir:
        staged = Path(staging_dir)
        for code in PROFILES:
            pdf = await compilar_cv_dinamico("Vista previa", [], perfil_cv=code)
            (staged / f"{code}.pdf").write_bytes(pdf)

        # Publicar solo después de que todos los perfiles hayan compilado.
        for code in PROFILES:
            filename = f"{code}.pdf"
            (staged / filename).replace(output_dir / filename)


if __name__ == "__main__":
    asyncio.run(regenerate_previews(PROJECT_ROOT / "cvs" / "preview"))
