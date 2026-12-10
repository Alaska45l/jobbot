"""Genera vistas previas locales con el mismo compilador de las postulaciones."""

from __future__ import annotations

import argparse
import asyncio
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from jobbot.cv.builder import compilar_cv_dinamico
from jobbot.cv.profiles import PROFILES


async def regenerate_previews(output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    with TemporaryDirectory(prefix=".cv-preview-", dir=output_dir) as staging_dir:
        staged = Path(staging_dir)
        for code in PROFILES:
            pdf = await compilar_cv_dinamico("Vista previa", [], perfil_cv=code)
            path = staged / f"{code}.pdf"
            with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as handle:
                handle.write(pdf)

        for path in staged.iterdir():
            path.replace(output_dir / path.name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--salida", type=Path, default=Path(".jobbot/preview"))
    args = parser.parse_args()
    asyncio.run(regenerate_previews(args.salida))
