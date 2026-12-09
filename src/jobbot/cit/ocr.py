"""OCR de imágenes acotadas en memoria, con confianza por línea."""

from __future__ import annotations

import csv
import io
import os
import subprocess
import sys
from dataclasses import dataclass, field, replace
from pathlib import Path

from PIL import Image, ImageOps, ImageStat, UnidentifiedImageError

from jobbot.cit.email_ocr import EMAIL, damaged_candidates


@dataclass(frozen=True, slots=True)
class Line:
    text: str
    confidence: float = 100.0
    bounds: tuple[int, int, int, int] | None = field(default=None, compare=False, repr=False)
    email_ocr: str = field(default="", compare=False, repr=False)


class ImageUnreadable(ValueError):
    """La imagen no pudo leerse o superó los límites."""


def _command(*args: str) -> list[str]:
    local_models = Path(sys.prefix) / "share" / "jobbot" / "tessdata"
    if not os.getenv("TESSDATA_PREFIX") and all(
        (local_models / f"{language}.traineddata").is_file() for language in ("spa", "eng")
    ):
        return ["tesseract", "--tessdata-dir", str(local_models), *args]
    return ["tesseract", *args]


def check_ocr() -> None:
    try:
        result = subprocess.run(
            _command("--list-langs"), capture_output=True, text=True, timeout=10, check=True,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise EnvironmentError("Instalá Tesseract para sincronizar avisos con imágenes.") from exc
    if not {"spa", "eng"}.issubset(result.stdout.splitlines()):
        raise EnvironmentError("Tesseract necesita los modelos 'spa' y 'eng'. Revisá TESSDATA_PREFIX.")


def _image(data: bytes, *, contrast: bool) -> bytes:
    try:
        with Image.open(io.BytesIO(data), formats=("JPEG", "PNG", "WEBP", "GIF")) as image:
            if image.width * image.height > 12_000_000 or getattr(image, "is_animated", False):
                raise ImageUnreadable("Imagen animada o superior a 12 megapíxeles")
            corrected = ImageOps.exif_transpose(image)
            if "A" in corrected.getbands() or "transparency" in corrected.info:
                rgba = corrected.convert("RGBA")
                background = Image.new("RGBA", rgba.size, "white")
                background.alpha_composite(rgba)
                corrected = background
            gray = corrected.convert("L")
            if contrast:
                gray = ImageOps.autocontrast(gray)
            with io.BytesIO() as output:
                gray.save(output, "PNG")
                return output.getvalue()
    except (OSError, UnidentifiedImageError, Image.DecompressionBombError) as exc:
        raise ImageUnreadable("Formato de imagen inválido o incompleto") from exc


def _read_pass(data: bytes, *, mode: int, contrast: bool, languages: str) -> tuple[Line, ...]:
    try:
        output = subprocess.run(
            _command("stdin", "stdout", "-l", languages, "--psm", str(mode), "-c", "tessedit_create_tsv=1"),
            input=_image(data, contrast=contrast), capture_output=True, timeout=20, check=True,
            env={**os.environ, "OMP_THREAD_LIMIT": "1"},
        ).stdout
    except subprocess.TimeoutExpired as exc:
        raise ImageUnreadable("El OCR superó el tiempo máximo") from exc
    except subprocess.CalledProcessError as exc:
        raise RuntimeError("Tesseract no pudo procesar la imagen") from exc
    grouped: dict[tuple[str, ...], list[tuple[str, float, int, int, int, int]]] = {}
    line_fields = ("page_num", "block_num", "par_num", "line_num")
    reader = csv.DictReader(io.StringIO(output.decode("utf-8-sig")), delimiter="\t", quoting=csv.QUOTE_NONE)
    dimensions = ("left", "top", "width", "height")
    if not set(reader.fieldnames or ()).issuperset((*line_fields, *dimensions, "text", "level", "conf")):
        raise RuntimeError("Tesseract devolvió una salida TSV inesperada")
    for word in reader:
        if word["level"] == "5" and (text := (word["text"] or "").strip()):
            key = tuple(word[field] for field in line_fields)
            left, top, width, height = (int(word[field]) for field in dimensions)
            grouped.setdefault(key, []).append((text, float(word["conf"]), left, top, left + width, top + height))
    return tuple(
        Line(
            " ".join(word[0] for word in words), min(word[1] for word in words),
            (min(word[2] for word in words), min(word[3] for word in words),
             max(word[4] for word in words), max(word[5] for word in words)),
        )
        for words in grouped.values()
    )


def _read_email_crop(image: Image.Image, bounds: tuple[int, int, int, int]) -> str:
    left, top, right, bottom = bounds
    pad = max(2, min(8, (bottom - top) // 8))
    crop = image.crop((max(0, left - pad), max(0, top - pad), min(image.width, right + pad), min(image.height, bottom + pad)))
    if not crop.width or not crop.height:
        return ""
    crop = ImageOps.autocontrast(crop)
    if ImageStat.Stat(crop).median[0] < 110:
        crop = ImageOps.invert(crop)
    scale = min(4, max(1, 80 / crop.height), 2400 / crop.width)
    crop = crop.resize((max(1, round(crop.width * scale)), max(1, round(crop.height * scale))), Image.Resampling.LANCZOS)
    with io.BytesIO() as output:
        ImageOps.expand(crop, border=8, fill=255).save(output, "PNG")
        try:
            result = subprocess.run(
                _command("stdin", "stdout", "-l", "eng", "--psm", "7", "-c", "load_system_dawg=0",
                         "-c", "load_freq_dawg=0"),
                input=output.getvalue(), capture_output=True, timeout=6, check=True,
                env={**os.environ, "OMP_THREAD_LIMIT": "1"},
            )
        except subprocess.SubprocessError:
            return ""
    return result.stdout.decode("utf-8", errors="replace").strip()


def read_image(data: bytes) -> tuple[tuple[Line, ...], tuple[Line, ...]]:
    passes = (
        _read_pass(data, mode=6, contrast=False, languages="spa+eng"),
        _read_pass(data, mode=11, contrast=True, languages="eng+spa"),
    )
    suspects = [(index, number, line) for index, lines in enumerate(passes) for number, line in enumerate(lines)
                if line.bounds and not EMAIL.search(line.text) and damaged_candidates(line.text)]
    if not suspects:
        return passes
    enriched = [list(lines) for lines in passes]
    scanned_rows: list[tuple[int, int]] = []
    with Image.open(io.BytesIO(_image(data, contrast=False))) as gray:
        for index, number, line in suspects:
            bounds = line.bounds
            if bounds is None:
                continue
            _, top, _, bottom = bounds
            center = (top + bottom) // 2
            if any(start <= center <= end for start, end in scanned_rows):
                continue
            scanned_rows.append((top, bottom))
            enlarged = _read_email_crop(gray, bounds)
            enriched[index][number] = replace(line, email_ocr=enlarged)
            if len(scanned_rows) == 3:
                break
    return tuple(enriched[0]), tuple(enriched[1])
