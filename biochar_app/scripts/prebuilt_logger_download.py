"""Verify that a prebuilt ZIP matches the Parquet data currently on disk."""

from __future__ import annotations

import hashlib
import json
import os
from functools import lru_cache
from pathlib import Path
from typing import BinaryIO

from biochar_app.config.paths import LOGGER_DOWNLOADS_DIR, PARQUET_SUMMARY_DIR
from biochar_app.scripts.data_loading import _weather_parquet_candidates

ARCHIVE_DIR = LOGGER_DOWNLOADS_DIR / "bulk"
MANIFEST_VERSION = 1


def _file_identity(info: os.stat_result) -> tuple[int, ...]:
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


@lru_cache(maxsize=128)
def _digest_at(path: Path, identity: tuple[int, ...]) -> str:
    with path.open("rb") as data:
        if _file_identity(os.fstat(data.fileno())) != identity:
            raise OSError(f"File changed before hashing: {path}")
        digest = hashlib.file_digest(data, "sha256").hexdigest()
        if _file_identity(os.fstat(data.fileno())) != identity:
            raise OSError(f"File changed during hashing: {path}")
    return digest


def file_digest(path: Path) -> str:
    return _digest_at(path, _file_identity(path.stat()))


def logger_inputs(year: int) -> dict[str, str | None]:
    base = PARQUET_SUMMARY_DIR / "15min"
    weather = next(
        (path for path in _weather_parquet_candidates(year, "15min") if path.exists()),
        None,
    )
    return {
        "logger": file_digest(base / f"{year}_15min.parquet"),
        "ratios": file_digest(base / f"{year}_15min_ratios.parquet"),
        "weather": file_digest(weather) if weather is not None else None,
    }


def archive_name(year: int) -> str:
    return f"biochar_loggers_{year}_15min.zip"


def stored_archive_name(year: int, unit_system: str) -> str:
    if unit_system == "metric":
        return f"biochar_loggers_{year}_15min_metric.zip"
    return archive_name(year)


def manifest_path(archive: Path) -> Path:
    return archive.with_suffix(".json")


def open_current_archive(year: int, unit_system: str) -> tuple[BinaryIO, int] | None:
    archive = ARCHIVE_DIR / stored_archive_name(year, unit_system)
    try:
        manifest = json.loads(manifest_path(archive).read_text(encoding="utf-8"))
        if not isinstance(manifest, dict) or manifest.get("version") != MANIFEST_VERSION:
            return None
        if manifest.get("unit_system") != unit_system:
            return None
        identity = _file_identity(archive.stat())
        if manifest.get("parquet") != logger_inputs(year):
            return None
        if manifest.get("archive") != _digest_at(archive, identity):
            return None
        stream = archive.open("rb")
        if _file_identity(os.fstat(stream.fileno())) != identity:
            stream.close()
            return None
        return stream, identity[2]
    except (OSError, ValueError):
        return None
