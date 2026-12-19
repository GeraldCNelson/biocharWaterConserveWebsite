"""Prebuild a 15-minute logger archive from published Parquet data."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from biochar_app.scripts.bulk_downloads import _zip_bytes, build_logger_download_files
from biochar_app.scripts.prebuilt_logger_download import (
    ARCHIVE_DIR,
    MANIFEST_VERSION,
    file_digest,
    logger_inputs,
    manifest_path,
    stored_archive_name,
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("year", type=int)
    parser.add_argument("--unit-system", choices=("us", "metric"), default="us")
    parser.add_argument("--output-dir", type=Path, default=ARCHIVE_DIR)
    args = parser.parse_args()

    stem = f"biochar_loggers_{args.year}_15min"
    expected = {f"{stem}.csv", f"{stem}_ratios.csv", "README.txt"}
    inputs = logger_inputs(args.year)
    files = build_logger_download_files(args.year, "15min", args.unit_system)
    if len(files) != len(expected) or {name for name, _ in files} != expected:
        raise RuntimeError(f"Missing or unexpected ZIP members for {stem}")
    if any(not content for _, content in files):
        raise RuntimeError(f"Empty ZIP member for {stem}")

    args.output_dir.mkdir(parents=True, exist_ok=True)
    target = args.output_dir / stored_archive_name(args.year, args.unit_system)
    with TemporaryDirectory(dir=args.output_dir) as scratch:
        pending = Path(scratch) / target.name
        pending.write_bytes(_zip_bytes(files))
        with ZipFile(pending) as archive:
            bad_member = archive.testzip()
            if bad_member is not None:
                raise RuntimeError(f"ZIP integrity check failed for {bad_member}")
        metadata = {
            "version": MANIFEST_VERSION,
            "unit_system": args.unit_system,
            "parquet": inputs,
            "archive": file_digest(pending),
        }
        pending_manifest = manifest_path(pending)
        pending_manifest.write_text(json.dumps(metadata) + "\n", encoding="utf-8")
        if inputs != logger_inputs(args.year):
            raise RuntimeError(f"Parquet inputs changed during the ZIP build for {stem}")

        pending.replace(target)
        pending_manifest.replace(manifest_path(target))

    print(f"Verified logger download ZIP: {target}", flush=True)


if __name__ == "__main__":
    main()
