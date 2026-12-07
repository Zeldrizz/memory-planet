"""Verified, offline-first GeoNames catalog with an optional bounded refresh."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
import zlib

SOURCE_URL = "https://download.geonames.org/export/dump/cities500.zip"
MAX_DOWNLOAD_BYTES = 32 << 20
MAX_CONTENT_BYTES = 128 << 20
BUNDLE = Path(__file__).resolve().parent / "catalog"


def validate(path: Path, expected_digest: str | None = None) -> str:
    if not 0 < path.stat().st_size <= MAX_DOWNLOAD_BYTES:
        raise ValueError("city catalog size is invalid")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if expected_digest is not None and digest != expected_digest:
        raise ValueError("bundled city catalog checksum differs")
    try:
        with zipfile.ZipFile(path) as archive:
            if archive.namelist() != ["cities500.txt"]:
                raise ValueError("city catalog must contain only cities500.txt")
            member = archive.getinfo("cities500.txt")
            if not 0 < member.file_size <= MAX_CONTENT_BYTES:
                raise ValueError("uncompressed city catalog size is invalid")
            # Reading the entire member checks CRC as well as the declared size.
            total = 0
            with archive.open(member) as source:
                while block := source.read(1 << 20):
                    total += len(block)
                    if total > MAX_CONTENT_BYTES:
                        raise ValueError("uncompressed city catalog exceeds limit")
    except (zipfile.BadZipFile, EOFError, zlib.error, NotImplementedError) as error:
        raise ValueError("city catalog archive is invalid") from error
    return digest


def install(destination: Path, writer, expected_digest: str | None = None) -> str:
    """Publish only a complete, validated archive; keep the previous cache on error."""
    descriptor, name = tempfile.mkstemp(prefix=".catalog-", dir=destination.parent)
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, "wb") as output:
            writer(output)
            output.flush()
            os.fsync(output.fileno())
        digest = validate(temporary, expected_digest)
        os.replace(temporary, destination)
        return digest
    finally:
        temporary.unlink(missing_ok=True)


def download(destination: Path) -> str:
    def write(output):
        started = time.monotonic()
        with urllib.request.urlopen(SOURCE_URL, timeout=15) as response:
            total = 0
            while block := response.read(1 << 20):
                total += len(block)
                if total > MAX_DOWNLOAD_BYTES or time.monotonic() - started > 60:
                    raise ValueError("city catalog download exceeds limits")
                output.write(block)

    return install(destination, write)


def ensure_catalog(state: Path, *, refresh: bool = False, bundle: Path = BUNDLE) -> str:
    state.mkdir(parents=True, exist_ok=True)
    destination = state / "cities500.zip"
    cached_digest = None
    if destination.is_file():
        try:
            cached_digest = validate(destination)
        except (OSError, ValueError, zipfile.BadZipFile, RuntimeError):
            print("GeoNames: invalid cache; a verified snapshot will replace it.")
    if refresh:
        for attempt in range(1, 4):
            try:
                digest = download(destination)
                print("GeoNames: refreshed catalog from the official source.")
                return digest
            except (OSError, ValueError, zipfile.BadZipFile, RuntimeError) as error:
                print(f"GeoNames: refresh attempt {attempt}/3 failed ({type(error).__name__}).")
                if attempt < 3:
                    time.sleep(attempt)
        print("GeoNames: source unavailable; continuing with the local catalog.")
    if cached_digest is not None:
        print("GeoNames: using the validated local cache.")
        return cached_digest
    metadata = json.loads((bundle / "metadata.json").read_text())
    source = bundle / "cities500.zip"
    expected_digest = metadata["sha256"]
    if metadata["source_url"] != SOURCE_URL:
        raise ValueError("bundled city catalog has an unexpected source")
    validate(source, expected_digest)
    with source.open("rb") as stream:
        digest = install(destination, lambda output: shutil.copyfileobj(stream, output), expected_digest)
    if digest != expected_digest:
        raise ValueError("city catalog changed while copying")
    print("GeoNames: using the bundled snapshot; no network request needed.")
    return digest
