"""Private, durable files for a deployment's non-replaceable bootstrap state."""

from __future__ import annotations

import fcntl
import os
import stat
from contextlib import contextmanager
from pathlib import Path


def write(path: Path, content: str | bytes) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    descriptor = os.open(
        path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
    )
    try:
        with os.fdopen(descriptor, "wb") as output:
            output.write(content.encode() if isinstance(content, str) else content)
            output.flush()
            os.fsync(output.fileno())
        sync_directory(path.parent)
    except BaseException:
        path.unlink(missing_ok=True)
        raise


def read(path: Path, maximum: int = 2 << 20) -> bytes:
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(descriptor, "rb") as source:
        properties = os.fstat(source.fileno())
        if (
            not stat.S_ISREG(properties.st_mode)
            or properties.st_uid != os.getuid()
            or stat.S_IMODE(properties.st_mode) & 0o077
        ):
            raise ValueError(
                f"bootstrap file must be a private regular file: {path.name}"
            )
        data = source.read(maximum + 1)
        if len(data) > maximum:
            raise ValueError(f"bootstrap file exceeds its limit: {path.name}")
        return data


def sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def sync_tree(path: Path) -> None:
    directories = [path]
    for entry in path.rglob("*"):
        if entry.is_dir():
            directories.append(entry)
            continue
        descriptor = os.open(entry, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    for entry in sorted(directories, key=lambda value: len(value.parts), reverse=True):
        sync_directory(entry)


def directory(path: Path) -> None:
    properties = path.lstat()
    if (
        not stat.S_ISDIR(properties.st_mode)
        or properties.st_uid != os.getuid()
        or stat.S_IMODE(properties.st_mode) & 0o077
    ):
        raise ValueError(
            "bootstrap directory must be private and owned by the current user"
        )


@contextmanager
def lock(target: Path):
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = target.parent / f".{target.name}.lock"
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        properties = os.fstat(descriptor)
        if (
            properties.st_uid != os.getuid()
            or not stat.S_ISREG(properties.st_mode)
            or stat.S_IMODE(properties.st_mode) & 0o077
        ):
            raise ValueError("bootstrap lock is not a private regular file")
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError("another process is preparing this deployment") from error
        yield
    finally:
        os.close(descriptor)
