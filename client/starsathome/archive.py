"""Safe unpacking of result archives (made on volunteers' machines, so untrusted)."""

from __future__ import annotations

import hashlib
import tarfile
from pathlib import Path, PurePosixPath

MAX_MEMBERS = 5000


class ArchiveError(ValueError):
    pass


def inspect_archive(path: Path, max_uncompressed: int) -> list[str]:
    """Member names, or ArchiveError if the archive is unsafe."""
    names = []
    total = 0
    try:
        with tarfile.open(path, "r:gz") as tar:
            for info in tar:
                if not (info.isfile() or info.isdir()):
                    raise ArchiveError(f"{info.name}: only files and directories are allowed")
                pure = PurePosixPath(info.name)
                if pure.is_absolute() or ".." in pure.parts:
                    raise ArchiveError(f"{info.name}: unsafe path")
                total += info.size
                names.append(info.name)
                if len(names) > MAX_MEMBERS:
                    raise ArchiveError("too many files")
                if total > max_uncompressed:
                    raise ArchiveError("uncompressed size exceeds the limit")
    except (tarfile.TarError, EOFError, OSError) as exc:
        raise ArchiveError(f"not a readable .tar.gz: {exc}") from exc
    return names


def extract_archive(path: Path, dest: Path, max_uncompressed: int) -> list[str]:
    names = inspect_archive(path, max_uncompressed)
    dest.mkdir(parents=True, exist_ok=True)
    with tarfile.open(path, "r:gz") as tar:
        tar.extractall(dest, filter="data")
    return names


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()
