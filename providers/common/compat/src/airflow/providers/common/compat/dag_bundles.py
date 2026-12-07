# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import ctypes
import errno
import logging
import os
import shutil
import tarfile
import tempfile
from collections.abc import Callable
from pathlib import Path

_ARCHIVE_VERSION_FILE = ".airflow_archive_version"
_AT_FDCWD = -100
_RENAME_EXCHANGE = 2
log = logging.getLogger(__name__)


def stage_bundle_from_archive(
    *,
    archive_version: str,
    destination: Path,
    download_archive: Callable[[Path], None],
) -> bool:
    """Stage an archive into ``destination`` and atomically replace its current contents."""
    if _read_staged_archive_version(destination) == archive_version:
        return False

    destination.parent.mkdir(parents=True, exist_ok=True)
    temp_dir = tempfile.mkdtemp(prefix=f".{destination.name}.staging-", dir=destination.parent)
    try:
        staging_dir = Path(temp_dir)
        archive_path = staging_dir / "bundle.tar.gz"
        extracted_dir = staging_dir / "bundle"
        extracted_dir.mkdir()

        download_archive(archive_path)
        _extract_archive(archive_path, extracted_dir)
        (extracted_dir / _ARCHIVE_VERSION_FILE).write_text(archive_version)
        _replace_directory(destination=destination, replacement=extracted_dir)
    finally:
        try:
            shutil.rmtree(temp_dir)
        except OSError:
            log.warning("Unable to clean bundle staging directory %s", temp_dir, exc_info=True)
    return True


def _read_staged_archive_version(destination: Path) -> str | None:
    version_path = destination / _ARCHIVE_VERSION_FILE
    if not version_path.is_file():
        return None
    return version_path.read_text()


def _extract_archive(archive_path: Path, destination: Path) -> None:
    destination_resolved = destination.resolve()
    with tarfile.open(archive_path, mode="r:gz") as archive:
        for member in archive:
            target = destination / member.name
            if Path(member.name).is_absolute() or not target.resolve().is_relative_to(destination_resolved):
                raise ValueError(f"Archive member {member.name!r} escapes the destination directory.")
            if not member.isfile() and not member.isdir():
                raise ValueError(f"Archive member {member.name!r} is not a regular file or directory.")
            archive.extract(member, destination)


def _replace_directory(*, destination: Path, replacement: Path) -> None:
    if not destination.exists():
        os.replace(replacement, destination)
        return

    # Exchange keeps the destination visible even when it is a non-empty directory.
    libc = ctypes.CDLL(None, use_errno=True)
    exchange = getattr(libc, "renameat2", None)
    if exchange is None:
        raise OSError(errno.ENOTSUP, "Atomic directory exchange is not supported")
    exchange.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    exchange.restype = ctypes.c_int
    if (
        exchange(_AT_FDCWD, os.fsencode(replacement), _AT_FDCWD, os.fsencode(destination), _RENAME_EXCHANGE)
        != 0
    ):
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), str(destination))
