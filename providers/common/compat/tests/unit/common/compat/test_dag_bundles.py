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

import shutil
import tarfile
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from airflow.providers.common.compat.dag_bundles import _replace_directory, stage_bundle_from_archive


def _build_archive(archive_path: Path, files: dict[str, str]) -> None:
    source_dir = archive_path.parent / "source"
    source_dir.mkdir()
    for name, contents in files.items():
        file_path = source_dir / name
        file_path.parent.mkdir(parents=True, exist_ok=True)
        file_path.write_text(contents)
    with tarfile.open(archive_path, mode="w:gz") as archive:
        for file_path in source_dir.rglob("*"):
            if file_path.is_file():
                archive.add(file_path, arcname=file_path.relative_to(source_dir))


def test_stage_bundle_from_archive_replaces_destination(tmp_path):
    archive_path = tmp_path / "bundle.tar.gz"
    destination = tmp_path / "bundle"
    destination.mkdir()
    (destination / "stale.py").write_text("stale")
    _build_archive(archive_path, {"dag.py": "new", "common/config.py": "configuration"})

    staged = stage_bundle_from_archive(
        archive_version="archive-v1",
        destination=destination,
        download_archive=lambda target: shutil.copy(archive_path, target),
    )

    assert staged is True
    assert not (destination / "stale.py").exists()
    assert (destination / "dag.py").read_text() == "new"
    assert (destination / "common" / "config.py").read_text() == "configuration"
    assert (destination / ".airflow_archive_version").read_text() == "archive-v1"


def test_stage_bundle_from_archive_skips_matching_version(tmp_path):
    archive_path = tmp_path / "bundle.tar.gz"
    destination = tmp_path / "bundle"
    _build_archive(archive_path, {"dag.py": "new"})
    download_archive = Mock(side_effect=lambda target: shutil.copy(archive_path, target))

    stage_bundle_from_archive(
        archive_version="archive-v1",
        destination=destination,
        download_archive=download_archive,
    )

    staged = stage_bundle_from_archive(
        archive_version="archive-v1",
        destination=destination,
        download_archive=download_archive,
    )

    assert staged is False
    download_archive.assert_called_once()


@pytest.mark.parametrize(
    "member_name", ["../outside.py", "../../outside.py", "nested/../../../outside.py", "absolute"]
)
def test_stage_bundle_from_archive_rejects_path_traversal_and_preserves_destination(tmp_path, member_name):
    archive_path = tmp_path / "bundle.tar.gz"
    destination = tmp_path / "bundle"
    destination.mkdir()
    (destination / "dag.py").write_text("existing")
    outside = tmp_path / "outside.py"
    outside.write_text("unchanged")
    if member_name == "absolute":
        member_name = str(outside)
    with tarfile.open(archive_path, mode="w:gz") as archive:
        member = tarfile.TarInfo(member_name)
        member.size = 6
        archive.addfile(member, BytesIO(b"unsafe"))

    with pytest.raises(ValueError, match="escapes the destination directory"):
        stage_bundle_from_archive(
            archive_version="archive-v2",
            destination=destination,
            download_archive=lambda target: shutil.copy(archive_path, target),
        )

    assert (destination / "dag.py").read_text() == "existing"
    assert outside.read_text() == "unchanged"


@patch(
    "airflow.providers.common.compat.dag_bundles._replace_directory",
    autospec=True,
    side_effect=OSError("replacement failed"),
)
def test_stage_bundle_from_archive_restores_destination_when_swap_fails(mock_replace, tmp_path):
    archive_path = tmp_path / "bundle.tar.gz"
    destination = tmp_path / "bundle"
    destination.mkdir()
    (destination / "dag.py").write_text("existing")
    _build_archive(archive_path, {"dag.py": "replacement"})
    with pytest.raises(OSError, match="replacement failed"):
        stage_bundle_from_archive(
            archive_version="archive-v2",
            destination=destination,
            download_archive=lambda target: shutil.copy(archive_path, target),
        )

    assert (destination / "dag.py").read_text() == "existing"


@patch(
    "airflow.providers.common.compat.dag_bundles.shutil.rmtree",
    autospec=True,
    side_effect=PermissionError("cleanup failed"),
)
def test_cleanup_failure_does_not_fail_published_bundle(mock_cleanup, tmp_path):
    archive_path = tmp_path / "bundle.tar.gz"
    destination = tmp_path / "bundle"
    destination.mkdir()
    (destination / "old.py").write_text("old")
    _build_archive(archive_path, {"dag.py": "new"})
    assert stage_bundle_from_archive(
        archive_version="v2",
        destination=destination,
        download_archive=lambda target: shutil.copy(archive_path, target),
    )
    assert (destination / "dag.py").read_text() == "new"
    assert not (destination / "old.py").exists()


@patch("airflow.providers.common.compat.dag_bundles.ctypes.CDLL", autospec=True)
def test_exchange_unavailable_preserves_destination(load_library, tmp_path):
    load_library.return_value = SimpleNamespace()
    destination = tmp_path / "bundle"
    destination.mkdir()
    (destination / "dag.py").write_text("existing")
    replacement = tmp_path / "replacement"
    replacement.mkdir()
    with pytest.raises(OSError, match="not supported"):
        _replace_directory(destination=destination, replacement=replacement)
    assert (destination / "dag.py").read_text() == "existing"


def test_exchange_error_preserves_destination(tmp_path):
    destination = tmp_path / "bundle"
    destination.mkdir()
    (destination / "dag.py").write_text("existing")
    with pytest.raises(FileNotFoundError):
        _replace_directory(destination=destination, replacement=tmp_path / "missing")
    assert (destination / "dag.py").read_text() == "existing"
