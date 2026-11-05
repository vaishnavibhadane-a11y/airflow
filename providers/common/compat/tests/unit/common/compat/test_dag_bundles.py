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

import os
import shutil
import tarfile
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from airflow.providers.common.compat.dag_bundles import stage_bundle_from_archive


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


def test_stage_bundle_from_archive_rejects_path_traversal_and_preserves_destination(tmp_path):
    archive_path = tmp_path / "bundle.tar.gz"
    destination = tmp_path / "bundle"
    destination.mkdir()
    (destination / "dag.py").write_text("existing")
    source_file = tmp_path / "source.py"
    source_file.write_text("unsafe")
    with tarfile.open(archive_path, mode="w:gz") as archive:
        archive.add(source_file, arcname="../outside.py")

    with pytest.raises(ValueError, match="escapes the destination directory"):
        stage_bundle_from_archive(
            archive_version="archive-v2",
            destination=destination,
            download_archive=lambda target: shutil.copy(archive_path, target),
        )

    assert (destination / "dag.py").read_text() == "existing"
    assert not (tmp_path / "outside.py").exists()


def test_stage_bundle_from_archive_restores_destination_when_swap_fails(tmp_path):
    archive_path = tmp_path / "bundle.tar.gz"
    destination = tmp_path / "bundle"
    destination.mkdir()
    (destination / "dag.py").write_text("existing")
    _build_archive(archive_path, {"dag.py": "replacement"})
    real_replace = os.replace

    def fail_replacement(source: Path, target: Path) -> None:
        if Path(source).name == "bundle" and Path(target) == destination:
            raise OSError("replacement failed")
        real_replace(source, target)

    with patch("airflow.providers.common.compat.dag_bundles.os.replace", side_effect=fail_replacement):
        with pytest.raises(OSError, match="replacement failed"):
            stage_bundle_from_archive(
                archive_version="archive-v2",
                destination=destination,
                download_archive=lambda target: shutil.copy(archive_path, target),
            )

    assert (destination / "dag.py").read_text() == "existing"
