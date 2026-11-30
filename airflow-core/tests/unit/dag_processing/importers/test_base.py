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
"""Tests for DagImporterRegistry changes: language-SDK importer registration and can_handle()."""

from __future__ import annotations

import hashlib
import json
import struct
import zipfile
from pathlib import Path

import pytest

from airflow.dag_processing.importers.base import (
    AbstractDagImporter,
    DagImporterRegistry,
    DagImportResult,
    get_importer_registry,
)
from airflow.dag_processing.importers.lang_sdk_importer import ExecutableBundleImporter, JavaJarImporter
from airflow.dag_processing.importers.python_importer import PythonDagImporter

from tests_common.test_utils.config import conf_vars

FLAG = ("dag_processor", "enable_lang_sdk_importers")


def make_bundle(path: Path) -> Path:
    binary, source = b"\x7fELF fake" * 64, b"package main\n"
    metadata = b'airflow_bundle_metadata_version: "1.0"\ndags:\n  d:\n    tasks: [a]\n'
    trailer = struct.pack(
        "<III 32s 12s 8s",
        len(source),
        len(metadata),
        1,
        hashlib.sha256(binary).digest(),
        bytes(12),
        b"AFBNDL01",
    )
    path.write_bytes(binary + source + metadata + trailer)
    return path


def make_jar(path: Path, with_metadata: bool) -> Path:
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("META-INF/MANIFEST.MF", "Main-Class: example.Main\n")
        if with_metadata:
            zf.writestr("META-INF/airflow-dags.json", json.dumps({"dags": {"d": {"tasks": ["a"]}}}))
    return path


@pytest.fixture(autouse=True)
def fresh_registry():
    """The registry is a singleton; reset it so each test sees its own config."""
    DagImporterRegistry.reset()
    yield
    DagImporterRegistry.reset()


@pytest.fixture
def lang_sdk_enabled():
    with conf_vars({FLAG: "True"}):
        yield


@pytest.fixture
def lang_sdk_disabled():
    with conf_vars({FLAG: "False"}):
        yield


@pytest.fixture
def dag_folder(tmp_path):
    (tmp_path / "python_dag.py").write_text("from airflow.sdk import DAG\nwith DAG('py_dag'): pass\n")
    make_bundle(tmp_path / "go_bundle")
    make_jar(tmp_path / "dags.jar", with_metadata=True)
    make_jar(tmp_path / "library.jar", with_metadata=False)
    (tmp_path / "README").write_text("not a dag")
    (tmp_path / "notes.txt").write_text("not a dag")
    return tmp_path


class TestDefaultRegistration:
    def test_lang_sdk_importers_off_by_default(self):
        with conf_vars({FLAG: None}):
            registry = get_importer_registry()

        assert set(registry.supported_extensions()) == {".py", ".zip"}
        assert registry.get_importer("go_bundle") is None
        assert registry.get_importer("dags.jar") is None

    def test_explicitly_disabled(self, lang_sdk_disabled):
        assert set(get_importer_registry().supported_extensions()) == {".py", ".zip"}

    @pytest.mark.parametrize("value", ["yes", "Ture", "enabled"])
    def test_invalid_value_keeps_importers_off(self, value, caplog):
        """A typo must not break parsing of Python Dags: log it and keep the feature off."""
        with conf_vars({FLAG: value}):
            registry = get_importer_registry()

        assert set(registry.supported_extensions()) == {".py", ".zip"}
        assert "enable_lang_sdk_importers" in caplog.text

    def test_python_importer_always_registered(self, lang_sdk_enabled):
        registry = get_importer_registry()
        assert isinstance(registry.get_importer("dag.py"), PythonDagImporter)
        assert isinstance(registry.get_importer("dags.zip"), PythonDagImporter)


class TestLangSdkRegistration:
    def test_registers_go_and_java_importers(self, lang_sdk_enabled):
        registry = get_importer_registry()

        assert set(registry.supported_extensions()) == {".py", ".zip", "", ".jar"}
        assert isinstance(registry.get_importer("go_bundle"), ExecutableBundleImporter)
        assert isinstance(registry.get_importer("dags.jar"), JavaJarImporter)

    def test_extension_matching_is_case_insensitive(self, lang_sdk_enabled):
        assert isinstance(get_importer_registry().get_importer("DAGS.JAR"), JavaJarImporter)

    def test_unrelated_extension_has_no_importer(self, lang_sdk_enabled):
        assert get_importer_registry().get_importer("notes.txt") is None

    def test_singleton(self, lang_sdk_enabled):
        assert get_importer_registry() is get_importer_registry()

    def test_reset_picks_up_config_change(self):
        with conf_vars({FLAG: "False"}):
            assert "" not in get_importer_registry().supported_extensions()

        DagImporterRegistry.reset()
        with conf_vars({FLAG: "True"}):
            assert "" in get_importer_registry().supported_extensions()


class TestCanHandle:
    def test_bundle_and_dag_jar(self, lang_sdk_enabled, dag_folder):
        registry = get_importer_registry()
        assert registry.can_handle(dag_folder / "go_bundle")
        assert registry.can_handle(dag_folder / "dags.jar")
        assert registry.can_handle(dag_folder / "python_dag.py")

    def test_extensionless_non_bundle_is_not_handled(self, lang_sdk_enabled, dag_folder):
        """README shares the "" extension with bundles but is not a bundle."""
        assert not get_importer_registry().can_handle(dag_folder / "README")

    def test_unknown_extension_is_not_handled(self, lang_sdk_enabled, dag_folder):
        assert not get_importer_registry().can_handle(dag_folder / "notes.txt")

    def test_custom_importer_can_handle_is_respected(self, dag_folder):
        class PickyImporter(AbstractDagImporter):
            @classmethod
            def supported_extensions(cls):
                return [".txt"]

            def can_handle(self, file_path):
                return Path(file_path).name.startswith("dag_")

            def import_file(self, file_path, **kwargs):
                return DagImportResult(file_path=str(file_path))

        registry = get_importer_registry()
        registry.register(PickyImporter())
        (dag_folder / "dag_1.txt").write_text("x")

        assert registry.can_handle(dag_folder / "dag_1.txt")
        assert not registry.can_handle(dag_folder / "notes.txt")


class TestListDagFiles:
    def test_lists_python_bundles_and_dag_jars(self, lang_sdk_enabled, dag_folder):
        found = sorted(Path(p).name for p in get_importer_registry().list_dag_files(dag_folder))
        assert found == ["dags.jar", "go_bundle", "python_dag.py"]

    def test_without_flag_only_python(self, lang_sdk_disabled, dag_folder):
        found = sorted(Path(p).name for p in get_importer_registry().list_dag_files(dag_folder))
        assert found == ["python_dag.py"]

    def test_respects_airflowignore(self, lang_sdk_enabled, dag_folder):
        (dag_folder / ".airflowignore").write_text("go_bundle\ndags.jar\n")
        found = sorted(Path(p).name for p in get_importer_registry().list_dag_files(dag_folder))
        assert found == ["python_dag.py"]

    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("go_bundle", True),
            ("dags.jar", True),
            ("python_dag.py", True),
            ("README", False),
            ("notes.txt", False),
        ],
    )
    def test_single_file_path(self, lang_sdk_enabled, dag_folder, name, expected):
        result = get_importer_registry().list_dag_files(dag_folder / name)
        assert result == ([str(dag_folder / name)] if expected else [])

    def test_missing_path(self, lang_sdk_enabled, tmp_path):
        assert get_importer_registry().list_dag_files(tmp_path / "does-not-exist") == []

    def test_no_duplicates(self, lang_sdk_enabled, dag_folder):
        found = get_importer_registry().list_dag_files(dag_folder)
        assert len(found) == len(set(found))
