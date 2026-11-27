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

import datetime
import hashlib
import json
import struct
import zipfile
from pathlib import Path

import pytest

from airflow.dag_processing.importers.lang_sdk_importer import (
    ExecutableBundleImporter,
    JavaJarImporter,
    LangSdkMetadataError,
    has_bundle_magic,
    read_executable_bundle,
)

from tests_common.test_utils.config import conf_vars

MANIFEST_HEAD = (
    'airflow_bundle_metadata_version: "1.0"\n'
    'sdk: {language: go, version: "0.1.0", supervisor_schema_version: "2026-06-16"}\n'
)


def make_bundle(
    path: Path, manifest: str, *, binary: bytes = b"\x7fELF fake" * 64, source: bytes = b"package main\n"
):
    """Write a bundle following task-sdk/docs/executable-bundle-spec.rst."""
    metadata = manifest.encode()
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


def make_jar(path: Path, dags: dict | None, entry: str = "META-INF/airflow-dags.json"):
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("META-INF/MANIFEST.MF", "Main-Class: example.Main\n")
        if dags is not None:
            zf.writestr(entry, json.dumps({"dags": dags}))
    return path


def import_file(importer, path: Path):
    return importer.import_file(path, bundle_path=path.parent, bundle_name="test-bundle")


class TestExecutableBundleReader:
    def test_reads_manifest_and_source(self, tmp_path):
        bundle = make_bundle(tmp_path / "b", MANIFEST_HEAD + "dags:\n  d:\n    tasks: [a]\n")
        manifest, source = read_executable_bundle(bundle)
        assert manifest["dags"] == {"d": {"tasks": ["a"]}}
        assert source == "package main\n"

    def test_magic_detection(self, tmp_path):
        bundle = make_bundle(tmp_path / "b", MANIFEST_HEAD + "dags:\n  d:\n    tasks: [a]\n")
        other = tmp_path / "README"
        other.write_text("not a bundle")
        assert has_bundle_magic(bundle)
        assert not has_bundle_magic(other)
        assert not has_bundle_magic(tmp_path / "missing")

    def test_rejects_modified_binary(self, tmp_path):
        bundle = make_bundle(tmp_path / "b", MANIFEST_HEAD + "dags:\n  d:\n    tasks: [a]\n")
        data = bytearray(bundle.read_bytes())
        data[3] ^= 0xFF
        bundle.write_bytes(bytes(data))
        with pytest.raises(LangSdkMetadataError, match="sha256"):
            read_executable_bundle(bundle)

    def test_rejects_unknown_footer_version(self, tmp_path):
        bundle = make_bundle(tmp_path / "b", MANIFEST_HEAD + "dags:\n  d:\n    tasks: [a]\n")
        data = bytearray(bundle.read_bytes())
        struct.pack_into("<I", data, len(data) - 64 + 8, 99)
        bundle.write_bytes(bytes(data))
        with pytest.raises(LangSdkMetadataError, match="footer version"):
            read_executable_bundle(bundle)


class TestExecutableBundleImporter:
    def test_current_go_manifest_tasks_only(self, tmp_path):
        """The manifest Go writes today (task names only) already produces a Dag."""
        bundle = make_bundle(
            tmp_path / "example_dags",
            MANIFEST_HEAD + "dags:\n  simple_dag:\n    tasks: [extract, transform, load]\n",
        )
        result = import_file(ExecutableBundleImporter(), bundle)

        assert result.success, result.errors
        (dag,) = result.dags
        assert dag.dag_id == "simple_dag"
        assert sorted(dag.task_ids) == ["extract", "load", "transform"]
        assert all(task.queue == "golang" for task in dag.tasks)
        assert all(task.upstream_task_ids == set() for task in dag.tasks)
        assert dag.fileloc == str(bundle)
        assert dag.relative_fileloc == "example_dags"

    def test_dependencies_schedule_and_options(self, tmp_path):
        bundle = make_bundle(
            tmp_path / "etl",
            MANIFEST_HEAD + "dags:\n  etl:\n    tasks: [extract, transform, load]\n"
            "    dependencies: {transform: [extract], load: [transform]}\n"
            '    schedule: "@daily"\n'
            "    tags: [go]\n"
            "    task_options: {load: {retries: 1, retry_delay_seconds: 5, pool: io}}\n",
        )
        (dag,) = import_file(ExecutableBundleImporter(), bundle).dags

        assert dag.get_task("transform").upstream_task_ids == {"extract"}
        assert dag.get_task("load").upstream_task_ids == {"transform"}
        load = dag.get_task("load")
        assert load.retries == 1
        assert load.retry_delay == datetime.timedelta(seconds=5)
        assert load.pool == "io"
        assert dag.tags == {"go"}

    def test_task_ids_that_are_not_python_identifiers(self, tmp_path):
        bundle = make_bundle(
            tmp_path / "b",
            MANIFEST_HEAD + "dags:\n  d:\n    tasks: [extract-data, load.data, class, ok_task]\n"
            "    dependencies: {load.data: [extract-data], class: [load.data], ok_task: [class]}\n",
        )
        result = import_file(ExecutableBundleImporter(), bundle)

        assert result.success, result.errors
        (dag,) = result.dags
        assert sorted(dag.task_ids) == ["class", "extract-data", "load.data", "ok_task"]
        assert all(type(task).__name__ == "_StubOperator" for task in dag.tasks)
        assert all(task.queue == "golang" for task in dag.tasks)
        assert dag.get_task("load.data").upstream_task_ids == {"extract-data"}
        assert dag.get_task("class").upstream_task_ids == {"load.data"}
        assert dag.get_task("ok_task").upstream_task_ids == {"class"}
        dag.validate()

    def test_tasks_are_stubs(self, tmp_path):
        bundle = make_bundle(tmp_path / "b", MANIFEST_HEAD + "dags:\n  d:\n    tasks: [a]\n")
        (dag,) = import_file(ExecutableBundleImporter(), bundle).dags
        assert type(dag.get_task("a")).__name__ == "_StubOperator"

    def test_multiple_dags_in_one_bundle(self, tmp_path):
        bundle = make_bundle(
            tmp_path / "b", MANIFEST_HEAD + "dags:\n  one:\n    tasks: [a]\n  two:\n    tasks: [b]\n"
        )
        result = import_file(ExecutableBundleImporter(), bundle)
        assert sorted(d.dag_id for d in result.dags) == ["one", "two"]

    def test_non_bundle_is_skipped(self, tmp_path):
        readme = tmp_path / "README"
        readme.write_text("hello")
        result = import_file(ExecutableBundleImporter(), readme)
        assert result.dags == []
        assert result.skipped_files == [str(readme)]

    def test_corrupt_bundle_reports_error(self, tmp_path):
        bundle = make_bundle(tmp_path / "b", MANIFEST_HEAD + "dags:\n  d:\n    tasks: [a]\n")
        data = bytearray(bundle.read_bytes())
        data[0] ^= 0xFF
        bundle.write_bytes(bytes(data))
        result = import_file(ExecutableBundleImporter(), bundle)
        assert not result.success
        assert "sha256" in result.errors[0].message

    @pytest.mark.parametrize(
        ("dag_yaml", "message"),
        [
            ("    tasks: []\n", "non-empty list"),
            ("    tasks: [a, a]\n", "duplicate task ids"),
            ("    tasks: [a]\n    dependencies: {a: [zzz]}\n", "unknown tasks"),
            ("    tasks: [a]\n    task_options: {a: {bogus: 1}}\n", "unsupported option"),
            ("    tasks: [a]\n    task_groups: {g: [a]}\n", "unsupported key"),
            ("    tasks: [a]\n    schedul: '@daily'\n", "unsupported key"),
        ],
    )
    def test_invalid_metadata_reports_error(self, tmp_path, dag_yaml, message):
        bundle = make_bundle(tmp_path / "b", MANIFEST_HEAD + "dags:\n  bad:\n" + dag_yaml)
        result = import_file(ExecutableBundleImporter(), bundle)
        assert result.dags == []
        assert message in result.errors[0].message

    def test_one_bad_dag_does_not_hide_the_others(self, tmp_path):
        bundle = make_bundle(
            tmp_path / "b",
            MANIFEST_HEAD
            + "dags:\n  good:\n    tasks: [a]\n  bad:\n    tasks: [a]\n    dependencies: {a: [zzz]}\n",
        )
        result = import_file(ExecutableBundleImporter(), bundle)
        assert [d.dag_id for d in result.dags] == ["good"]
        assert "bad:" in result.errors[0].message

    def test_cycle_is_detected(self, tmp_path):
        bundle = make_bundle(
            tmp_path / "b",
            MANIFEST_HEAD + "dags:\n  cyc:\n    tasks: [a, b]\n    dependencies: {a: [b], b: [a]}\n",
        )
        (dag,) = import_file(ExecutableBundleImporter(), bundle).dags
        with pytest.raises(Exception, match="(?i)cycle"):
            dag.check_cycle()

    def test_fan_out_fan_in(self, tmp_path):
        bundle = make_bundle(
            tmp_path / "b",
            MANIFEST_HEAD + "dags:\n  d:\n    tasks: [extract, a, b, c, merge]\n"
            "    dependencies: {a: [extract], b: [extract], c: [extract], merge: [a, b, c]}\n",
        )
        (dag,) = import_file(ExecutableBundleImporter(), bundle).dags
        assert dag.get_task("extract").downstream_task_ids == {"a", "b", "c"}
        assert dag.get_task("merge").upstream_task_ids == {"a", "b", "c"}
        assert [t.task_id for t in dag.roots] == ["extract"]
        assert [t.task_id for t in dag.leaves] == ["merge"]

    def test_trigger_rule_and_timeouts(self, tmp_path):
        bundle = make_bundle(
            tmp_path / "b",
            MANIFEST_HEAD + "dags:\n  d:\n    tasks: [a, cleanup]\n    dependencies: {cleanup: [a]}\n"
            "    task_options: {cleanup: {trigger_rule: all_done, execution_timeout_seconds: 60}}\n",
        )
        cleanup = import_file(ExecutableBundleImporter(), bundle).dags[0].get_task("cleanup")
        assert cleanup.trigger_rule == "all_done"
        assert cleanup.execution_timeout == datetime.timedelta(seconds=60)

    def test_invalid_trigger_rule_reports_error(self, tmp_path):
        bundle = make_bundle(
            tmp_path / "b",
            MANIFEST_HEAD + "dags:\n  d:\n    tasks: [a]\n    task_options: {a: {trigger_rule: x}}\n",
        )
        result = import_file(ExecutableBundleImporter(), bundle)
        assert result.dags == []
        assert "trigger_rule" in result.errors[0].message

    def test_large_dag(self, tmp_path):
        n = 200
        tasks = ", ".join(f"t{i}" for i in range(n))
        deps = ", ".join(f"t{i}: [t{i - 1}]" for i in range(1, n))
        bundle = make_bundle(
            tmp_path / "b",
            MANIFEST_HEAD + f"dags:\n  d:\n    tasks: [{tasks}]\n    dependencies: {{{deps}}}\n",
        )
        (dag,) = import_file(ExecutableBundleImporter(), bundle).dags
        assert len(dag.tasks) == n
        dag.check_cycle()

    def test_list_dag_files_finds_only_bundles(self, tmp_path):
        make_bundle(tmp_path / "bundle_a", MANIFEST_HEAD + "dags:\n  d:\n    tasks: [a]\n")
        (tmp_path / "README").write_text("hello")
        (tmp_path / "dag.py").write_text("# python")
        found = [Path(p).name for p in ExecutableBundleImporter().list_dag_files(tmp_path)]
        assert found == ["bundle_a"]


class TestJavaJarImporter:
    def test_jar_with_metadata(self, tmp_path):
        jar = make_jar(
            tmp_path / "dags.jar",
            {
                "java_native": {
                    "tasks": ["extract", {"task_id": "transform", "upstream": ["extract"]}, "load"],
                    "dependencies": {"load": ["transform"]},
                    "task_options": {"load": {"retries": 2}},
                }
            },
        )
        result = import_file(JavaJarImporter(), jar)

        assert result.success, result.errors
        (dag,) = result.dags
        assert dag.dag_id == "java_native"
        assert dag.get_task("transform").upstream_task_ids == {"extract"}
        assert dag.get_task("load").upstream_task_ids == {"transform"}
        assert dag.get_task("load").retries == 2
        assert all(task.queue == "java" for task in dag.tasks)

    def test_yaml_metadata_entry(self, tmp_path):
        jar = tmp_path / "dags.jar"
        with zipfile.ZipFile(jar, "w") as zf:
            zf.writestr("META-INF/airflow-dags.yaml", "dags:\n  y:\n    tasks: [a]\n")
        assert [d.dag_id for d in import_file(JavaJarImporter(), jar).dags] == ["y"]

    def test_jar_without_metadata_is_skipped(self, tmp_path):
        jar = make_jar(tmp_path / "library.jar", None)
        result = import_file(JavaJarImporter(), jar)
        assert result.dags == []
        assert result.skipped_files == [str(jar)]

    def test_broken_jar_reports_error(self, tmp_path):
        jar = tmp_path / "broken.jar"
        jar.write_bytes(b"not a zip")
        result = import_file(JavaJarImporter(), jar)
        assert not result.success

    def test_list_dag_files_finds_only_dag_jars(self, tmp_path):
        make_jar(tmp_path / "dags.jar", {"d": {"tasks": ["a"]}})
        make_jar(tmp_path / "library.jar", None)
        found = [Path(p).name for p in JavaJarImporter().list_dag_files(tmp_path)]
        assert found == ["dags.jar"]


def extract(): ...


def transform(): ...


def load(): ...


class TestSerialization:
    def test_matches_hand_written_stub_dag(self, tmp_path):
        """A native Dag serializes exactly like the equivalent hand-written @task.stub Dag."""
        from airflow.sdk import DAG, task
        from airflow.serialization.serialized_objects import DagSerialization

        bundle = make_bundle(
            tmp_path / "etl",
            MANIFEST_HEAD + "dags:\n  etl:\n    tasks: [extract, transform, load]\n"
            "    dependencies: {transform: [extract], load: [transform]}\n"
            '    schedule: "@daily"\n'
            "    task_options: {load: {retries: 1, retry_delay_seconds: 5}}\n",
        )
        (native,) = import_file(ExecutableBundleImporter(), bundle).dags

        with DAG(dag_id="etl", schedule="@daily") as stub_dag:
            e = task.stub(queue="golang")(extract)()
            t = task.stub(queue="golang")(transform)()
            ld = task.stub(queue="golang", retries=1, retry_delay=datetime.timedelta(seconds=5))(load)()
            e >> t >> ld

        def tasks(dag):
            serialized = DagSerialization.to_dict(dag)["dag"]["tasks"]
            return {t.get("__var", t)["task_id"]: t.get("__var", t) for t in serialized}

        assert tasks(native) == tasks(stub_dag)


class TestRegistry:
    def test_registered_only_when_enabled(self):
        from airflow.dag_processing.importers.base import DagImporterRegistry, get_importer_registry

        flag = ("dag_processor", "enable_lang_sdk_importers")
        try:
            DagImporterRegistry.reset()
            with conf_vars({flag: "False"}):
                assert "" not in get_importer_registry().supported_extensions()

            DagImporterRegistry.reset()
            with conf_vars({flag: "True"}):
                registry = get_importer_registry()
                assert {"", ".jar"} <= set(registry.supported_extensions())
                assert isinstance(registry.get_importer("bundle"), ExecutableBundleImporter)
                assert isinstance(registry.get_importer("dags.jar"), JavaJarImporter)
        finally:
            DagImporterRegistry.reset()
