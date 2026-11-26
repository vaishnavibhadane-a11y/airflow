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
"""
Load Dags defined natively in a language SDK (Go, Java) without a Python stub file.

These importers:

1. read the Dag structure from **build-time metadata embedded in the bundle**
   (nothing is executed at parse time):

   * Go / native executables: the ``airflow-metadata.yaml`` manifest inside the
     AFBNDL01 footer (see task-sdk/docs/executable-bundle-spec.rst);
   * Java: a ``META-INF/airflow-dags.json`` (or ``.yaml``) entry inside the JAR;

2. build ordinary Airflow Dags made of ``@task.stub`` tasks, exactly what the
   hand-written Python stub files produce today.

Because real Dag objects come out, validation, cycle checks, cluster policies,
serialization, scheduling and callbacks all work unchanged.

Metadata format (the existing Go manifest is already valid; new keys are optional)::

    dags:
      simple_dag:
        tasks: [extract, transform, load]   # existing field
        dependencies:                        # optional: task -> list of upstream tasks
          transform: [extract]
          load: [transform]
        schedule: "@daily"                   # optional (cron, preset, or null)
        description: "..."                   # optional
        tags: [go]                           # optional
        task_options:                        # optional, per task
          load: {retries: 1, retry_delay_seconds: 5}

The importers are registered by ``DagImporterRegistry`` when
``[dag_processor] enable_lang_sdk_importers = True``.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import keyword
import linecache
import logging
import os
import struct
import zipfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import yaml

from airflow._shared.module_loading.file_discovery import find_path_from_directory
from airflow.configuration import conf
from airflow.dag_processing.importers.base import (
    AbstractDagImporter,
    DagImportError,
    DagImportResult,
)

log = logging.getLogger(__name__)

# --- Executable bundle footer (task-sdk/docs/executable-bundle-spec.rst) -----------------
FOOTER_SIZE = 64
FOOTER_MAGIC = b"AFBNDL01"
FOOTER_VERSION = 1

# --- Java metadata entries inside the JAR -------------------------------------------------
JAVA_METADATA_ENTRIES = ("META-INF/airflow-dags.json", "META-INF/airflow-dags.yaml")

# Task options accepted in metadata -> converter to the @task.stub / BaseOperator argument.
_TASK_OPTIONS: dict[str, tuple[str, Any]] = {
    "retries": ("retries", int),
    "retry_delay_seconds": ("retry_delay", lambda v: datetime.timedelta(seconds=float(v))),
    "execution_timeout_seconds": ("execution_timeout", lambda v: datetime.timedelta(seconds=float(v))),
    "pool": ("pool", str),
    "pool_slots": ("pool_slots", int),
    "priority_weight": ("priority_weight", int),
    "trigger_rule": ("trigger_rule", str),
    "owner": ("owner", str),
    "doc_md": ("doc_md", str),
    "queue": ("queue", str),
}
_DAG_OPTIONS = ("description", "tags", "catchup", "max_active_runs", "max_active_tasks", "doc_md")


class LangSdkMetadataError(ValueError):
    """Raised when bundle metadata is missing or malformed."""


# =========================================================================================
# Reading metadata
# =========================================================================================


def has_bundle_magic(path: str | os.PathLike[str]) -> bool:
    """Cheap check: does the file end with the AFBNDL01 magic?"""
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            if f.tell() < FOOTER_SIZE:
                return False
            f.seek(-len(FOOTER_MAGIC), os.SEEK_END)
            return f.read(len(FOOTER_MAGIC)) == FOOTER_MAGIC
    except OSError:
        return False


def read_executable_bundle(path: str | os.PathLike[str]) -> tuple[dict[str, Any], str]:
    """
    Read (manifest, source) from an executable bundle, following the spec's reader algorithm.

    Raises LangSdkMetadataError on any integrity problem.
    """
    with open(path, "rb") as f:
        f.seek(0, os.SEEK_END)
        file_size = f.tell()
        if file_size < FOOTER_SIZE:
            raise LangSdkMetadataError("file too small to be a bundle")
        f.seek(file_size - FOOTER_SIZE)
        trailer = f.read(FOOTER_SIZE)
        if trailer[56:64] != FOOTER_MAGIC:
            raise LangSdkMetadataError("not a bundle (magic mismatch)")
        source_len, metadata_len, footer_ver = struct.unpack_from("<III", trailer, 0)
        if footer_ver != FOOTER_VERSION:
            raise LangSdkMetadataError(f"unknown footer version {footer_ver}")
        expected_sha = trailer[12:44]

        metadata_start = file_size - FOOTER_SIZE - metadata_len
        source_start = metadata_start - source_len
        if source_start <= 0:
            raise LangSdkMetadataError("invalid footer lengths (empty or negative binary region)")

        # Integrity: SHA-256 over the binary region [0, source_start).
        digest = hashlib.sha256()
        f.seek(0)
        remaining = source_start
        while remaining:
            chunk = f.read(min(1024 * 1024, remaining))
            if not chunk:
                raise LangSdkMetadataError("unexpected end of file while hashing")
            digest.update(chunk)
            remaining -= len(chunk)
        if digest.digest() != expected_sha:
            raise LangSdkMetadataError("binary_sha256 mismatch (bundle corrupted or modified)")

        f.seek(source_start)
        source = f.read(source_len).decode("utf-8", errors="replace")
        f.seek(metadata_start)
        manifest_text = f.read(metadata_len).decode("utf-8")

    manifest = yaml.safe_load(manifest_text) or {}
    if not isinstance(manifest, dict):
        raise LangSdkMetadataError("manifest is not a mapping")
    return manifest, source


def read_java_metadata(path: str | os.PathLike[str]) -> dict[str, Any] | None:
    """Return the Dag metadata embedded in a JAR, or None if the JAR has none."""
    try:
        with zipfile.ZipFile(path) as zf:
            names = set(zf.namelist())
            for entry in JAVA_METADATA_ENTRIES:
                if entry in names:
                    text = zf.read(entry).decode("utf-8")
                    data = json.loads(text) if entry.endswith(".json") else yaml.safe_load(text)
                    if not isinstance(data, dict):
                        raise LangSdkMetadataError(f"{entry} is not a mapping")
                    return data
    except zipfile.BadZipFile as e:
        raise LangSdkMetadataError(f"cannot read JAR: {e}") from e
    return None


# =========================================================================================
# Building Dags
# =========================================================================================

_STUB_CALLABLES: dict[str, Any] = {}


def _stub_callable(task_id: str):
    """
    Placeholder callable for ``@task.stub``, named after the task.

    Naming it after the task makes the serialized Dag identical to a hand-written
    stub file (``def extract(): ...``), including ``python_callable_name``.
    ``@task.stub`` reads the callable's source to check the body is empty, so the
    source is registered with linecache (same technique as the upstream YAML importer).
    """
    name = task_id if task_id.isidentifier() and not keyword.iskeyword(task_id) else "_stub"
    if (cached := _STUB_CALLABLES.get(name)) is not None:
        return cached
    source = f"def {name}():\n    ...\n"
    filename = f"<lang-sdk stub {name}>"
    linecache.cache[filename] = (len(source), None, source.splitlines(True), filename)
    namespace: dict[str, Any] = {}
    exec(compile(source, filename, "exec"), namespace)
    _STUB_CALLABLES[name] = stub = namespace[name]
    return stub


def _task_entries(dag_id: str, spec: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    """Normalise ``tasks`` (list of ids, or list of {task_id: ..., ...}) to [(task_id, options)]."""
    raw_tasks = spec.get("tasks")
    if not isinstance(raw_tasks, list) or not raw_tasks:
        raise LangSdkMetadataError(f"Dag {dag_id!r}: 'tasks' must be a non-empty list")
    task_options = spec.get("task_options") or {}
    entries: list[tuple[str, dict[str, Any]]] = []
    for raw in raw_tasks:
        if isinstance(raw, str):
            task_id, options = raw, {}
        elif isinstance(raw, dict) and isinstance(raw.get("task_id"), str):
            task_id, options = raw["task_id"], {k: v for k, v in raw.items() if k != "task_id"}
        else:
            raise LangSdkMetadataError(f"Dag {dag_id!r}: invalid task entry {raw!r}")
        merged = {**(task_options.get(task_id) or {}), **options}
        entries.append((task_id, merged))
    ids = [t for t, _ in entries]
    if len(ids) != len(set(ids)):
        raise LangSdkMetadataError(f"Dag {dag_id!r}: duplicate task ids in {ids}")
    return entries


def _upstreams(
    dag_id: str, spec: dict[str, Any], entries: list[tuple[str, dict[str, Any]]]
) -> dict[str, list[str]]:
    """Collect task -> upstream ids from ``dependencies`` and per-task ``upstream``/``downstream``."""
    known = {t for t, _ in entries}
    upstream: dict[str, set[str]] = {t: set() for t in known}

    deps = spec.get("dependencies") or {}
    if not isinstance(deps, dict):
        raise LangSdkMetadataError(f"Dag {dag_id!r}: 'dependencies' must map task -> [upstream tasks]")
    for task_id, ups in deps.items():
        upstream.setdefault(task_id, set()).update(ups or [])
    for task_id, options in entries:
        upstream[task_id].update(options.pop("upstream", None) or [])
        for down in options.pop("downstream", None) or []:
            upstream.setdefault(down, set()).add(task_id)

    for task_id, ups in upstream.items():
        unknown = ({task_id} | ups) - known
        if unknown:
            raise LangSdkMetadataError(
                f"Dag {dag_id!r}: dependencies reference unknown tasks {sorted(unknown)}"
            )
    return {t: sorted(u) for t, u in upstream.items()}


def _stub_kwargs(dag_id: str, task_id: str, options: dict[str, Any], default_queue: str) -> dict[str, Any]:
    kwargs: dict[str, Any] = {"queue": default_queue}
    for key, value in options.items():
        if key not in _TASK_OPTIONS:
            raise LangSdkMetadataError(
                f"Dag {dag_id!r}, task {task_id!r}: unsupported option {key!r} "
                f"(supported: {sorted(_TASK_OPTIONS)})"
            )
        arg, convert = _TASK_OPTIONS[key]
        kwargs[arg] = convert(value)
    return kwargs


def build_dag(
    dag_id: str,
    spec: dict[str, Any] | None,
    *,
    fileloc: str,
    relative_fileloc: str,
    bundle_name: str | None,
    default_queue: str,
):
    """Build an Airflow Dag of ``@task.stub`` tasks from one entry of the metadata ``dags`` mapping."""
    from airflow.sdk import DAG, task

    spec = spec or {}
    if not isinstance(spec, dict):
        raise LangSdkMetadataError(f"Dag {dag_id!r}: entry must be a mapping")
    entries = _task_entries(dag_id, spec)
    upstream = _upstreams(dag_id, spec, entries)

    dag_kwargs: dict[str, Any] = {"dag_id": dag_id, "schedule": spec.get("schedule")}
    dag_kwargs.update({k: spec[k] for k in _DAG_OPTIONS if k in spec})
    if "start_date" in spec:
        start = datetime.datetime.fromisoformat(str(spec["start_date"]))
        dag_kwargs["start_date"] = start if start.tzinfo else start.replace(tzinfo=datetime.timezone.utc)

    with DAG(**dag_kwargs) as dag:
        operators = {}
        for task_id, options in entries:
            kwargs = _stub_kwargs(dag_id, task_id, options, default_queue)
            decorated = task.stub(task_id=task_id, **kwargs)(_stub_callable(task_id))
            operators[task_id] = decorated().operator
        for task_id, ups in upstream.items():
            for up in ups:
                operators[up] >> operators[task_id]

    # Point the Dag at the bundle file, not at this module.
    dag.fileloc = fileloc
    for attr, value in (("relative_fileloc", relative_fileloc), ("bundle_name", bundle_name)):
        if value is not None:
            try:
                setattr(dag, attr, value)
            except AttributeError:
                log.debug("Dag object has no settable %s; skipping", attr)
    return dag


# =========================================================================================
# Importers
# =========================================================================================


def _iter_files(directory: str | os.PathLike[str]) -> Iterator[str]:
    ignore_file_syntax = conf.get_mandatory_value("core", "DAG_IGNORE_FILE_SYNTAX", fallback="glob")
    for file_path in find_path_from_directory(directory, ".airflowignore", ignore_file_syntax):
        if Path(file_path).is_file():
            yield file_path


class _LangSdkImporter(AbstractDagImporter):
    language = ""
    queue_option = ""
    default_queue = ""

    def _read_dags_mapping(self, path: Path) -> dict[str, Any] | None:
        """Return the ``dags`` mapping from the bundle, or None if the file is not a bundle."""
        raise NotImplementedError

    def import_file(
        self,
        file_path: str | Path,
        *,
        bundle_path: Path | None = None,
        bundle_name: str | None = None,
        safe_mode: bool = True,
    ) -> DagImportResult:
        path = Path(file_path)
        relative = self.get_relative_path(path, bundle_path)
        try:
            dags_mapping = self._read_dags_mapping(path)
        except Exception as e:
            return DagImportResult(
                file_path=relative,
                errors=[
                    DagImportError(file_path=relative, message=str(e), error_type=f"{self.language}_bundle")
                ],
            )
        if dags_mapping is None:
            return DagImportResult(file_path=relative, skipped_files=[str(path)])

        queue = conf.get("dag_processor", self.queue_option, fallback=self.default_queue)
        dags, problems = [], []
        for dag_id, spec in dags_mapping.items():
            try:
                dags.append(
                    build_dag(
                        str(dag_id),
                        spec,
                        fileloc=str(path),
                        relative_fileloc=relative,
                        bundle_name=bundle_name,
                        default_queue=queue,
                    )
                )
            except LangSdkMetadataError as e:
                log.warning("Invalid metadata for Dag %s in %s: %s", dag_id, path, e)
                problems.append(f"{dag_id}: {e}")
            except Exception as e:
                log.exception("Cannot build Dag %s from %s", dag_id, path)
                problems.append(f"{dag_id}: {type(e).__name__}: {e}")

        errors = []
        if problems:
            # DagBag keys import errors by file, so combine them into one message.
            errors.append(
                DagImportError(
                    file_path=relative, message="\n".join(problems), error_type=f"{self.language}_bundle"
                )
            )
        return DagImportResult(file_path=relative, dags=dags, errors=errors)


class ExecutableBundleImporter(_LangSdkImporter):
    """
    Go (and any native SDK following the executable bundle spec).

    Bundles have no extension on Linux/macOS, so this importer registers the empty
    extension ``""`` and then checks the AFBNDL01 magic; other extensionless files
    (README, LICENSE, ...) are skipped.
    """

    language = "executable"
    queue_option = "executable_dag_queue"
    default_queue = "golang"

    @classmethod
    def supported_extensions(cls) -> list[str]:
        return [""]

    def can_handle(self, file_path: str | Path) -> bool:
        return Path(file_path).suffix == "" and has_bundle_magic(file_path)

    def list_dag_files(self, directory: str | os.PathLike[str], safe_mode: bool = True) -> Iterator[str]:
        for file_path in _iter_files(directory):
            if self.can_handle(file_path):
                yield file_path

    def _read_dags_mapping(self, path: Path) -> dict[str, Any] | None:
        if not has_bundle_magic(path):
            return None
        manifest, _source = read_executable_bundle(path)
        dags = manifest.get("dags")
        if not isinstance(dags, dict) or not dags:
            raise LangSdkMetadataError("bundle manifest has no 'dags' mapping")
        return dags


class JavaJarImporter(_LangSdkImporter):
    """Java/JVM: JARs that embed META-INF/airflow-dags.json (or .yaml). Other JARs are skipped."""

    language = "java"
    queue_option = "java_dag_queue"
    default_queue = "java"

    @classmethod
    def supported_extensions(cls) -> list[str]:
        return [".jar"]

    def list_dag_files(self, directory: str | os.PathLike[str], safe_mode: bool = True) -> Iterator[str]:
        for file_path in _iter_files(directory):
            if not file_path.lower().endswith(".jar"):
                continue
            try:
                with zipfile.ZipFile(file_path) as zf:
                    names = set(zf.namelist())
            except (OSError, zipfile.BadZipFile):
                continue
            if any(entry in names for entry in JAVA_METADATA_ENTRIES):
                yield file_path

    def _read_dags_mapping(self, path: Path) -> dict[str, Any] | None:
        data = read_java_metadata(path)
        if data is None:
            return None
        dags = data.get("dags")
        if not isinstance(dags, dict) or not dags:
            raise LangSdkMetadataError(f"{path.name}: airflow-dags metadata has no 'dags' mapping")
        return dags