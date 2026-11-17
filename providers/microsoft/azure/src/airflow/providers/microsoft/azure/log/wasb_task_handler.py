#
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
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING

import attrs
from azure.core.exceptions import HttpResponseError, ResourceExistsError, ResourceNotFoundError

from airflow.providers.common.compat.sdk import conf
from airflow.providers.microsoft.azure.version_compat import AIRFLOW_V_3_0_PLUS
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.logging_mixin import LoggingMixin

if TYPE_CHECKING:
    import logging

    from airflow.models.taskinstance import TaskInstance
    from airflow.sdk.types import RuntimeTaskInstanceProtocol as RuntimeTI
    from airflow.utils.log.file_task_handler import LogMessages, LogSourceInfo

MAX_APPEND_BLOCK_BYTES = 4 * 1024 * 1024  # 4 MiB Azure AppendBlob per-block limit
MAX_APPEND_BLOCKS = 50_000                # 50,000 blocks per AppendBlob limit
VALID_WRITE_MODES = frozenset({"block_blob", "append_blob"})
@attrs.define
class WasbRemoteLogIO(LoggingMixin):  # noqa: D101
    remote_base: str
    base_log_folder: Path = attrs.field(converter=Path)
    delete_local_copy: bool

    wasb_container: str
    write_mode: str = "block_blob"

    def __attrs_post_init__(self) -> None:
        if self.write_mode not in VALID_WRITE_MODES:
            raise ValueError(
                f"Invalid remote_wasb_log_write_mode {self.write_mode!r}; "
                f"must be one of {sorted(VALID_WRITE_MODES)}"
            )

    processors = ()

    @classmethod
    def from_config(cls) -> WasbRemoteLogIO:
        """Build the remote log IO from Airflow logging configuration."""
        remote_task_handler_kwargs = conf.getjson("logging", "remote_task_handler_kwargs", fallback={})
        if not isinstance(remote_task_handler_kwargs, dict):
            raise ValueError(
                "logging/remote_task_handler_kwargs must be a JSON object (a python dict), we got "
                f"{type(remote_task_handler_kwargs)}"
            )
        fth_params = frozenset(inspect.signature(FileTaskHandler.__init__).parameters) - {
            "self",
            "base_log_folder",
        }
        io_kwargs = {k: v for k, v in remote_task_handler_kwargs.items() if k not in fth_params}
        return cls(
            **{
                "base_log_folder": os.path.expanduser(conf.get_mandatory_value("logging", "base_log_folder")),
                "remote_base": conf.get_mandatory_value("logging", "remote_base_log_folder").removeprefix(
                    "wasb://"
                ),
                "delete_local_copy": conf.getboolean("logging", "delete_local_logs"),
                "wasb_container": conf.get_mandatory_value(
                    "azure_remote_logging", "remote_wasb_log_container", fallback="airflow-logs"
                ),
                "write_mode": conf.get(
                    "azure_remote_logging", "remote_wasb_log_write_mode", fallback="block_blob"
                ),
            }
            | io_kwargs,
        )

    def upload(self, path: str | os.PathLike, ti: RuntimeTI | None = None) -> None:
        """Upload the given log path to the remote storage."""
        path = Path(path)
        if path.is_absolute():
            local_loc = path
            remote_loc = os.path.join(self.remote_base, path.relative_to(self.base_log_folder))
        else:
            local_loc = self.base_log_folder.joinpath(path)
            remote_loc = os.path.join(self.remote_base, path)

        if local_loc.is_file():
            # read log and remove old logs to get just the latest additions
            log = local_loc.read_text()
            has_uploaded = self.write(log, remote_loc)
            if has_uploaded and self.delete_local_copy:
                shutil.rmtree(os.path.dirname(local_loc))

    @cached_property
    def hook(self):
        """Return WasbHook."""
        remote_conn_id = conf.get("logging", "REMOTE_LOG_CONN_ID")
        try:
            from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

            return WasbHook(remote_conn_id)
        except Exception:
            self.log.exception(
                "Could not create a WasbHook with connection id '%s'. "
                "Do you have apache-airflow[azure] installed? "
                "Does connection the connection exist, and is it "
                "configured properly?",
                remote_conn_id,
            )
            return None

    def read(self, relative_path, ti: RuntimeTI) -> tuple[LogSourceInfo, LogMessages | None]:
        messages = []
        logs = []
        # TODO: fix this - "relative path" i.e currently REMOTE_BASE_LOG_FOLDER should start with "wasb"
        # unlike others with shceme in URL itself to identify the correct handler.
        # This puts limitations on ways users can name the base_path.
        prefix = os.path.join(self.remote_base, relative_path)
        blob_names = []
        try:
            blob_names = self.hook.get_blobs_list(container_name=self.wasb_container, prefix=prefix)
        except HttpResponseError as e:
            messages.append(f"tried listing blobs with prefix={prefix} and container={self.wasb_container}")
            messages.append(f"could not list blobs {e}")
            self.log.exception("can't list blobs")

        if blob_names:
            uris = [f"https://{self.wasb_container}.blob.core.windows.net/{b}" for b in blob_names]
            if AIRFLOW_V_3_0_PLUS:
                messages = uris
            else:
                messages.extend(["Found remote logs:", *[f"  * {x}" for x in sorted(uris)]])
        else:
            return messages, None

        for name in sorted(blob_names):
            remote_log = ""
            try:
                remote_log = self.hook.read_file(self.wasb_container, name)
                if remote_log:
                    logs.append(remote_log)
            except Exception as e:
                messages.append(
                    f"Unable to read remote blob '{name}' in container '{self.wasb_container}'\n{e}"
                )
                self.log.exception("Could not read blob")
        return messages, logs

    def wasb_log_exists(self, remote_log_location: str) -> bool:
        """
        Check if remote_log_location exists in remote storage.

        :param remote_log_location: log's location in remote storage
        :return: True if location exists else False
        """
        try:
            return self.hook.check_for_blob(self.wasb_container, remote_log_location)

        except Exception as e:
            self.log.debug('Exception when trying to check remote location: "%s"', e)
        return False

    def wasb_read(self, remote_log_location: str, return_error: bool = False):
        """
        Return the log found at the remote_log_location. Returns '' if no logs are found or there is an error.

        :param remote_log_location: the log's location in remote storage
        :param return_error: if True, returns a string error message if an
            error occurs. Otherwise returns '' when an error occurs.
        """
        try:
            return self.hook.read_file(self.wasb_container, remote_log_location)
        except Exception:
            msg = f"Could not read logs from {remote_log_location}"
            self.log.exception(msg)
            # return error if needed
            if return_error:
                return msg
            return ""

    def write(self, log: str, remote_log_location: str, append: bool = True) -> bool:
        """
        Write the log to the remote_log_location. Fails silently if no hook was created.

        :param log: the log to write to the remote_log_location
        :param remote_log_location: the log's location in remote storage
        :param append: if False, any existing log file is overwritten. If True,
            the new log is appended to any existing logs.
        """
        if append and self.wasb_log_exists(remote_log_location):
            old_log = self.wasb_read(remote_log_location)
            log = f"{old_log}\n{log}" if old_log else log

        try:
            self.hook.load_string(log, self.wasb_container, remote_log_location, overwrite=True)
        except Exception:
            self.log.exception("Could not write logs to %s", remote_log_location)
            return False
        return self._write_block_blob(log, remote_log_location, append=append)
    
    def _write_block_blob(self, log: str, remote_log_location: str, append: bool = True) -> bool:
        if append and self.wasb_log_exists(remote_log_location):
            old_log = self.wasb_read(remote_log_location)
            if old_log:
                sep = "" if old_log.endswith("\n") else "\n"
                log = f"{old_log}{sep}{log}"

        try:
            self.hook.load_string(log, self.wasb_container, remote_log_location, overwrite=True)
        except Exception:
            self.log.exception("Could not write logs to %s", remote_log_location)
            return False
        return True

    def _write_append_blob(self, log: str, remote_log_location: str) -> bool:
        if not log:
            return True

        target_location = remote_log_location
        try:
            props = self.hook.get_blob_properties(self.wasb_container, target_location)
            if getattr(props, "blob_type", None) == "BlockBlob":
                return self._write_block_blob(log, target_location, append=True)
            current_offset = props.size or 0
            committed_blocks = getattr(props, "blob_committed_block_count", 0) or 0
        except ResourceNotFoundError:
            try:
                self.hook.create_append_blob(self.wasb_container, target_location)
                current_offset = 0
                committed_blocks = 0
            except ResourceExistsError:
                props = self.hook.get_blob_properties(self.wasb_container, target_location)
                if getattr(props, "blob_type", None) == "BlockBlob":
                    return self._write_block_blob(log, target_location, append=True)
                current_offset = props.size or 0
                committed_blocks = getattr(props, "blob_committed_block_count", 0) or 0


        payload = log.encode("utf-8")
        part_index = 0

        for start in range(0, len(payload), MAX_APPEND_BLOCK_BYTES):
            chunk = payload[start : start + MAX_APPEND_BLOCK_BYTES]
            while committed_blocks >= MAX_APPEND_BLOCKS:
                part_index += 1
                target_location = self._next_rollover_key(remote_log_location, part_index)
                try:
                    self.hook.create_append_blob(self.wasb_container, target_location)
                    current_offset = 0
                    committed_blocks = 0
                except ResourceExistsError:
                    props = self.hook.get_blob_properties(self.wasb_container, target_location)
                    current_offset = props.size or 0
                    committed_blocks = getattr(props, "blob_committed_block_count", 0) or 0

            current_offset = self._append_chunk_with_retry(target_location, chunk, current_offset)
            committed_blocks += 1

        return True

    def _append_chunk_with_retry(self, remote_log_location: str, chunk: bytes, expected_offset: int) -> int:
        for attempt in range(3):
            try:
                self.hook.append_block(
                    self.wasb_container,
                    remote_log_location,
                    data=chunk,
                    append_position=expected_offset,
                )
                return expected_offset + len(chunk)
            except HttpResponseError as err:
                if getattr(err, "status_code", None) != 412 or attempt == 2:
                    raise
                props = self.hook.get_blob_properties(self.wasb_container, remote_log_location)
                actual_size = props.size or 0
                if actual_size == expected_offset + len(chunk):
                    return actual_size
                expected_offset = actual_size
        return expected_offset + len(chunk)

    @staticmethod
    def _next_rollover_key(remote_log_location: str, part_index: int) -> str:
        if "." in remote_log_location:
            stem, ext = remote_log_location.rsplit(".", 1)
            return f"{stem}.part{part_index:05d}.{ext}"
        return f"{remote_log_location}.part{part_index:05d}"

    


class WasbTaskHandler(FileTaskHandler, LoggingMixin):
    """
    WasbTaskHandler is a python log handler that handles and reads task instance logs.

    It extends airflow FileTaskHandler and uploads to and reads from Wasb remote storage.
    """

    trigger_should_wrap = True

    def __init__(
        self,
        base_log_folder: str,
        wasb_log_folder: str,
        wasb_container: str,
        max_bytes: int = 0,
        backup_count: int = 0,
        delay: bool = False,
        **kwargs,
    ) -> None:
        # support log file size handling of FileTaskHandler
        super().__init__(
            base_log_folder=base_log_folder, max_bytes=max_bytes, backup_count=backup_count, delay=delay
        )
        self.handler: logging.FileHandler | None = None
        self.log_relative_path = ""
        self.closed = False
        self.upload_on_close = True
        self.io = WasbRemoteLogIO(
            base_log_folder=base_log_folder,
            remote_base=wasb_log_folder,
            wasb_container=wasb_container,
            delete_local_copy=kwargs.get(
                "delete_local_copy", conf.getboolean("logging", "delete_local_logs")
            ),
        )

    def set_context(self, ti: TaskInstance, *, identifier: str | None = None) -> None:
        super().set_context(ti, identifier=identifier)
        # Local location and remote location is needed to open and
        # upload local log file to Wasb remote storage.
        if TYPE_CHECKING:
            assert self.handler is not None

        self.ti = ti
        full_path = self.handler.baseFilename
        self.log_relative_path = Path(full_path).relative_to(self.local_base).as_posix()
        is_trigger_log_context = getattr(ti, "is_trigger_log_context", False)
        self.upload_on_close = is_trigger_log_context or not getattr(ti, "raw", None)

    def close(self) -> None:
        """Close and upload local log file to remote storage Wasb."""
        # When application exit, system shuts down all handlers by
        # calling close method. Here we check if logger is already
        # closed to prevent uploading the log to remote storage multiple
        # times when `logging.shutdown` is called.
        if self.closed:
            return

        super().close()

        if not self.upload_on_close:
            return

        if hasattr(self, "ti"):
            self.io.upload(self.log_relative_path, self.ti)

        # Mark closed so we don't double write if close is called twice
        self.closed = True

    def _read_remote_logs(self, ti, try_number, metadata=None) -> tuple[LogSourceInfo, LogMessages]:
        # Explicitly getting log relative path is necessary as the given
        # task instance might be different than task instance passed in
        # in set_context method.
        worker_log_rel_path = self._render_filename(ti, try_number)

        messages, logs = self.io.read(worker_log_rel_path, ti)

        if logs is None:
            logs = []
            if not AIRFLOW_V_3_0_PLUS:
                messages.append(f"No logs found in WASB; ti={ti}")

        return messages, logs
