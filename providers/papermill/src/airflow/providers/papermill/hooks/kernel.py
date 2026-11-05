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

import typing
import json
from dataclasses import dataclass
from typing import cast
from urllib.parse import urlsplit, urlunsplit

from jupyter_client import AsyncKernelManager, KernelConnectionInfo
from papermill.clientwrap import PapermillNotebookClient
from papermill.engines import NBClientEngine
from papermill.utils import merge_kwargs, remove_args
from traitlets import Unicode

from airflow.providers.common.compat.sdk import BaseHook

JUPYTER_KERNEL_SHELL_PORT = 60316
JUPYTER_KERNEL_IOPUB_PORT = 60317
JUPYTER_KERNEL_STDIN_PORT = 60318
JUPYTER_KERNEL_CONTROL_PORT = 60319
JUPYTER_KERNEL_HB_PORT = 60320
REMOTE_KERNEL_ENGINE = "remote_kernel_engine"

REMOTE_GATEWAY_KERNEL_ENGINE = "remote_gateway_kernel_engine"

@dataclass
class GatewayKernelConnection:
    """Configuration for a Jupyter server or kernel gateway connection."""

    url: str
    token: str | None = None
    auth_scheme: str = "token"
    auth_header_key: str = "Authorization"
    verify_ssl: bool = True
    ca_certs: str | None = None
    client_cert: str | None = None
    client_key: str | None = None
    request_timeout: float | None = None
    connect_timeout: float | None = None
    kernel_id: str | None = None
    headers: dict | None = None
    kernels_endpoint: str = "/api/kernels"


class KernelConnection:
    """Class to represent kernel connection object."""

    ip: str
    shell_port: int
    iopub_port: int
    stdin_port: int
    control_port: int
    hb_port: int
    session_key: str


def _coerce_bool(value, *, name: str, default: bool | None = None) -> bool:
    """Convert a connection setting to a Boolean without treating 'false' as True."""
    if value is None:
        if default is not None:
            return default
        raise ValueError(f"Value for {name} cannot be None")

    if isinstance(value, bool):
        return value

    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"true", "1", "yes", "on", "t", "y", "enable", "enabled"}:
            return True
        if normalized in {"false", "0", "no", "off", "f", "n", "disable", "disabled"}:
            return False

    if isinstance(value, (int, float)) and value in {0, 1, 0.0, 1.0}:
        return bool(value)

    raise ValueError(f"Invalid Boolean value for {name}: {value!r}")

def _coerce_float(value, *, name: str) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        raise ValueError(f"Invalid number for {name}: {value!r}") from None

def _coerce_headers(value) -> dict[str, str] | None:
    if value is None or value == "":
        return None
    if isinstance(value, str):
        value = json.loads(value)
    if not isinstance(value, dict):
        raise ValueError(f"'headers' must be a JSON object, got {type(value).__name__}")
    return {str(k): str(v) for k, v in value.items()}


class KernelHook(BaseHook):
    """
    The KernelHook can be used to interact with remote jupyter kernel.

    Takes kernel host/ip from connection and refers to jupyter kernel ports and session_key
     from ``extra`` field.

    :param kernel_conn_id: connection that has kernel host/ip
    """

    conn_name_attr = "kernel_conn_id"
    default_conn_name = "jupyter_kernel_default"
    conn_type = "jupyter_kernel"
    hook_name = "Jupyter Kernel"

    def __init__(self, kernel_conn_id: str = default_conn_name, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.kernel_conn = self.get_connection(kernel_conn_id)

        extra = self.kernel_conn.extra_dejson
        host = self.kernel_conn.host or ""
        if "use_gateway" in extra:
            self.use_gateway = _coerce_bool(extra["use_gateway"], name="use_gateway")
        else:
            self.use_gateway = host.lower().startswith(("http://", "https://"))

        if self.use_gateway:
            register_remote_gateway_kernel_engine()
        else:
            register_remote_kernel_engine()

    def get_conn(self) -> KernelConnection | GatewayKernelConnection:
        if self.use_gateway:
            return self._get_gateway_conn()

        kernel_connection = KernelConnection()
        kernel_connection.ip = cast("str", self.kernel_conn.host)
        kernel_connection.shell_port = self.kernel_conn.extra_dejson.get(
            "shell_port", JUPYTER_KERNEL_SHELL_PORT
        )
        kernel_connection.iopub_port = self.kernel_conn.extra_dejson.get(
            "iopub_port", JUPYTER_KERNEL_IOPUB_PORT
        )
        kernel_connection.stdin_port = self.kernel_conn.extra_dejson.get(
            "stdin_port", JUPYTER_KERNEL_STDIN_PORT
        )
        kernel_connection.control_port = self.kernel_conn.extra_dejson.get(
            "control_port", JUPYTER_KERNEL_CONTROL_PORT
        )
        kernel_connection.hb_port = self.kernel_conn.extra_dejson.get(
            "hb_port", JUPYTER_KERNEL_HB_PORT
        )
        kernel_connection.session_key = self.kernel_conn.extra_dejson.get("session_key", "")
        return kernel_connection

    def _get_gateway_conn(self) -> GatewayKernelConnection:
        extra = self.kernel_conn.extra_dejson
        host = self.kernel_conn.host or ""

        if "://" not in host:
            host = f"https://{host}"

        parsed = urlsplit(host)
        if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
            raise ValueError(f"Invalid gateway URL: {host!r}")

        if parsed.username is not None or parsed.password is not None:
            raise ValueError("Put the token in the connection password or 'token' extra, not in the URL.")
        
        if parsed.query or parsed.fragment:
            raise ValueError("The gateway URL must not contain a query string or fragment.")
        
        if parsed.port is None and self.kernel_conn.port:
            hostname = f"[{parsed.hostname}]" if ":" in parsed.hostname else parsed.hostname
            parsed = parsed._replace(netloc=f"{hostname}:{self.kernel_conn.port}")

        client_cert = extra.get("client_cert")
        client_key = extra.get("client_key")
        if client_key and not client_cert:
            raise ValueError("'client_key' requires 'client_cert'.")

        return GatewayKernelConnection(
            url=urlunsplit(parsed).rstrip("/"),
            token=self.kernel_conn.password or extra.get("token"),
            auth_scheme=extra.get("auth_scheme", "token"),
            auth_header_key=extra.get("auth_header_key", "Authorization"),
            verify_ssl=_coerce_bool(extra.get("verify_ssl"), name="verify_ssl", default=True),
            ca_certs=extra.get("ca_certs"),
            client_cert=client_cert,
            client_key=client_key,
            request_timeout=_coerce_float(extra.get("request_timeout"), name="request_timeout"),
            connect_timeout=_coerce_float(extra.get("connect_timeout"), name="connect_timeout"),
            kernel_id=extra.get("kernel_id"),
            headers=_coerce_headers(extra.get("headers")),
            kernels_endpoint=extra.get("kernels_endpoint", "/api/kernels"),
        )


def register_remote_kernel_engine():
    """Register ``RemoteKernelEngine`` papermill engine."""
    from papermill.engines import papermill_engines

    papermill_engines.register(REMOTE_KERNEL_ENGINE, RemoteKernelEngine)

def register_remote_gateway_kernel_engine():
    """Register the gateway-backed Papermill engine."""
    from papermill.engines import papermill_engines

    from airflow.providers.papermill.hooks.gateway_kernel import GatewayKernelEngine

    papermill_engines.register(REMOTE_GATEWAY_KERNEL_ENGINE, GatewayKernelEngine)


class RemoteKernelManager(AsyncKernelManager):
    """Jupyter kernel manager that connects to a remote kernel."""

    session_key = Unicode("", config=True, help="Session key to connect to remote kernel")

    @property
    def has_kernel(self) -> bool:
        return True

    async def _async_is_alive(self) -> bool:
        return True

    def shutdown_kernel(self, now: bool = False, restart: bool = False):
        pass

    def client(self, **kwargs: typing.Any):
        """Create a client configured to connect to our kernel."""
        kernel_client = super().client(**kwargs)
        # load connection info to set session_key
        config = KernelConnectionInfo(
            ip=self.ip,
            shell_port=self.shell_port,
            iopub_port=self.iopub_port,
            stdin_port=self.stdin_port,
            control_port=self.control_port,
            hb_port=self.hb_port,
            key=self.session_key,
            transport="tcp",
            signature_scheme="hmac-sha256",
        )
        kernel_client.load_connection_info(config)
        return kernel_client


class RemoteKernelEngine(NBClientEngine):
    """Papermill engine to use ``RemoteKernelManager`` to connect to remote kernel and execute notebook."""

    @classmethod
    def execute_managed_notebook(
        cls,
        nb_man,
        kernel_name,
        log_output=False,
        stdout_file=None,
        stderr_file=None,
        start_timeout=60,
        execution_timeout=None,
        **kwargs,
    ):
        """Perform the actual execution of the parameterized notebook locally."""
        km = RemoteKernelManager()
        km.ip = kwargs["kernel_ip"]
        km.shell_port = kwargs["kernel_shell_port"]
        km.iopub_port = kwargs["kernel_iopub_port"]
        km.stdin_port = kwargs["kernel_stdin_port"]
        km.control_port = kwargs["kernel_control_port"]
        km.hb_port = kwargs["kernel_hb_port"]
        km.session_key = kwargs["kernel_session_key"]

        # Exclude parameters that named differently downstream
        safe_kwargs = remove_args(["timeout", "startup_timeout"], **kwargs)

        final_kwargs = merge_kwargs(
            safe_kwargs,
            timeout=execution_timeout if execution_timeout else kwargs.get("timeout"),
            startup_timeout=start_timeout,
            log_output=False,
            stdout_file=stdout_file,
            stderr_file=stderr_file,
        )

        return PapermillNotebookClient(nb_man, km=km, **final_kwargs).execute()
