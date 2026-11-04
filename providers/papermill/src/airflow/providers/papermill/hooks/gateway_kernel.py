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

import inspect
import json
import os
import ssl
from threading import Thread
from typing import Any

import websocket
from jupyter_core.utils import ensure_async, run_sync
from jupyter_server.gateway.gateway_client import GatewayClient
from jupyter_server.gateway.managers import GatewayKernelClient, GatewayKernelManager
from jupyter_server.utils import url_path_join
from papermill.clientwrap import PapermillNotebookClient
from papermill.engines import NBClientEngine
from papermill.utils import merge_kwargs, remove_args
from tornado.escape import url_escape
from traitlets import Bool, DottedObjectName, Type


_DEFAULT_KERNEL_LAUNCH_TIMEOUT = GatewayClient.KERNEL_LAUNCH_TIMEOUT
_ENV_KERNEL_LAUNCH_TIMEOUT = os.environ.get("KERNEL_LAUNCH_TIMEOUT")

class PapermillGatewayKernelClient(GatewayKernelClient):
    """
    Gateway kernel client that authenticate the channels websocket.

    Upstream ``start_channels`` opens the websocket without the auth headers used for REST calls and ignores ``validate_cert=False``
    """

    async def start_channels(self, shell=True, iopub=True, stdin=True, hb=True, control=True):
        gateway = GatewayClient.instance()
        ws_url = url_path_join(
            gateway.ws_url or "", gateway.kernels_endpoint, url_escape(str(self.kernel_id)), "channels"
        )
        sslopt: dict[str, Any] = {
            "ca_certs": gateway.ca_certs,
            "certfile": gateway.client_cert,
            "keyfile": gateway.client_key,
        }
        if not gateway.validate_cert:
            sslopt.update(cert_reqs=ssl.CERT_NONE, check_hostname=False)

        self._channels_stopped = False
        self.channel_socket = websocket.create_connection(
            ws_url,
            timeout=gateway.KERNEL_LAUNCH_TIMEOUT,
            enable_multithread=True,
            sslopt=sslopt,
            header=gateway.load_connection_args().get("headers",{}),
        )
        try:
            self.channel_socket.settimeout(None)
            await ensure_async(
                super(GatewayKernelClient, self).start_channels(
                    shell=shell, iopub=iopub, stdin=stdin, hb=hb, control=control
                )
            )
            self.response_router = Thread(target=self._route_responses, daemon=True)
            self.response_router.start()
        except BaseException:
            self.channel_socket.close()
            self.channel_socket = None 
            raise

    def stop_channels(self):
        if getattr(self, "_channels_stopped", True):
            return
        self._channels_stopped = True
        if getattr(self, "channel_socket", None) is None:
            return
        super(GatewayKernelClient, self).stop_channels()
        self.channel_socket.close()
        if getattr(self, "response_router", None) is not None:
            self.response_router.join()
        if getattr(self, "_channel_queues", None):
            self._channel_queues.clear()
            self._channel_queues = None

class PapermillGatewayKernelManager(GatewayKernelManager):
    """Gateway kernel manager that can attach to an existing kernel without shutting it down."""
 
    client_class = DottedObjectName(f"{__name__}.PapermillGatewayKernelClient")
    client_factory = Type(klass=PapermillGatewayKernelClient)
    
 
    async def shutdown_kernel(self, now=False, restart=False):
        if self.owns_kernel:
            await super().shutdown_kernel(now=now, restart=restart)
            self.kernel = None

def configure_gateway_client(
    *,
    url: str,
    token: str | None = None,
    auth_scheme: str = "token",
    auth_header_key: str = "Authorization",
    verify_ssl: bool = True,
    ca_certs: str | None = None,
    client_cert: str | None = None,
    client_key: str | None = None,
    request_timeout: float | None = None,
    connect_timeout: float | None = None,
    headers: dict | None = None,
    kernels_endpoint: str = "/api/kernels",   
) -> GatewayClient:
    """Configure the process-wide ``GatewayClient`` from the connection."""
    GatewayClient.clear_instance()
    GatewayClient.KERNEL_LAUNCH_TIMEOUT = _DEFAULT_KERNEL_LAUNCH_TIMEOUT
    if _ENV_KERNEL_LAUNCH_TIMEOUT is None:
        os.environ.pop("KERNEL_LAUNCH_TIMEOUT", None)
    else:
        os.environ["KERNEL_LAUNCH_TIMEOUT"] = _ENV_KERNEL_LAUNCH_TIMEOUT

    gateway = GatewayClient.instance()
    gateway.url = url
    gateway.ws_url = "ws" + url[len("http") :]
    gateway.kernels_endpoint = kernels_endpoint
    gateway.auth_token = token or ""
    gateway.auth_scheme = auth_scheme
    gateway.auth_header_key = auth_header_key
    gateway.headers = json.dumps(headers or {})
    gateway.validate_cert = verify_ssl
    gateway.ca_certs = ca_certs or None
    gateway.client_cert = client_cert or None
    gateway.client_key = client_key or None
    if request_timeout is not None:
        gateway.request_timeout = float(request_timeout)
    if connect_timeout is not None:
        gateway.connect_timeout = float(connect_timeout)
 
    gateway.init_connection_args()
    if ca_certs:
        gateway._connection_args["ca_certs"] = ca_certs
    return gateway

_GATEWAY_ARGS = frozenset(inspect.signature(configure_gateway_client).parameters) | {"kernel_id"}

class GatewayKernelEngine(NBClientEngine):
    """Papermill engine that runs the notebook on a kernel behind a Jupyter server or gateway."""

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
        **kwargs
    ):
        gateway_args = {
            key.removeprefix("gateway_"): kwargs.pop(key) for key in list(kwargs) if key.startswith("gateway_")
        }
        if unknown := gateway_args.keys() - _GATEWAY_ARGS:
            raise TypeError(f"Unexpected gateway arguments: {sorted(unknown)}")
        kernel_id = gateway_args.pop("kernel_id", None)
        configure_gateway_client(**gateway_args)

        km = PapermillGatewayKernelManager(owns_kernel=kernel_id is None)
        kernel_name = kernel_name or nb_man.nb.metadata.get("kernelspec", {}).get("name") or "python3"

        safe_kwargs = remove_args(["timeout", "startup_timeout"], **kwargs)
        final_kwargs = merge_kwargs(
            safe_kwargs,
            timeout=execution_timeout or kwargs.get("timeout"),
            startup_timeout=start_timeout,
            kernel_name=kernel_name,
            log_output=log_output,
            stdout_file=stdout_file,
            stderr_file=stderr_file,
        )

        client = None
        try:
            run_sync(km.start_kernel)(kernel_id=kernel_id, kernel_name=kernel_name)
            if not km.has_kernel:
                raise ValueError(
                    f"Kernel {kernel_id!r} was not found on the gateway at {GatewayClient.instance().url}."
                )
            client = PapermillNotebookClient(nb_man, km=km, **final_kwargs)
            return client.execute(cleanup_kc=km.owns_kernel)
        finally:
            if client is not None and client.kc is not None:
                client.kc.stop_channels()
            if km.owns_kernel and km.has_kernel:
                run_sync(km.shutdown_kernel)(now=True)