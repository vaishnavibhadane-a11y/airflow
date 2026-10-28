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

from unittest.mock import patch

from airflow.models import Connection


class TestKernelHook:
    """
    Tests for Kernel connection
    """

    def test_kernel_connection(self):
        """
        Test that fetches kernelConnection with configured host and ports
        """
        from airflow.providers.papermill.hooks.kernel import KernelHook

        conn = Connection(
            conn_type="jupyter_kernel", host="test_host", extra='{"shell_port": 60000, "session_key": "key"}'
        )
        with patch.object(KernelHook, "get_connection", return_value=conn):
            hook = KernelHook()
        assert hook.get_conn().ip == "test_host"
        assert hook.get_conn().shell_port == 60000
        assert hook.get_conn().session_key == "key"

    def test_jupyter_server_connection_with_https_url(self):
        from airflow.providers.papermill.hooks.kernel import JupyterServerConnection, KernelHook

        conn = Connection(
            conn_type="jupyter_kernel",
            host="https://jupyter.example.com/user/alice",
            password="test-token",
            extra='{"ca_certs": "/etc/ssl/certs/ca.pem"}',
        )

        with patch.object(KernelHook, "get_connection", return_value=conn):
            hook = KernelHook()

        gateway_conn = hook.get_jupyter_server_conn()

        assert isinstance(gateway_conn, JupyterServerConnection)
        assert gateway_conn.url == "https://jupyter.example.com/user/alice"
        assert gateway_conn.token == "test-token"
        assert gateway_conn.verify_ssl is True
        assert gateway_conn.ca_certs == "/etc/ssl/certs/ca.pem"

    def test_jupyter_server_connection_uses_connection_port(self):
        from airflow.providers.papermill.hooks.kernel import KernelHook

        conn = Connection(
            conn_type="jupyter_kernel",
            host="https://jupyter.example.com/user/alice",
            port=8443,
        )

        with patch.object(KernelHook, "get_connection", return_value=conn):
            hook = KernelHook()

        assert hook.get_jupyter_server_conn().url == "https://jupyter.example.com:8443/user/alice"

    def test_jupyter_server_connection_defaults_to_https(self):
        from airflow.providers.papermill.hooks.kernel import KernelHook

        conn = Connection(
            conn_type="jupyter_kernel",
            host="jupyter.example.com",
        )

        with patch.object(KernelHook, "get_connection", return_value=conn):
            hook = KernelHook()

        assert hook.get_jupyter_server_conn().url == "https://jupyter.example.com"
        assert hook.get_jupyter_server_conn().verify_ssl is True

    def test_jupyter_server_connection_parses_verify_ssl_false(self):
        from airflow.providers.papermill.hooks.kernel import KernelHook

        conn = Connection(
            conn_type="jupyter_kernel",
            host="https://jupyter.example.com",
            extra='{"verify_ssl": "false"}',
        )

        with patch.object(KernelHook, "get_connection", return_value=conn):
            hook = KernelHook()

        assert hook.get_jupyter_server_conn().verify_ssl is False

    def test_jupyter_server_connection_rejects_invalid_verify_ssl(self):
        import pytest

        from airflow.providers.papermill.hooks.kernel import KernelHook

        conn = Connection(
            conn_type="jupyter_kernel",
            host="https://jupyter.example.com",
            extra='{"verify_ssl": "sometimes"}',
        )

        with patch.object(KernelHook, "get_connection", return_value=conn):
            hook = KernelHook()

        with pytest.raises(ValueError, match="Invalid Boolean value for verify_ssl"):
            hook.get_jupyter_server_conn()
