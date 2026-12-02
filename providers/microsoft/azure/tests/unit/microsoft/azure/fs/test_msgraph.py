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

import time
from unittest.mock import MagicMock, patch

import pytest

from airflow.models.connection import Connection
from airflow.providers.microsoft.azure.fs.msgraph import (
    _get_certificate_fs_class,
    get_fs,
)


@pytest.fixture
def mock_connection():
    return Connection(
        conn_id="msgraph_default",
        conn_type="msgraph",
        login="test_client_id",
        password="test_client_secret",
        host="test_tenant_id",
        extra={"drive_id": "test_drive_id"},
    )


@pytest.fixture
def mock_connection_minimal():
    return Connection(
        conn_id="msgraph_minimal",
        conn_type="msgraph",
        login="test_client_id",
        password="test_client_secret",
        host="test_tenant_id",
    )


# Fake Graph API response used by the renewal tests
GRAPH_CHILDREN = {
    "value": [
        {
            "id": "1",
            "name": "report.csv",
            "file": {},
            "size": 42,
            "parentReference": {"path": "/drive/root:"},
        }
    ]
}


# Recent authlib is built on "httpx2"; use whichever authlib uses
def _httpx_module():
    from authlib.integrations.httpx_client import AsyncOAuth2Client

    for base in AsyncOAuth2Client.__mro__:
        if base.__name__ == "AsyncClient":
            return __import__(base.__module__.split(".")[0])
    raise RuntimeError("authlib's AsyncOAuth2Client is not based on httpx")


# In-memory Graph API that only accepts tokens issued by the fake certificates credential
class FakeGraph:
    def __init__(self):
        self.httpx = _httpx_module()
        self.issued_tokens: list[str] = []
        self.seen_tokens: list[str | None] = []

    def issue_token(self, expires_in: int = 3600):
        token = f"certificate-token-{len(self.issued_tokens) + 1}"
        self.issued_tokens.append(token)
        return MagicMock(token=token, expires_on=int(time.time()) + expires_in)

    def handler(self, request):
        auth = request.headers.get("authorization", "")
        token = auth.removeprefix("Bearer ") if auth.startswith("Bearer ") else None
        self.seen_tokens.append(token)
        if token not in self.issued_tokens:
            return self.httpx.Response(401, json={"error": {"code": "InvalidAuthenticationToken"}})
        return self.httpx.Response(200, json=GRAPH_CHILDREN)

    def transport(self):
        return self.httpx.MockTransport(self.handler)


CERTIFICATE_OPTIONS = {
    "tenant_id": "test_tenant_id",
    "client_id": "test_client_id",
    "password": "certificate_password",
    "certificate_path": "/tmp/cert.pem",
}


# real msgraphfs/authlib stack, with HTTP going to FakeGraph instead of the network
def _certificate_fs(graph: FakeGraph, token: dict | None):
    oauth2_client_params = {
        "client_id": "test_client_id",
        "token_endpoint": "https://login.microsoftonline.com/test_tenant_id/oauth2/v2.0/token",
        "scope": "https://graph.microsoft.com/.default",
        "transport": graph.transport(),
    }
    if token is not None:
        oauth2_client_params["token"] = token
    return _get_certificate_fs_class()(
        drive_id="test_drive_id",
        oauth2_client_params=oauth2_client_params,
        certificate_options=CERTIFICATE_OPTIONS,
        skip_instance_cache=True,
    )


class TestMSGraphFS:
    @patch("airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection")
    @patch("msgraphfs.MSGDriveFS")
    def test_get_fs_with_drive_id(self, mock_msgdrivefs, mock_get_connection, mock_connection):
        mock_get_connection.return_value = mock_connection
        mock_fs_instance = MagicMock()
        mock_msgdrivefs.return_value = mock_fs_instance

        result = get_fs("msgraph_default")

        mock_msgdrivefs.assert_called_once_with(
            drive_id="test_drive_id",
            oauth2_client_params={
                "client_id": "test_client_id",
                "client_secret": "test_client_secret",
                "tenant_id": "test_tenant_id",
                "scope": "https://graph.microsoft.com/.default",
                "token_endpoint": "https://login.microsoftonline.com/test_tenant_id/oauth2/v2.0/token",
            },
        )
        assert result == mock_fs_instance

    @patch("msgraphfs.MSGDriveFS")
    def test_get_fs_no_connection(self, mock_msgdrivefs):
        mock_fs_instance = MagicMock()
        mock_msgdrivefs.return_value = mock_fs_instance

        result = get_fs(None)

        mock_msgdrivefs.assert_called_once_with({})
        assert result == mock_fs_instance

    # Certificate path renewing filesystem built with the right options
    @patch("azure.identity.CertificateCredential", autospec=True)
    @patch(
        "airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection",
        autospec=True,
    )
    @patch(
        "airflow.providers.microsoft.azure.fs.msgraph._get_certificate_fs_class",
        autospec=True,
    )
    def test_get_fs_with_certificate_path(
        self, mock_fs_class, mock_get_connection, mock_certificate_credential
    ):
        mock_get_connection.return_value = Connection(
            conn_id="msgraph_certificate",
            conn_type="msgraph",
            login="test_client_id",
            password="certificate_password",
            host="test_tenant_id",
            extra={"drive_id": "test_drive_id", "certificate_path": "/tmp/cert.pem"},
        )
        mock_certificate_credential.return_value.get_token.return_value = MagicMock(
            token="certificate-token", expires_on=1234567890
        )

        result = get_fs("msgraph_certificate")

        mock_certificate_credential.assert_called_once_with(
            tenant_id="test_tenant_id",
            client_id="test_client_id",
            password="certificate_password",
            certificate_path="/tmp/cert.pem",
            certificate_data=None,
            authority=None,
            disable_instance_discovery=False,
        )
        mock_certificate_credential.return_value.close.assert_called_once_with()
        mock_fs_class.return_value.assert_called_once_with(
            drive_id="test_drive_id",
            oauth2_client_params={
                "client_id": "test_client_id",
                "token": {
                    "access_token": "certificate-token",
                    "token_type": "Bearer",
                    "expires_at": 1234567890,
                },
                "token_endpoint": "https://login.microsoftonline.com/test_tenant_id/oauth2/v2.0/token",
                "scope": "https://graph.microsoft.com/.default",
            },
            certificate_options={
                "tenant_id": "test_tenant_id",
                "client_id": "test_client_id",
                "client_secret": "certificate_password",
                "certificate_path": "/tmp/cert.pem",
            },
        )
        assert result == mock_fs_class.return_value.return_value

    # Comma-separated "scopes" from the form are converted and kept for renewal
    @patch("azure.identity.CertificateCredential", autospec=True)
    @patch(
        "airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection",
        autospec=True,
    )
    @patch(
        "airflow.providers.microsoft.azure.fs.msgraph._get_certificate_fs_class",
        autospec=True,
    )
    def test_get_fs_certificate_rewrites_comma_separated_scopes(
        self, mock_fs_class, mock_get_connection, mock_certificate_credential
    ):
        mock_get_connection.return_value = Connection(
            conn_id="msgraph_certificate",
            conn_type="msgraph",
            login="test_client_id",
            host="test_tenant_id",
            extra={
                "certificate_path": "/tmp/cert.pem",
                "scopes": "User.Read,Files.Read",
            },
        )

        mock_certificate_credential.return_value.get_token.return_value = MagicMock(
            token="certificate-token", expires_on=1234567890
        )

        get_fs("msgraph_certificate")

        mock_certificate_credential.return_value.get_token.assert_called_once_with("User.Read", "Files.Read")
        call_kwargs = mock_fs_class.return_value.call_args[1]
        assert call_kwargs["oauth2_client_params"]["scope"] == "User.Read Files.Read"
        assert call_kwargs["certificate_options"]["scopes"] == "User.Read,Files.Read"

    @patch("airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection")
    @patch("msgraphfs.MSGDriveFS")
    def test_get_fs_with_extra_oauth_params(self, mock_msgdrivefs, mock_get_connection):
        connection = Connection(
            conn_id="msgraph_extra",
            conn_type="msgraph",
            login="test_client_id",
            password="test_client_secret",
            host="test_tenant_id",
            extra={
                "drive_id": "test_drive_id",
                "scope": "https://graph.microsoft.com/.default",
                "token_endpoint": "https://login.microsoftonline.com/test/oauth2/v2.0/token",
                "redirect_uri": "http://localhost:8080/callback",
            },
        )
        mock_get_connection.return_value = connection
        mock_fs_instance = MagicMock()
        mock_msgdrivefs.return_value = mock_fs_instance

        result = get_fs("msgraph_extra")

        expected_oauth2_params = {
            "client_id": "test_client_id",
            "client_secret": "test_client_secret",
            "tenant_id": "test_tenant_id",
            "scope": "https://graph.microsoft.com/.default",
            "token_endpoint": "https://login.microsoftonline.com/test/oauth2/v2.0/token",
            "redirect_uri": "http://localhost:8080/callback",
        }
        mock_msgdrivefs.assert_called_once_with(
            drive_id="test_drive_id", oauth2_client_params=expected_oauth2_params
        )
        assert result == mock_fs_instance

    @patch("airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection")
    @patch("msgraphfs.MSGDriveFS")
    def test_get_fs_with_storage_options(self, mock_msgdrivefs, mock_get_connection, mock_connection_minimal):
        mock_get_connection.return_value = mock_connection_minimal
        mock_fs_instance = MagicMock()
        mock_msgdrivefs.return_value = mock_fs_instance

        storage_options = {
            "drive_id": "storage_drive_id",
            "scope": "custom.scope",
            "tenant_id": "storage_tenant_id",
        }
        result = get_fs("msgraph_minimal", storage_options=storage_options)

        expected_oauth2_params = {
            "client_id": "test_client_id",
            "client_secret": "test_client_secret",
            "tenant_id": "storage_tenant_id",
            "scope": "custom.scope",
            "token_endpoint": "https://login.microsoftonline.com/storage_tenant_id/oauth2/v2.0/token",
        }
        mock_msgdrivefs.assert_called_once_with(
            drive_id="storage_drive_id", oauth2_client_params=expected_oauth2_params
        )
        assert result == mock_fs_instance

    @patch("airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection")
    @patch("msgraphfs.MSGDriveFS")
    def test_get_fs_incomplete_credentials(self, mock_msgdrivefs, mock_get_connection):
        # Connection with missing client_secret
        connection = Connection(
            conn_id="msgraph_incomplete",
            conn_type="msgraph",
            login="test_client_id",
            host="test_tenant_id",
        )
        mock_get_connection.return_value = connection
        mock_fs_instance = MagicMock()
        mock_msgdrivefs.return_value = mock_fs_instance

        result = get_fs("msgraph_incomplete")

        # Should return default filesystem when credentials are incomplete
        mock_msgdrivefs.assert_called_once_with(drive_id=None, oauth2_client_params={})
        assert result == mock_fs_instance


class TestMSGraphFSCertificateTokenRenewal:
    @patch("azure.identity.CertificateCredential", autospec=True)
    @patch(
        "airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection",
        autospec=True,
    )
    def test_get_fs_returns_renewing_filesystem(self, mock_get_connection, mock_certificate_credential):
        from msgraphfs import MSGDriveFS

        mock_get_connection.return_value = Connection(
            conn_id="msgraph_certificate",
            conn_type="msgraph",
            login="test_client_id",
            host="test_tenant_id",
            extra={"drive_id": "test_drive_id", "certificate_path": "/tmp/cert.pem"},
        )

        mock_certificate_credential.return_value.get_token.return_value = MagicMock(
            token="certificate-token", expires_on=int(time.time()) + 3600
        )

        fs = get_fs("msgraph_certificate", storage_options={"skip_instance_cache": True})

        assert isinstance(fs, MSGDriveFS)
        assert isinstance(fs, _get_certificate_fs_class())
        assert fs.client.token["access_token"] == "certificate-token"
        assert type(fs.client).__name__ == "CertificateOAuth2Client"

    # A task outliving the access token used to fail with InvalidTokenError
    @patch("azure.identity.CertificateCredential", autospec=True)
    def test_expired_token_is_renewed_with_certificate(self, mock_certificate_credential):
        graph = FakeGraph()
        mock_certificate_credential.return_value.get_token.side_effect = lambda *scopes: graph.issue_token()
        first = graph.issue_token()
        fs = _certificate_fs(
            graph,
            {
                "access_token": first.token,
                "token_type": "Bearer",
                "expires_at": first.expires_on,
            },
        )

        assert fs.ls("/", detail=False) == ["/report.csv"]
        fs.client.token["expires_at"] = int(time.time()) - 1

        assert fs.ls("/", detail=False) == ["/report.csv"]
        assert graph.seen_tokens == ["certificate-token-1", "certificate-token-2"]
        mock_certificate_credential.assert_called_once_with(
            tenant_id="test_tenant_id",
            client_id="test_client_id",
            password="certificate_password",
            certificate_path="/tmp/cert.pem",
            certificate_data=None,
            authority=None,
            disable_instance_discovery=False,
        )
        mock_certificate_credential.return_value.close.assert_called_once_with()

    # A token inside authlib's 60s leeway is renewed before its actually expires
    @patch("azure.identity.CertificateCredential", autospec=True)
    def test_token_within_leeway_is_renewed_before_it_expires(self, mock_certificate_credential):
        graph = FakeGraph()
        mock_certificate_credential.return_value.get_token.side_effect = lambda *scopes: graph.issue_token()
        about_to_expire = graph.issue_token(expires_in=30)
        fs = _certificate_fs(
            graph,
            {
                "access_token": about_to_expire.token,
                "token_type": "Bearer",
                "expires_at": about_to_expire.expires_on,
            },
        )

        assert fs.ls("/", detail=False) == ["/report.csv"]
        assert graph.seen_tokens == ["certificate-token-2"]

    # A valid token is reused; no extra sign-ins
    @patch("azure.identity.CertificateCredential", autospec=True)
    def test_valid_token_is_not_renewed(self, mock_certificate_credential):
        graph = FakeGraph()
        first = graph.issue_token()
        fs = _certificate_fs(
            graph,
            {
                "access_token": first.token,
                "token_type": "Bearer",
                "expires_at": first.expires_on,
            },
        )

        fs.ls("/", detail=False)
        fs.ls("/", detail=False)

        assert graph.seen_tokens == ["certificate-token-1", "certificate-token-1"]
        mock_certificate_credential.assert_not_called()

    # No token at all: fetched with the certificate, not a client secret
    @patch("azure.identity.CertificateCredential", autospec=True)
    def test_missing_token_is_fetched_with_certificate(self, mock_certificate_credential):
        graph = FakeGraph()
        mock_certificate_credential.return_value.get_token.side_effect = lambda *scopes: graph.issue_token()
        fs = _certificate_fs(graph, token=None)

        assert fs.ls("/", detail=False) == ["/report.csv"]
        assert graph.seen_tokens == ["certificate-token-1"]

    # A failed renewal raises Azure's real error, not authlib's InvalidTokenError
    @patch("azure.identity.CertificateCredential", autospec=True)
    def test_renewal_failure_is_raised(self, mock_certificate_credential):
        from azure.core.exceptions import ClientAuthenticationError

        graph = FakeGraph()
        mock_certificate_credential.return_value.get_token.side_effect = ClientAuthenticationError(
            "AADSTS700027: certificate is not registered on the application"
        )
        first = graph.issue_token()
        fs = _certificate_fs(
            graph,
            {
                "access_token": first.token,
                "token_type": "Bearer",
                "expires_at": first.expires_on,
            },
        )
        fs.client.token["expires_at"] = int(time.time()) - 1

        with pytest.raises(ClientAuthenticationError, match="AADSTS700027"):
            fs.ls("/", detail=False)
        assert graph.seen_tokens == []
        mock_certificate_credential.return_value.close.assert_called_once_with()

    # Three requests running at the same time trigger only one renewal (lock)
    @patch("azure.identity.CertificateCredential", autospec=True)
    def test_concurrent_requests_renew_token_once(self, mock_certificate_credential):
        import asyncio

        from fsspec.asyn import sync

        graph = FakeGraph()
        mock_certificate_credential.return_value.get_token.side_effect = lambda *scopes: graph.issue_token()
        first = graph.issue_token()
        fs = _certificate_fs(
            graph,
            {
                "access_token": first.token,
                "token_type": "Bearer",
                "expires_at": first.expires_on,
            },
        )
        fs.client.token["expires_at"] = int(time.time()) - 1

        async def list_three_times():
            return await asyncio.gather(*(fs._ls("/", detail=False) for _ in range(3)))

        assert sync(fs.loop, list_three_times) == [["/report.csv"]] * 3
        assert graph.seen_tokens == ["certificate-token-2"] * 3
        mock_certificate_credential.return_value.get_token.assert_called_once()
