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

import asyncio
import contextlib
import functools
import weakref
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import BaseHook
from airflow.providers.microsoft.azure.utils import get_field

if TYPE_CHECKING:
    from fsspec import AbstractFileSystem

schemes = ["msgraph", "sharepoint", "onedrive", "msgd"]
DEFAULT_SCOPE = "https://graph.microsoft.com/.default"


def _get_token_endpoint(tenant_id: str) -> str:
    return f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"


def _get_scopes(options: dict[str, Any]) -> list[str]:
    scopes = options.get("scope") or options.get("scopes") or DEFAULT_SCOPE
    if isinstance(scopes, str):
        return [scope.strip() for scope in scopes.replace(",", " ").split() if scope.strip()]
    return scopes


def _get_certificate_token(options: dict[str, Any]) -> dict[str, Any]:
    from azure.identity import CertificateCredential

    credential = CertificateCredential(
        tenant_id=options["tenant_id"],
        client_id=options["client_id"],
        password=options.get("password") or options.get("client_secret"),
        certificate_path=options.get("certificate_path"),
        certificate_data=options["certificate_data"].encode() if options.get("certificate_data") else None,
        authority=options.get("authority"),
        disable_instance_discovery=options.get("disable_instance_discovery", False),
    )
    try:
        access_token = credential.get_token(*_get_scopes(options))
    finally:
        credential.close()

    return {
        "access_token": access_token.token,
        "token_type": "Bearer",
        "expires_at": access_token.expires_on,
    }


# Connection options needed to sign in again with the certificate when the token expires.
_CERTIFICATE_OPTION_KEYS = (
    "tenant_id",
    "client_id",
    "password",
    "client_secret",
    "certificate_path",
    "certificate_data",
    "authority",
    "disable_instance_discovery",
    "scope",
    "scopes",
)


@functools.cache
def _get_certificate_fs_class() -> type[AbstractFileSystem]:
    """
    Build an ``MSGDriveFS`` subclass that renews certificate-based access tokens.

    msgraphfs drives authentication through authlib's ``AsyncOAuth2Client``, which can only
    obtain new tokens with a client secret. With certificate authentication there is no secret,
    so once the access token fetched by ``get_fs`` expires, authlib raises ``InvalidTokenError``
    on every request. The client used here instead signs in again with
    ``azure.identity.CertificateCredential`` whenever the token is missing or expired.

    The classes are created lazily so that importing this module does not require msgraphfs.
    """
    from authlib.integrations.httpx_client import AsyncOAuth2Client
    from msgraphfs import MSGDriveFS

    class CertificateOAuth2Client(AsyncOAuth2Client):
        """authlib client that fetches new tokens with a certificate instead of a client secret."""

        def __init__(self, *args, certificate_options: dict[str, Any], **kwargs):
            super().__init__(*args, **kwargs)
            self._certificate_options = certificate_options
            self._certificate_token_lock = asyncio.Lock()

        async def fetch_token(self, url=None, **kwargs):
            self.token = await asyncio.to_thread(_get_certificate_token, self._certificate_options)
            return self.token

        async def ensure_active_token(self, token):
            async with self._certificate_token_lock:
                if self.token is None or self.token.is_expired(leeway=self.leeway):
                    await self.fetch_token()

    class CertificateMSGDriveFS(MSGDriveFS):
        """``MSGDriveFS`` that keeps working after a certificate-based access token expires."""

        def __init__(self, *args, certificate_options: dict[str, Any], **kwargs):
            self._certificate_options = certificate_options
            super().__init__(*args, **kwargs)

        def _init_client(self):
            if self._client is not None:
                with contextlib.suppress(Exception):
                    self.close_http_session(self._client, getattr(self, "loop", None))
            self._client = CertificateOAuth2Client(
                **self._oauth2_client_params,
                certificate_options=self._certificate_options,
                follow_redirects=True,
            )
            if not self.asynchronous:
                weakref.finalize(self, self.close_http_session, self._client, self.loop)

    return CertificateMSGDriveFS


def get_fs(conn_id: str | None, storage_options: dict[str, Any] | None = None) -> AbstractFileSystem:
    from msgraphfs import MSGDriveFS

    if conn_id is None:
        return MSGDriveFS({})

    conn = BaseHook.get_connection(conn_id)
    extras = conn.extra_dejson
    conn_type = conn.conn_type or "msgraph"

    options: dict[str, Any] = {}

    # Get authentication parameters with fallback handling
    client_id = conn.login or get_field(
        conn_id=conn_id, conn_type=conn_type, extras=extras, field_name="client_id"
    )
    client_secret = conn.password or get_field(
        conn_id=conn_id, conn_type=conn_type, extras=extras, field_name="client_secret"
    )
    tenant_id = conn.host or get_field(
        conn_id=conn_id, conn_type=conn_type, extras=extras, field_name="tenant_id"
    )

    if client_id:
        options["client_id"] = client_id
    if client_secret:
        options["client_secret"] = client_secret
    if tenant_id:
        options["tenant_id"] = tenant_id

    # Process additional fields from extras
    fields = [
        "drive_id",
        "scope",
        "scopes",
        "token_endpoint",
        "redirect_uri",
        "token_endpoint_auth_method",
        "code_challenge_method",
        "update_token",
        "username",
        "password",
        "certificate_path",
        "certificate_data",
        "authority",
        "disable_instance_discovery",
    ]
    for field in fields:
        value = get_field(conn_id=conn_id, conn_type=conn_type, extras=extras, field_name=field)
        if value is not None:
            if value == "":
                options.pop(field, "")
            else:
                options[field] = value

    # Update with storage options
    options.update(storage_options or {})

    # Determine which filesystem to return based on drive_id
    drive_id = options.get("drive_id")

    # Create oauth2 client parameters if authentication is provided
    oauth2_client_params = {}
    if (
        options.get("client_id")
        and options.get("tenant_id")
        and (options.get("certificate_path") or options.get("certificate_data"))
    ):
        token_endpoint = options.get("token_endpoint") or _get_token_endpoint(options["tenant_id"])
        oauth2_client_params = {
            "client_id": options["client_id"],
            "token": _get_certificate_token(options),
            "token_endpoint": token_endpoint,
            "scope": " ".join(_get_scopes(options)),
        }
        certificate_options = {key: options[key] for key in _CERTIFICATE_OPTION_KEYS if key in options}
        return _get_certificate_fs_class()(
            drive_id=drive_id,
            oauth2_client_params=oauth2_client_params,
            certificate_options=certificate_options,
        )

    if options.get("client_id") and options.get("client_secret") and options.get("tenant_id"):
        oauth2_client_params = {
            "client_id": options["client_id"],
            "client_secret": options["client_secret"],
            "tenant_id": options["tenant_id"],
        }

        # Add additional oauth2 parameters supported by authlib
        oauth2_params = [
            "scope",
            "token_endpoint",
            "redirect_uri",
            "token_endpoint_auth_method",
            "code_challenge_method",
            "update_token",
            "username",
            "password",
        ]
        for param in oauth2_params:
            if param in options:
                oauth2_client_params[param] = options[param]

        # authlib expects a singular, space-delimited "scope"; the connection form only
        # offers "scopes", which the hook treats as comma-separated, so translate it and
        # always default so authlib never authenticates without a scope.
        if "scope" not in oauth2_client_params:
            oauth2_client_params["scope"] = " ".join(_get_scopes(options))

        # Construct default token_endpoint from tenant_id if not explicitly provided
        if "token_endpoint" not in oauth2_client_params:
            oauth2_client_params["token_endpoint"] = _get_token_endpoint(options["tenant_id"])

    return MSGDriveFS(drive_id=drive_id, oauth2_client_params=oauth2_client_params)
