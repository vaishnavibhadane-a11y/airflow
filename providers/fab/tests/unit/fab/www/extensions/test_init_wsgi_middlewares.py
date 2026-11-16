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

from unittest import mock

import pytest
from flask import Flask, request, url_for

from airflow.providers.fab.www.extensions import init_wsgi_middlewares
from airflow.providers.fab.www.extensions.init_wsgi_middlewares import (
    AUTH_MOUNT_PATH_KEY,
    get_auth_mount_path,
    init_wsgi_middleware,
)

from tests_common.test_utils.config import conf_vars

MODULE = "airflow.providers.fab.www.extensions.init_wsgi_middlewares"

def _make_app(**fab_conf: str) -> Flask:
    """Build a tiny Flask app wrapped by init_wsgi_middleware, mounted at /auth."""
    conf = {("fab", "enable_proxy_fix"): "True", **{('fab', k): v for k, v in fab_conf.items()}}
    with conf_vars(conf), mock.patch(f"{MODULE}.get_auth_mount_path", return_value="/auth"):
        app = Flask(__name__)

        @app.route("/roles/add")
        def add():
            return url_for("add")

        @app.route("/external")
        def external():
            return url_for("external", _external=True)

        @app.route("/environ")
        def environ():
            return "leaked" if AUTH_MOUNT_PATH_KEY in request.environ else "clean"

        init_wsgi_middleware(app)
    return app

def _get(app: Flask, path: str, script_name: str, headers: dict | None = None) -> str:
    resp = app.test_client().get(path, headers=headers or {}, environ_overrides={"SCRIPT_NAME": script_name})
    return resp.get_data(as_text=True)

@pytest.mark.parametrize(
    ("script_name", "headers", "expected"),
    [
        pytest.param("/auth", {}, "/auth/roles/add", id="no-header"),
        pytest.param(
            "/myns/myrelease/auth",
            {"X-Forwarded-Prefix":"/myns/myrelease"},
            "/myns/myrelease/auth/roles/add",
            id="subpath-prefix",
        ),
        pytest.param("/auth", {"X-Forwarded-Prefix": "/"}, "/auth/roles/add", id="root-prefix"),
        pytest.param(
            "/myns/myrelease/auth",
            {"X-Forwarded-Prefix":"/myns/myrelease/"},
            "/myns/myrelease/auth/roles/add",
            id="prefix-trailing-slash",
        ),
         pytest.param(
            "/auth",
            {"X-Forwarded-Prefix": "/other/path"},
            "/other/path/auth/roles/add",
            id="prefix-differs-from-base-url",
        ),
    ],
)
def test_url_for_keeps_auth_mount_path(script_name, headers, expected):
    assert _get(_make_app(), "/roles/add", script_name, headers) == expected

def test_script_name_without_mount_path_is_not_modified():
    app = _make_app()
    assert _get(app, "/roles/add", "/somewhere-else", {"X-Forwarded-Prefix": "/p"}) == "/p/roles/add"
    assert _get(app, "/roles/add", "", {}) == "/roles/add"

@pytest.mark.parametrize("headers", [{}, {"X-Forwarded-Prefix": "/myns/myrelease"}])
def test_stash_key_not_leaked_to_flask(headers):
    assert _get(_make_app(), "/environ", "/myns/myrelease/auth", headers) == "clean"

def test_x_prefix_disabled_ignores_header():
    app = _make_app(proxy_fix_x_prefix="0")
    result = _get(app, "/roles/add", "/myns/myrelease/auth", {"X-Forwarded-Prefix":"/evil"})
    assert result == "/myns/myrelease/auth/roles/add"

def test_other_forwarded_headers_still_applied():
    headers = {
        "X-Forwarded-Proto": "https",
        "X-Forwarded-Host": "example.com",
        "X-Forwarded-Prefix": "/myns/myrelease",
    }
    result = _get(_make_app(), "/external", "/myns/myrelease/auth", headers)
    assert result == "https://example.com/myns/myrelease/auth/external"

def test_requests_are_independent():
    app = _make_app()
    with_header = {"X-Forwarded-Prefix": "/myns/myrelease"}
    assert _get(app, "/roles/add", "/myns/myrelease/auth", with_header) == "/myns/myrelease/auth/roles/add"
    assert _get(app, "/roles/add", "/auth", {}) == "/auth/roles/add"
    assert _get(app, "/roles/add", "/myns/myrelease/auth", with_header) == "/myns/myrelease/auth/roles/add"

def test_proxy_fix_disabled_does_not_wrap_app():
    with conf_vars({("fab", "enable_proxy_fix"):"False"}):
        app = Flask(__name__)
        original = app.wsgi_app
        init_wsgi_middleware(app)
    assert app.wsgi_app == original

@pytest.mark.parametrize(
    ("api_root_path", "auth_prefix", "expected"),
    [
        pytest.param("/", "/auth", "/auth", id="no-base-url-path"),
        pytest.param("/myns/myrelease/", "/myns/myrelease/auth", "/auth", id="base-url-with-path"),
        pytest.param("/myns/myrelease", "/myns/myrelease/auth", "/auth", id="base-url-no-trailing-slash"),
    ],
)
def test_get_auth_mount_path(api_root_path, auth_prefix, expected):
    with (
        mock.patch.object(init_wsgi_middlewares, "API_ROOT_PATH", api_root_path),
        mock.patch.object(init_wsgi_middlewares, "AUTH_MANAGER_FASTAPI_APP_PREFIX", auth_prefix),
    ):
        assert get_auth_mount_path() == expected