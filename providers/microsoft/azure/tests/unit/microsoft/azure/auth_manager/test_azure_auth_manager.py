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

import json

import pytest

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if not AIRFLOW_V_3_0_PLUS:
    pytest.skip("Azure auth manager is only compatible with Airflow >= 3.0.0", allow_module_level=True)

from airflow.api_fastapi.auth.managers.models.resource_details import (
    ConnectionDetails,
    DagDetails,
    PoolDetails,
    TeamDetails,
    VariableDetails,
)
from airflow.api_fastapi.common.types import MenuItem
from airflow.providers.common.compat.sdk import AirflowConfigException
from airflow.providers.microsoft.azure.auth_manager.azure_auth_manager import AzureAuthManager
from airflow.providers.microsoft.azure.auth_manager.constants import (
    CONF_CLIENT_ID_KEY,
    CONF_CLIENT_SECRET_KEY,
    CONF_GROUP_ROLE_MAPPING_KEY,
    CONF_GROUP_TEAM_MAPPING_KEY,
    CONF_ROLE_PERMISSION_MAPPING_KEY,
    CONF_SECTION_NAME,
    CONF_TENANT_ID_KEY,
)
from airflow.providers.microsoft.azure.auth_manager.user import AzureAuthManagerUser

from tests_common.test_utils.config import conf_vars

# (method name, extra kwargs, the resource value that method must check)

RESOURCE_CALLS = [
    ("is_authorized_configuration", {"method": "GET"}, "Configuration"),
    ("is_authorized_connection", {"method": "GET"}, "Connection"),
    ("is_authorized_dag", {"method": "GET"}, "Dag"),
    ("is_authorized_asset", {"method": "GET"}, "Asset"),
    ("is_authorized_asset_alias", {"method": "GET"}, "AssetAlias"),
    ("is_authorized_pool", {"method": "GET"}, "Pool"),
    ("is_authorized_variable", {"method": "GET"}, "Variable"),
    ("is_authorized_custom_view", {"method": "GET", "resource_name": "x"}, "Custom"),
    ("is_authorized_view", {"access_view": "CLUSTER_ACTIVITY"}, "View"),
]


def _manager(role_permission_mapping, group_role_mapping=None, group_team_mapping=None) -> AzureAuthManager:
    config = {
        (CONF_SECTION_NAME, CONF_TENANT_ID_KEY): "tenant",
        (CONF_SECTION_NAME, CONF_CLIENT_ID_KEY): "client",
        (CONF_SECTION_NAME, CONF_CLIENT_SECRET_KEY): "secret",
        (CONF_SECTION_NAME, CONF_GROUP_ROLE_MAPPING_KEY): json.dumps(group_role_mapping or {"g1": "Admin"}),
        (CONF_SECTION_NAME, CONF_ROLE_PERMISSION_MAPPING_KEY): json.dumps(role_permission_mapping),
        (CONF_SECTION_NAME, CONF_GROUP_TEAM_MAPPING_KEY): json.dumps(group_team_mapping or {}),
    }
    with conf_vars(config):
        return AzureAuthManager()


def _user(groups=("g1",), roles=()) -> AzureAuthManagerUser:
    return AzureAuthManagerUser(user_id="u1", name="User One", groups=list(groups), roles=list(roles))


@pytest.mark.parametrize(("method_name", "kwargs", "resource"), RESOURCE_CALLS)
def test_method_allows_its_own_resource(method_name, kwargs, resource):
    manager = _manager({"Admin": {resource: ["GET"]}})
    assert getattr(manager, method_name)(user=_user(), **kwargs) is True


@pytest.mark.parametrize(("method_name", "kwargs", "resource"), RESOURCE_CALLS)
def test_method_denies_other_resources(method_name, kwargs, resource):
    other = "Pool" if resource != "Pool" else "Variable"
    manager = _manager({"Admin": {other: ["GET"]}})
    assert getattr(manager, method_name)(user=_user(), **kwargs) is False


def _config(**overrides) -> dict:
    base = {
        CONF_TENANT_ID_KEY: "t",
        CONF_CLIENT_ID_KEY: "c",
        CONF_CLIENT_SECRET_KEY: "s",
        CONF_GROUP_ROLE_MAPPING_KEY: "{}",
        CONF_ROLE_PERMISSION_MAPPING_KEY: "{}",
        CONF_GROUP_TEAM_MAPPING_KEY: "{}",
    }
    base.update(overrides)
    return {(CONF_SECTION_NAME, key): value for key, value in base.items()}


def test_manager_instantiates():
    assert isinstance(_manager({}), AzureAuthManager)


def test_permissions_union_across_groups():
    manager = _manager(
        {"Viewer": {"Dag": ["GET"]}, "Editor": {"Dag": ["POST"]}},
        group_role_mapping={"g1": "Viewer", "g2": "Editor"},
    )
    user = _user(groups=("g1", "g2"))
    assert manager.is_authorized_dag(method="GET", user=user) is True
    assert manager.is_authorized_dag(method="POST", user=user) is True
    assert manager.is_authorized_dag(method="DELETE", user=user) is False


def test_permissions_union_across_roles_claim():
    manager = _manager(
        {"Viewer": {"Dag": ["GET"]}, "Editor": {"Dag": ["POST"]}},
        group_role_mapping={"r1": "Viewer", "r2": "Editor"},
    )
    user = _user(groups=("r1", "r2"))
    assert manager.is_authorized_dag(method="GET", user=user) is True
    assert manager.is_authorized_dag(method="POST", user=user) is True
    assert manager.is_authorized_dag(method="DELETE", user=user) is False


def test_roles_claim_wins_over_groups():
    manager = _manager({"Admin": {"Dag": ["GET"]}}, group_role_mapping={"g1": "Admin"})
    user = _user(groups=("g1",), roles=("unmapped-role",))
    assert manager.is_authorized_dag(method="GET", user=user) is False


def test_groups_used_when_no_roles():
    manager = _manager({"Admin": {"Dag": ["GET"]}}, group_role_mapping={"g1": "Admin"})
    assert manager.is_authorized_dag(method="GET", user=_user(groups=("g1",), roles=())) is True


def test_missing_claims_denied():
    manager = _manager({"Admin": {"Dag": ["GET"]}})
    assert manager.is_authorized_dag(method="GET", user=_user(groups=(), roles=())) is False


def test_serialize_has_no_tokens_and_round_trips():
    manager = _manager({})
    user = AzureAuthManagerUser(
        user_id="u1",
        name="User One",
        roles=["r1"],
        groups=["g1"],
        access_token="secret-access",
        refresh_token="secret-refresh",
    )
    data = manager.serialize_user(user)
    assert set(data) == {"user_id", "name", "roles", "groups"}
    restored = manager.deserialize_user(data)
    assert restored.get_id() == "u1"
    assert restored.get_roles() == ["r1"]
    assert restored.get_groups() == ["g1"]
    assert restored.access_token is None


def test_menu_items_returned_when_menu_granted():
    manager = _manager({"Admin": {"Menu": ["MENU"]}})
    items = list(MenuItem)[:2]
    assert manager.filter_authorized_menu_items(items, user=_user()) == items


def test_menu_items_empty_when_menu_denied():
    manager = _manager({"Admin": {"Dag": ["GET"]}})
    items = list(MenuItem)[:2]
    assert manager.filter_authorized_menu_items(items, user=_user()) == []


@pytest.mark.parametrize(
    ("key", "value"),
    [
        (CONF_GROUP_ROLE_MAPPING_KEY, "not json"),
        (CONF_ROLE_PERMISSION_MAPPING_KEY, "[1, 2]"),
        (CONF_GROUP_TEAM_MAPPING_KEY, "{bad"),
        (CONF_ROLE_PERMISSION_MAPPING_KEY, json.dumps({"Admin": {"Dagg": ["GET"]}})),
        (CONF_ROLE_PERMISSION_MAPPING_KEY, json.dumps({"Admin": {"Dag": ["FETCH"]}})),
        (CONF_ROLE_PERMISSION_MAPPING_KEY, json.dumps({"Admin": ["GET"]})),
        (CONF_GROUP_ROLE_MAPPING_KEY, json.dumps({"g1": ["Admin"]})),
        (CONF_GROUP_ROLE_MAPPING_KEY, json.dumps({"g1": 123})),
        (CONF_GROUP_ROLE_MAPPING_KEY, json.dumps({"g1": ""})),
        (CONF_GROUP_ROLE_MAPPING_KEY, json.dumps({"g1": ["team-a"]})),
        (CONF_TENANT_ID_KEY, ""),
        (CONF_CLIENT_ID_KEY, ""),
        (CONF_CLIENT_SECRET_KEY, ""),
    ],
)
def test_malformed_config_fails_at_startup(key, value):
    with conf_vars(_config(**{key: value})), pytest.raises(AirflowConfigException):
        AzureAuthManager()


_manager


def test_is_authorized_team():
    manager = _manager({}, group_team_mapping={"g-team-a": "team-a"})
    user_a = _user(groups=("g1", "g-team-a"))
    user_b = _user(groups=("g1", "g-team-b"))

    assert manager.is_authorized_team(method="GET", user=user_a, details=TeamDetails(name="team-a")) is True
    assert manager.is_authorized_team(method="GET", user=user_b, details=TeamDetails(name="team-a")) is False
    assert manager.is_authorized_team(method="GET", user=user_a, details=None) is False
    assert manager.is_authorized_team(method="GET", user=user_a, details=TeamDetails(name="")) is False


@pytest.mark.parametrize(
    ("method_name", "details"),
    [
        ("is_authorized_dag", DagDetails(id="dag_1", team_name="team-a")),
        ("is_authorized_connection", ConnectionDetails(conn_id="conn_1", team_name="team-a")),
        ("is_authorized_pool", PoolDetails(name="pool_1", team_name="team-a")),
        ("is_authorized_variable", VariableDetails(key="var_1", team_name="team-a")),
    ],
)
def test_multi_team_isolation_enforced(method_name, details):
    perms = {
        "Admin": {
            "Dag": ["GET"],
            "Connection": ["GET"],
            "Pool": ["GET"],
            "Variable": ["GET"],
        }
    }
    manager = _manager(perms, group_team_mapping={"g-team-a": "team-a"})

    user_in_team = _user(groups=("g1", "g-team-a"))
    user_other_team = _user(groups=("g1", "g-team-b"))

    with conf_vars({("core", "multi_team"): "True"}):
        assert getattr(manager, method_name)(method="GET", user=user_in_team, details=details) is True
        assert getattr(manager, method_name)(method="GET", user=user_other_team, details=details) is False


def test_multi_team_disabled_bypasses_team_check():
    perms = {"Admin": {"Dag": ["GET"]}}
    manager = _manager(perms, group_team_mapping={"g-team-a": "team-a"})
    user_other_team = _user(groups=("g1", "g-team-b"))

    with conf_vars({("core", "multi_team"): "False"}):
        assert (
            manager.is_authorized_dag(
                method="GET",
                user=user_other_team,
                details=DagDetails(id="dag_1", team_name="team-a"),
            )
            is True
        )


def test_filter_authorized_menu_items_granular():
    manager = _manager({"Admin": {"Dag": ["GET"], "Pool": ["GET"]}})
    items = [MenuItem.DAGS, MenuItem.POOLS, MenuItem.CONNECTIONS, MenuItem.VARIABLES, MenuItem.CONFIG]

    authorized = manager.filter_authorized_menu_items(items, user=_user())
    assert authorized == [MenuItem.DAGS, MenuItem.POOLS]


def test_filter_authorized_menu_items_explicit_menu_permission():
    manager = _manager({"MenuAdmin": {"Menu": ["MENU"]}}, group_role_mapping={"g1": "MenuAdmin"})
    items = [MenuItem.DAGS, MenuItem.CONNECTIONS, MenuItem.CONFIG]

    authorized = manager.filter_authorized_menu_items(items, user=_user())
    assert authorized == items
