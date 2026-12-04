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
from typing import TYPE_CHECKING, Any

from airflow.api_fastapi.auth.managers.base_auth_manager import BaseAuthManager, ResourceMethod
from airflow.api_fastapi.auth.managers.models.resource_details import TeamDetails
from airflow.api_fastapi.common.types import MenuItem
from airflow.providers.common.compat.sdk import (
    AirflowConfigException,
    AirflowOptionalProviderFeatureException,
    conf,
)
from airflow.providers.microsoft.azure.auth_manager.constants import (
    CONF_CLIENT_ID_KEY,
    CONF_CLIENT_SECRET_KEY,
    CONF_GROUP_ROLE_MAPPING_KEY,
    CONF_GROUP_TEAM_MAPPING_KEY,
    CONF_ROLE_PERMISSION_MAPPING_KEY,
    CONF_SECTION_NAME,
    CONF_TENANT_ID_KEY,
)
from airflow.providers.microsoft.azure.auth_manager.resources import AzureResource
from airflow.providers.microsoft.azure.auth_manager.user import AzureAuthManagerUser
from airflow.providers.microsoft.azure.version_compat import AIRFLOW_V_3_0_PLUS

if TYPE_CHECKING:
    from airflow.api_fastapi.auth.managers.models.resource_details import (
        AccessView,
        AssetAliasDetails,
        AssetDetails,
        ConfigurationDetails,
        ConnectionDetails,
        DagAccessEntity,
        DagDetails,
        PoolDetails,
        VariableDetails,
    )

_VALID_METHODS = {"GET", "POST", "PUT", "DELETE", "MENU"}


def _get_required_setting(key: str) -> str:
    value = conf.get(CONF_SECTION_NAME, key)
    if not value or not value.strip():
        raise AirflowConfigException(f"[{CONF_SECTION_NAME}] {key} must be set to a non-empty value")


def _load_json_mapping(key: str) -> dict:
    raw = conf.get(CONF_SECTION_NAME, key, fallback="{}")
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as e:
        raise AirflowConfigException(f"[{CONF_SECTION_NAME}] {key} is not valid JSON: {e}") from e
    if not isinstance(value, dict):
        raise AirflowConfigException(f"[{CONF_SECTION_NAME}] {key} must be a JSON object")
    return value


def _validate_str_mapping(key: str, mapping: dict) -> None:
    for group_id, value in mapping.items():
        if not isinstance(value, str) or not value.strip():
            raise AirflowConfigException(
                f"[{CONF_SECTION_NAME}] {key}[{group_id!r}] must be a non-empty string"
            )


def _validate_role_permission_mapping(mapping: dict) -> None:
    valid_resources = {r.value for r in AzureResource}
    for role, resources in mapping.items():
        if not isinstance(resources, dict):
            raise AirflowConfigException(f"role_permission_mapping[{role!r}] must be an object")
        for resource, methods in resources.items():
            if resource not in valid_resources:
                raise AirflowConfigException(
                    f"role_permission_mapping[{role!r}] has unknown resources {resource!r}"
                )
            if not isinstance(methods, list) or not set(methods) <= _VALID_METHODS:
                raise AirflowConfigException(
                    f"role_permission_mapping[{role!r}] must be a list of {sorted(_VALID_METHODS)}"
                )


class AzureAuthManager(BaseAuthManager[AzureAuthManagerUser]):
    """Auth manager that authorizes Airflow users from Microsoft Entra ID roles and groups."""

    def __init__(self):
        super().__init__()
        if not AIRFLOW_V_3_0_PLUS:
            raise AirflowOptionalProviderFeatureException(
                "Azure auth manager is only compatible with Airflow versions >= 3.0.0"
            )
        self.tenant_id = _get_required_setting(CONF_TENANT_ID_KEY)
        self.client_id = _get_required_setting(CONF_CLIENT_ID_KEY)
        self.client_secret = _get_required_setting(CONF_CLIENT_SECRET_KEY)
        self.group_role_mapping = _load_json_mapping(CONF_GROUP_ROLE_MAPPING_KEY)
        self.role_permission_mapping = _load_json_mapping(CONF_ROLE_PERMISSION_MAPPING_KEY)
        self.group_team_mapping = _load_json_mapping(CONF_GROUP_TEAM_MAPPING_KEY)
        _validate_role_permission_mapping(self.role_permission_mapping)
        _validate_str_mapping(CONF_GROUP_ROLE_MAPPING_KEY, self.group_role_mapping)
        _validate_str_mapping(CONF_GROUP_TEAM_MAPPING_KEY, self.group_team_mapping)

    def serialize_user(self, user: AzureAuthManagerUser) -> dict[str, Any]:
        return {
            "user_id": user.get_id(),
            "name": user.get_name(),
            "roles": user.get_roles(),
            "groups": user.get_groups(),
        }

    def deserialize_user(self, token: dict[str, Any]) -> AzureAuthManagerUser:
        return AzureAuthManagerUser(
            user_id=token["user_id"],
            name=token["name"],
            roles=token.get("roles", []),
            groups=token.get("groups", []),
        )

    def get_url_login(self, **kwargs) -> str:
        # To be implemented in Part B (A2-1127, authentication lifecycle)
        raise NotImplementedError("Login is implemented in AzureAuthManager Part B")

    @staticmethod
    def _get_team_name(details: Any) -> str | None:
        return getattr(details, "team_name", None) if details else None

    def _check_team_access(self, details: Any, user: AzureAuthManagerUser) -> bool:
        team_name = self._get_team_name(details)
        if team_name and conf.getboolean("core", "multi_team", fallback=False):
            return self.is_authorized_team(
                method="GET",
                user=user,
                details=TeamDetails(name=team_name),
            )
        return True

    def _is_authorized(
        self,
        *,
        method: ResourceMethod | str,
        resource_type: AzureResource,
        user: AzureAuthManagerUser,
    ) -> bool:
        identities = user.get_roles() or user.get_groups()
        for identity in identities:
            role = self.group_role_mapping.get(identity)
            if role is None:
                continue
            allowed = self.role_permission_mapping.get(role, {}).get(resource_type.value, [])
            if method in allowed:
                return True
        return False

    def is_authorized_configuration(
        self,
        *,
        method: ResourceMethod,
        user: AzureAuthManagerUser,
        details: ConfigurationDetails | None = None,
    ) -> bool:
        return self._is_authorized(method=method, resource_type=AzureResource.CONFIGURATION, user=user)

    def is_authorized_connection(
        self,
        *,
        method: ResourceMethod,
        user: AzureAuthManagerUser,
        details: ConnectionDetails | None = None,
    ) -> bool:
        if not self._check_team_access(details, user):
            return False
        return self._is_authorized(method=method, resource_type=AzureResource.CONNECTION, user=user)

    def is_authorized_dag(
        self,
        *,
        method: ResourceMethod,
        user: AzureAuthManagerUser,
        access_entity: DagAccessEntity | None = None,
        details: DagDetails | None = None,
    ) -> bool:
        if not self._check_team_access(details, user):
            return False
        return self._is_authorized(method=method, resource_type=AzureResource.DAG, user=user)

    def is_authorized_asset(
        self,
        *,
        method: ResourceMethod,
        user: AzureAuthManagerUser,
        details: AssetDetails | None = None,
    ) -> bool:
        return self._is_authorized(method=method, resource_type=AzureResource.ASSET, user=user)

    def is_authorized_asset_alias(
        self,
        *,
        method: ResourceMethod,
        user: AzureAuthManagerUser,
        details: AssetAliasDetails | None = None,
    ) -> bool:
        return self._is_authorized(method=method, resource_type=AzureResource.ASSET_ALIAS, user=user)

    def is_authorized_pool(
        self,
        *,
        method: ResourceMethod,
        user: AzureAuthManagerUser,
        details: PoolDetails | None = None,
    ) -> bool:
        if not self._check_team_access(details, user):
            return False
        return self._is_authorized(method=method, resource_type=AzureResource.POOL, user=user)

    def is_authorized_team(
        self,
        *,
        method: ResourceMethod,
        user: AzureAuthManagerUser,
        details: TeamDetails | None = None,
    ) -> bool:
        if not details or not details.name:
            return False
        return any(self.group_team_mapping.get(group) == details.name for group in user.get_groups())

    def is_authorized_variable(
        self,
        *,
        method: ResourceMethod,
        user: AzureAuthManagerUser,
        details: VariableDetails | None = None,
    ) -> bool:
        if not self._check_team_access(details, user):
            return False
        return self._is_authorized(method=method, resource_type=AzureResource.VARIABLE, user=user)

    def is_authorized_view(
        self,
        *,
        access_view: AccessView,
        user: AzureAuthManagerUser,
        team_name: str | None = None,
    ) -> bool:
        return self._is_authorized(method="GET", resource_type=AzureResource.VIEW, user=user)

    def is_authorized_custom_view(
        self,
        *,
        method: ResourceMethod | str,
        resource_name: str,
        user: AzureAuthManagerUser,
    ) -> bool:
        return self._is_authorized(method=method, resource_type=AzureResource.CUSTOM, user=user)

    def _is_menu_item_authorized(self, menu_item: MenuItem, *, user: AzureAuthManagerUser) -> bool:
        if self._is_authorized(method="MENU", resource_type=AzureResource.MENU, user=user):
            return True

        menu_checks = {
            MenuItem.ASSETS: lambda: self.is_authorized_asset(method="GET", user=user),
            MenuItem.CONFIG: lambda: self.is_authorized_configuration(method="GET", user=user),
            MenuItem.CONNECTIONS: lambda: self.is_authorized_connection(method="GET", user=user),
            MenuItem.DAGS: lambda: self.is_authorized_dag(method="GET", user=user),
            MenuItem.POOLS: lambda: self.is_authorized_pool(method="GET", user=user),
            MenuItem.VARIABLES: lambda: self.is_authorized_variable(method="GET", user=user),
        }
        check = menu_checks.get(menu_item)
        if check is not None:
            return check()
        return self.is_authorized_view(access_view=menu_item, user=user)  # type: ignore[arg-type]

    def filter_authorized_menu_items(
        self, menu_items: list[MenuItem], *, user: AzureAuthManagerUser
    ) -> list[MenuItem]:
        return [item for item in menu_items if self._is_menu_item_authorized(item, user=user)]
