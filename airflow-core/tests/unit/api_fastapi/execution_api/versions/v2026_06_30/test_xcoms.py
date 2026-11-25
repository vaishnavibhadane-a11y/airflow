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
# software distributed under the License is distributed on
# an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from __future__ import annotations

import pytest
from fastapi import Request
from sqlalchemy import select

from airflow.api_fastapi.execution_api.datamodels.token import TIClaims, TIToken
from airflow.api_fastapi.execution_api.security import require_auth
from airflow.models.xcom import XComModel

pytestmark = pytest.mark.db_test


@pytest.fixture
def old_ver_client(client):
    """Client using the execution API version before the XCom POST URL changed."""
    client.headers["Airflow-API-Version"] = "2026-06-30"
    return client


def _authenticate_as(exec_app, ti_id):
    async def _auth(request: Request) -> TIToken:
        return TIToken(id=ti_id, claims=TIClaims(scope="execution"))

    exec_app.dependency_overrides[require_auth] = _auth


def test_xcom_set_with_legacy_url(old_ver_client, exec_app, create_task_instance, session):
    """Older Task SDK clients can still use the original XCom POST URL."""
    ti = create_task_instance()
    session.commit()
    _authenticate_as(exec_app, ti.id)

    response = old_ver_client.post(
        "/execution/xcoms/legacy_dag/legacy_run/legacy_task/legacy_key",
        json='"legacy-value"',
    )

    assert response.status_code == 201

    xcom = session.scalars(select(XComModel).where(XComModel.key == "legacy_key")).one()
    assert xcom.dag_id == ti.dag_id
    assert xcom.run_id == ti.run_id
    assert xcom.task_id == ti.task_id
