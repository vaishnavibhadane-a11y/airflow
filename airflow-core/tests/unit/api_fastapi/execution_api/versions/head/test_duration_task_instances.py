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

from datetime import timedelta
from unittest import mock

import pytest
import time_machine

from airflow._shared.timezones import timezone
from airflow.models.taskinstance import TaskInstance
from airflow.utils.state import TaskInstanceState

TEST_QUEUE = "default"
FROZEN_TIME = "2026-10-16T10:00:00Z"


@pytest.mark.parametrize(
    "scenario",
    ["first_run", "retry", "deferral_resume"],
)
def test_ti_run_emits_queued_duration_metric(client, session, create_task_instance, scenario):
    with time_machine.travel(FROZEN_TIME, tick=False):
        now = timezone.utcnow()
        ti = create_task_instance(state=TaskInstanceState.QUEUED)
        ti.queued_dttm = now - timedelta(seconds=12)
        ti.queue = TEST_QUEUE

        if scenario == "retry":
            ti.try_number = 2
            ti.max_tries = 3
        elif scenario == "deferral_resume":
            ti.next_method = "execute_callback"
            ti.next_kwargs = {"result": "success"}

        session.commit()

        payload = {
            "state": "running",
            "hostname": "test-host",
            "unixname": "test-user",
            "pid": 12345,
            "start_date": now.isoformat(),
        }

        with mock.patch("airflow.api_fastapi.execution_api.routes.task_instances.stats.timing") as mock_timing:
            response = client.patch(f"/execution/task-instances/{ti.id}/run", json=payload)
            assert response.status_code == 200

            mock_timing.assert_called_once()
            metric_name, duration = mock_timing.call_args[0]
            kwargs = mock_timing.call_args[1]

            assert metric_name == "task.queued_duration"
            assert duration.total_seconds() == pytest.approx(12, abs=0.5)
            assert kwargs["tags"]["dag_id"] == ti.dag_id
            assert kwargs["tags"]["task_id"] == ti.task_id
            assert kwargs["tags"]["queue"] == TEST_QUEUE


def test_ti_run_emits_queued_duration_for_start_from_trigger(client, session, create_task_instance):
    queued_dttm = timezone.utcnow() - timedelta(seconds=5)
    ti = create_task_instance(state=TaskInstanceState.QUEUED)
    ti.queued_dttm = queued_dttm
    ti.queue = TEST_QUEUE
    ti.start_from_trigger = True
    ti.next_method = "execute_complete"
    session.commit()

    payload = {
        "state": "running",
        "hostname": "test-host",
        "unixname": "test-user",
        "pid": 12345,
        "start_date": timezone.utcnow().isoformat(),
    }

    with mock.patch("airflow.api_fastapi.execution_api.routes.task_instances.stats.timing") as mock_timing:
        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=payload)
        assert response.status_code == 200

        mock_timing.assert_called_once()
        assert mock_timing.call_args[0][0] == "task.queued_duration"


def test_ti_run_skips_queued_duration_metric_without_queued_dttm(client, session, create_task_instance):
    ti = create_task_instance(state=TaskInstanceState.QUEUED)
    ti.queued_dttm = None
    ti.queue = TEST_QUEUE
    session.commit()

    payload = {
        "state": "running",
        "hostname": "test-host",
        "unixname": "test-user",
        "pid": 12345,
        "start_date": timezone.utcnow().isoformat(),
    }

    with mock.patch("airflow.api_fastapi.execution_api.routes.task_instances.stats.timing") as mock_timing:
        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=payload)
        assert response.status_code == 200
        mock_timing.assert_not_called()


def test_ti_run_skips_queued_duration_metric_on_duplicate_start(client, session, create_task_instance):
    queued_dttm = timezone.utcnow() - timedelta(seconds=10)
    ti = create_task_instance(state=TaskInstanceState.RUNNING)
    ti.queued_dttm = queued_dttm
    ti.hostname = "test-host"
    ti.unixname = "test-user"
    ti.pid = 12345
    ti.queue = TEST_QUEUE
    session.commit()

    payload = {
        "state": "running",
        "hostname": "test-host",
        "unixname": "test-user",
        "pid": 12345,
        "start_date": timezone.utcnow().isoformat(),
    }

    with mock.patch("airflow.api_fastapi.execution_api.routes.task_instances.stats.timing") as mock_timing:
        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=payload)
        assert response.status_code == 200
        mock_timing.assert_not_called()


def test_ti_run_skips_queued_duration_metric_when_the_response_fails(client, session, create_task_instance):
    queued_dttm = timezone.utcnow() - timedelta(seconds=10)
    ti = create_task_instance(state=TaskInstanceState.QUEUED)
    ti.queued_dttm = queued_dttm
    ti.queue = TEST_QUEUE
    session.commit()

    payload = {
        "state": "running",
        "hostname": "test-host",
        "unixname": "test-user",
        "pid": 12345,
        "start_date": timezone.utcnow().isoformat(),
    }

    with (
        mock.patch("airflow.api_fastapi.execution_api.routes.task_instances.stats.timing") as mock_timing,
        mock.patch(
            "airflow.api_fastapi.execution_api.routes.task_instances._is_eligible_to_retry",
            side_effect=RuntimeError("Simulated internal 5xx error"),
        ),
    ):
        try:
            response = client.patch(f"/execution/task-instances/{ti.id}/run", json=payload)
            assert response.status_code >= 500
        except RuntimeError:
            pass
        mock_timing.assert_not_called()


def test_ti_run_queued_duration_metric_is_tagged_with_team_name(client, session, create_task_instance):
    queued_dttm = timezone.utcnow() - timedelta(seconds=10)
    ti = create_task_instance(state=TaskInstanceState.QUEUED)
    ti.queued_dttm = queued_dttm
    ti.queue = TEST_QUEUE
    session.commit()

    payload = {
        "state": "running",
        "hostname": "test-host",
        "unixname": "test-user",
        "pid": 12345,
        "start_date": timezone.utcnow().isoformat(),
    }

    with (
        mock.patch("airflow.api_fastapi.execution_api.routes.task_instances.stats.timing") as mock_timing,
        mock.patch.object(
            TaskInstance,
            "stats_tags",
            new_callable=mock.PropertyMock,
            return_value={"dag_id": ti.dag_id, "task_id": ti.task_id, "team_name": "data-platform"},
        ),
    ):
        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=payload)
        assert response.status_code == 200
        mock_timing.assert_called_once()
        tags = mock_timing.call_args[1]["tags"]
        assert tags.get("team_name") == "data-platform"
        assert tags["queue"] == TEST_QUEUE


def test_ti_run_queued_duration_metric_carries_dag_tags(client, session, create_task_instance):
    queued_dttm = timezone.utcnow() - timedelta(seconds=10)
    ti = create_task_instance(state=TaskInstanceState.QUEUED)
    ti.queued_dttm = queued_dttm
    ti.queue = TEST_QUEUE
    session.commit()

    payload = {
        "state": "running",
        "hostname": "test-host",
        "unixname": "test-user",
        "pid": 12345,
        "start_date": timezone.utcnow().isoformat(),
    }

    with (
        mock.patch("airflow.api_fastapi.execution_api.routes.task_instances.stats.timing") as mock_timing,
        mock.patch.object(
            TaskInstance,
            "stats_tags",
            new_callable=mock.PropertyMock,
            return_value={"dag_id": ti.dag_id, "task_id": ti.task_id, "tag_env": "production"},
        ),
    ):
        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=payload)
        assert response.status_code == 200
        mock_timing.assert_called_once()
        tags = mock_timing.call_args[1]["tags"]
        assert tags["tag_env"] == "production"
        assert tags["queue"] == TEST_QUEUE