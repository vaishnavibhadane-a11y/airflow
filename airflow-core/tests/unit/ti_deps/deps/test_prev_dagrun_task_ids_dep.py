#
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
from unittest.mock import Mock

import pytest

from airflow._shared.timezones.timezone import convert_to_utc, datetime
from airflow.sdk import DAG, BaseOperator
from airflow.ti_deps.dep_context import DepContext
from airflow.ti_deps.deps.prev_dagrun_task_ids_dep import PrevDagrunTaskIdsDep
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.db import clear_db_runs

pytestmark = pytest.mark.db_test

START_DATE = convert_to_utc(datetime(2016, 1, 1))


class TestPrevDagrunTaskIdsDep:
    def test_passes_when_no_task_ids_are_set(self):
        ti = Mock()
        ti.task.depends_on_previous_task_ids = []

        assert PrevDagrunTaskIdsDep().is_met(ti=ti, dep_context=DepContext())

    def test_passes_when_context_ignores_past_state(self):
        ti = Mock()
        ti.task_depends_on_previous_task_ids = ["load"]

        dep_context = DepContext(ignore_depends_on_past=True)

        assert PrevDagrunTaskIdsDep().is_met(ti=ti, dep_context=dep_context)

    def teardown_method(self):
        clear_db_runs()

    @staticmethod
    def _create_run(scheduler_dag, run_id, logical_date, state):
        return scheduler_dag.create_dagrun(
            run_id=run_id,
            state=state,
            logical_date=logical_date,
            run_type=DagRunType.SCHEDULED,
            data_interval=(logical_date, logical_date),
            run_after=logical_date,
            triggered_by=DagRunTriggeredByType.TEST,
        )

    def _build_waiter_ti(self, session, load_state, *, create_previous_run=True, delete_load_row=False):
        dag = DAG("test_dag", schedule=timedelta(days=1), start_date=START_DATE)
        BaseOperator(task_id="load", dag=dag)
        waiter = BaseOperator(task_id="waiter", dag=dag, depends_on_previous_task_ids=["load"])
        scheduler_dag = sync_dag_to_db(dag)

        if create_previous_run:
            previous_run = self._create_run(scheduler_dag, "previous_run", START_DATE, DagRunState.SUCCESS)
            load_ti = previous_run.get_task_instance("load", session=session)
            if delete_load_row:
                session.delete(load_ti)
            else:
                load_ti.state = load_state
            session.commit()

        current_date = START_DATE + timedelta(days=1)
        current_run = self._create_run(scheduler_dag, "current_run", current_date, DagRunState.RUNNING)
        ti = current_run.get_task_instance("waiter", session=session)
        ti.task = waiter
        return ti

    @pytest.mark.parametrize(
        ("load_state", "expected"),
        [
            pytest.param(TaskInstanceState.SUCCESS, True, id="success"),
            pytest.param(TaskInstanceState.SKIPPED, True, id="skipped"),
            pytest.param(TaskInstanceState.FAILED, False, id="failed"),
            pytest.param(None, False, id="no_state"),
        ],
    )
    def test_depends_on_state_of_listed_task_in_previous_run(
        self, testing_dag_bundle, session, load_state, expected
    ):
        ti = self._build_waiter_ti(session, load_state)

        assert PrevDagrunTaskIdsDep().is_met(ti=ti, dep_context=DepContext(), session=session) is expected

    def test_passes_when_previous_run_has_no_row_for_listed_task(self, testing_dag_bundle, session):
        ti = self._build_waiter_ti(session, None, delete_load_row=True)

        assert PrevDagrunTaskIdsDep().is_met(ti=ti, dep_context=DepContext(), session=session)

    def test_passes_when_there_is_no_previous_run(self, testing_dag_bundle, session):
        ti = self._build_waiter_ti(session, None, create_previous_run=False)

        assert PrevDagrunTaskIdsDep().is_met(ti=ti, dep_context=DepContext(), session=session)
