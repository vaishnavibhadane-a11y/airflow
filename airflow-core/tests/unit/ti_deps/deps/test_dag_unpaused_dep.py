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

from unittest import mock

import pytest
from sqlalchemy.orm.attributes import set_committed_value

from airflow.models import TaskInstance
from airflow.models.dag import DagModel
from airflow.models.dagrun import DagRun
from airflow.serialization.definitions.baseoperator import SerializedBaseOperator
from airflow.ti_deps.deps.dag_unpaused_dep import DagUnpausedDep
from airflow.utils.state import DagRunState

pytestmark = pytest.mark.db_test

def _make_ti():
    task = SerializedBaseOperator(task_id="op")
    return TaskInstance(task=task, dag_version_id=mock.MagicMock())

@mock.patch.object(DagUnpausedDep, "_is_dag_paused")
class TestDagUnpausedDep:
    def test_concurrency_reached(self, mock_is_dag_paused):
        """
        Test paused DAG should fail dependency
        """
        mock_is_dag_paused.return_value = True
        task = SerializedBaseOperator(task_id="op")
        ti = TaskInstance(task=task, dag_version_id=mock.MagicMock())

        assert not DagUnpausedDep().is_met(ti=ti)

    def test_all_conditions_met(self, mock_is_dag_paused):
        """
        Test all conditions met should pass dep
        """
        mock_is_dag_paused.return_value = False
        task = SerializedBaseOperator(task_id="op")
        ti = TaskInstance(task=task, dag_version_id=mock.MagicMock())

        assert DagUnpausedDep().is_met(ti=ti)

class TestDagUnpausedDepLoadedRelationships:
    @pytest.mark.parametrize("is_paused", [True, False])
    def test_is_dag_paused_uses_loaded_dag_model_without_query(self, is_paused):
        """An already-loaded dag_model is read from memory; no query is issued."""
        ti = _make_ti()
        set_committed_value(ti, "dag_model", DagModel(dag_id=ti.dag_id, is_paused=is_paused))
        session = mock.MagicMock()

        assert DagUnpausedDep._is_dag_paused(ti, session) is is_paused
        session.scalar.assert_not_called()

    @pytest.mark.parametrize("is_paused", [True, False])
    def test_is_dag_paused_falls_back_to_query_when_not_loaded(self, is_paused):
        """Without a loaded dag_model, the original is_paused query is used."""
        ti = _make_ti()
        session = mock.MagicMock()
        session.scalar.return_value = is_paused

        assert DagUnpausedDep._is_dag_paused(ti, session) is is_paused
        session.scalar.assert_called_once()

    @mock.patch.object(DagUnpausedDep, "_is_dag_paused")
    def test_running_dag_run_read_from_loaded_relationship(self, mock_is_dag_paused):
        """A loaded RUNNING dag_run short-circuits the dep without querying or checking pause."""
        mock_is_dag_paused.return_value = True 
        ti = _make_ti()
        set_committed_value(ti, "dag_run", DagRun(dag_id=ti.dag_id, state=DagRunState.RUNNING))
        session = mock.MagicMock()

        assert DagUnpausedDep().is_met(ti=ti, session=session)
        session.scalar.assert_not_called()
        mock_is_dag_paused.assert_not_called()

    @pytest.mark.parametrize("is_paused", [True, False])
    def test_no_queries_when_both_relationships_loaded(self, is_paused):
        """With dag_run and dag_model loaded, the dep is answered without any query."""
        ti = _make_ti()
        set_committed_value(ti, "dag_run", DagRun(dag_id=ti.dag_id, state=DagRunState.QUEUED))
        set_committed_value(ti, "dag_model", DagModel(dag_id=ti.dag_id, is_paused=is_paused))
        session = mock.MagicMock()

        assert DagUnpausedDep().is_met(ti=ti, session=session) is not is_paused
        session.scalar.assert_not_called()
    
        