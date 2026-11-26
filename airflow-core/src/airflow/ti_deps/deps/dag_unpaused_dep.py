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

from sqlalchemy import inspect, select

from airflow.ti_deps.deps.base_ti_dep import BaseTIDep
from airflow.utils.session import provide_session


def _loaded_relationship(ti, name: str):
    """Return ti.<name> if already loaded, else None (never triggers a lazy load)."""
    state = inspect(ti, raiseerr=False)
    if state is None or name in state.unloaded:
        return None
    return getattr(ti, name)


class DagUnpausedDep(BaseTIDep):
    """Determines whether a task's DAG is not paused."""

    NAME = "Dag Not Paused"
    IGNORABLE = True

    @staticmethod
    def _is_dag_paused(ti, session) -> bool:
        """Check if a dag is paused. Extracted to simplify testing."""
        from airflow.models.dag import DagModel

        dag_model = _loaded_relationship(ti, "dag_model")
        if dag_model is not None:
            return dag_model.is_paused
        return session.scalar(select(DagModel.is_paused).where(DagModel.dag_id == ti.dag_id))

    @provide_session
    def _get_dep_statuses(self, ti, dep_context, *, session):
        from sqlalchemy.exc import SQLAlchemyError

        from airflow.models.dagrun import DagRun
        from airflow.utils.state import DagRunState

        # Allow downstream tasks of an in-flight (RUNNING) DagRun to be scheduled even if the DAG is paused
        try:
            dag_run = _loaded_relationship(ti, "dag_run")
            if dag_run is not None:
                dr_state = dag_run.state
            else:
                dr_state = session.scalar(
                    select(DagRun.state).where(DagRun.dag_id == ti.dag_id, DagRun.run_id == ti.run_id)
                )
            if dr_state == DagRunState.RUNNING:
                return
        except SQLAlchemyError:
            self.log.exception(
                "Failed to query DagRun state for %s in DagUnpausedDep; falling back to DAG pause check.", ti
            )

        if self._is_dag_paused(ti, session):
            yield self._failing_status(reason=f"Task's DAG '{ti.dag_id}' is paused.")
