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

from typing import TYPE_CHECKING

from sqlalchemy import or_, select

from airflow.models.taskinstance import TaskInstance as TI
from airflow.ti_deps.deps.base_ti_dep import BaseTIDep
from airflow.ti_deps.deps.prev_dagrun_dep import (
    _SUCCESSFUL_STATES,
    get_previous_dagrun_to_check,
    is_first_backfill_run,
)
from airflow.utils.session import provide_session

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

class PrevDagrunTaskIdsDep(BaseTIDep):
    """Are the tasks listed in depends_on_previous_task_ids successful in the previous Dag run."""

    NAME = "Previous Dagrun Task Ids State"
    IGNORABLE = True
    IS_TASK_DEP = True

    @provide_session
    def _get_dep_statuses(self, ti, dep_context, *, session: Session):
        if dep_context.ignore_depends_on_past:
            yield self._passing_status(
                reason="The context specified that the state of past DAGs could be ignored."
            )
            return

        task_ids = ti.task.depends_on_previous_task_ids
        if not task_ids:
            yield self._passing_status(reason="The task did not have depends_on_previous_task_ids set.")
            return

        dr = ti.get_dagrun(session=session)
        if is_first_backfill_run(dr, session=session):
            yield self._passing_status(reason="Task instance is first run in a backfill.")
            return

        last_dagrun = get_previous_dagrun_to_check(ti, dr, session=session)
        if last_dagrun is None:
            yield self._passing_status(reason="There is no previous Dag run to check.")
            return

        unsuccessful_task_ids = set(
            session.scalars(
                select(TI.task_id)
                .where(
                    TI.dag_id == last_dagrun.dag_id,
                    TI.run_id == last_dagrun.run_id,
                    TI.task_id.in_(task_ids),
                    or_(TI.state.is_(None), TI.state.not_in(_SUCCESSFUL_STATES)),
                )
                .distinct()
            )
        )

        if unsuccessful_task_ids:
            yield self._failing_status(
                reason=(
                    "depends_on_previous_task_ids is set for this task, but these tasks are not in a "
                    f"successful state in the previous Dag run: {','.join(sorted(unsuccessful_task_ids))}."
                )
            )
            return

        yield self._passing_status(
            reason="All listed tasks in the previous Dag run are in a successful state or did not run."
        )
