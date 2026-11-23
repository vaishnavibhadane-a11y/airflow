from datetime import datetime
import pytest

from airflow.jobs.job import Job
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.models.dag import DagModel
from airflow.models.dagrun import DagRun
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils import timezone
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunType
from tests_common.test_utils.mock_executor import MockExecutor


class TestPausedDagStallRepro:
    """Reproduction suite for Issue #71381."""

    @pytest.fixture(autouse=True)
    def setup_attrs(self):
        self.null_exec = MockExecutor()
        yield
        self.null_exec = None

    def test_reproduce_paused_dag_stalls_downstream_tasks(self, dag_maker, session):
        """
        Proof of Bug #71381:
        When a DAG is paused mid-run, already-running DagRuns stall because
        subsequent tasks (task2) are never scheduled or queued by the scheduler.
        """
        # 1. Create DAG with sequential dependency: task1 >> task2
        with dag_maker(dag_id="test_paused_stall_71381", schedule=None) as dag:
            t1 = EmptyOperator(task_id="task1")
            t2 = EmptyOperator(task_id="task2")
            t1 >> t2

        # 2. Start a DagRun
        dr = dag_maker.create_dagrun(
            run_type=DagRunType.MANUAL,
            state=DagRunState.RUNNING,
            logical_date=timezone.datetime(2025, 1, 1),
            data_interval=(timezone.datetime(2025, 1, 1), timezone.datetime(2025, 1, 2)),
            run_after=timezone.datetime(2025, 1, 2),
            start_date=timezone.datetime(2025, 1, 1),
        )

        # 3. Simulate task1 completing successfully
        ti_1 = dr.get_task_instance(task_id="task1", session=session)
        ti_1.set_state(TaskInstanceState.SUCCESS, session=session)

        # 4. Operator pauses the DAG mid-flight
        dm = DagModel.get_dagmodel(dag.dag_id, session=session)
        dm.is_paused = True
        session.flush()

        # 5. Run the Airflow Scheduler loop
        scheduler_job = Job()
        job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])
        job_runner._do_scheduling(session)
        session.flush()

        # 6. Check state of downstream task2
        ti_2 = dr.get_task_instance(task_id="task2", session=session)
        ti_2.refresh_from_db(session=session)


        # EXPECTATION: task2 should be scheduled or queued so the in-flight run completes.
        # BUG: On current buggy codebase, ti_2.state remains None / unscheduled because DAG is paused.
        assert ti_2.state in (
            TaskInstanceState.SCHEDULED,
            TaskInstanceState.QUEUED,
            TaskInstanceState.RUNNING,
            TaskInstanceState.SUCCESS,
        ), (
            f"BUG #71381: Downstream task stalled with state {ti_2.state}"
        )
        
