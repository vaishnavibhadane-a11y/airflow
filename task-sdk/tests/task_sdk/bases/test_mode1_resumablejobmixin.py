from unittest.mock import MagicMock
from airflow.sdk.bases.resumablejobmixin import ResumableJobMixin
from airflow.sdk.bases.operator import BaseOperator

class DummyResumableOperator(ResumableJobMixin, BaseOperator):
    external_id_key = "test_job_id"

    def submit_job(self, context):
        return "job_12345"

    def get_job_status(self, external_id, context):
        return "RUNNING"

    def is_job_active(self, status):
        return status == "RUNNING"

    def is_job_succeeded(self, status):
        return status == "SUCCESS"

    def poll_until_complete(self, external_id, context):
        raise RuntimeError("Task execution crashed during polling!")

    def get_job_result(self, external_id, context):
        return None


def test_mixin_cancels_job_on_task_failed():
    """Verify mixin fetches job ID and calls cancel_job on terminal failure."""
    op = DummyResumableOperator(task_id="test_task")
    op.cancel_job = MagicMock()
    
    mock_store = MagicMock()
    mock_store.get.return_value = "job_12345"
    mock_context = {"task_state_store": mock_store}

    op.on_task_failed(mock_context)

    op.cancel_job.assert_called_once_with("job_12345", mock_context)


def test_mixin_skips_cancellation_when_disabled():
    """Verify cancel_on_failure=False skips cancel_job call."""
    op = DummyResumableOperator(task_id="test_task", cancel_on_failure=False)
    op.cancel_job = MagicMock()

    mock_context = {"task_state_store": MagicMock()}
    op.on_task_failed(mock_context)

    op.cancel_job.assert_not_called()