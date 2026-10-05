from unittest.mock import MagicMock
import pytest
from airflow.sdk.execution_time.task_runner import _finalize_task_failure
from airflow.sdk.api.datamodels._generated import TaskInstanceState

def test_on_task_failed_called_on_terminal_failure():
    """Verify on_task_failed IS called when should_retry is False (Mode 1 fix)."""
    mock_ti = MagicMock()
    mock_ti.rendered_map_index = None  # Add this line
    mock_operator = MagicMock()
    mock_ti.task = mock_operator
    mock_ti._ti_context_from_server.should_retry = False
    mock_ti._failure_metrics_emitted = True

    mock_context = {"task": mock_operator}

    msg, state = _finalize_task_failure(ti=mock_ti, context=mock_context, log=MagicMock())

    assert state == TaskInstanceState.FAILED
    mock_operator.on_task_failed.assert_called_once_with(mock_context)


def test_on_task_failed_not_called_when_retries_remain():
    """Verify on_task_failed IS NOT called when should_retry is True."""
    mock_ti = MagicMock()
    mock_operator = MagicMock()
    mock_ti.task = mock_operator
    mock_ti._ti_context_from_server.should_retry = True
    mock_ti._failure_metrics_emitted = True

    mock_context = {"task": mock_operator}

    msg, state = _finalize_task_failure(ti=mock_ti, context=mock_context, log=MagicMock())

    assert state == TaskInstanceState.UP_FOR_RETRY
    mock_operator.on_task_failed.assert_not_called()


def test_on_task_failed_exception_does_not_mask_failure():
    """Verify that cleanup errors inside on_task_failed do not suppress the failure state."""
    mock_ti = MagicMock()
    mock_ti.rendered_map_index = None  # Add this line
    mock_operator = MagicMock()
    mock_operator.on_task_failed.side_effect = RuntimeError("Cleanup API failed!")
    mock_ti.task = mock_operator
    mock_ti._ti_context_from_server.should_retry = False
    mock_ti._failure_metrics_emitted = True

    mock_log = MagicMock()
    mock_context = {"task": mock_operator}

    msg, state = _finalize_task_failure(ti=mock_ti, context=mock_context, log=mock_log)

    assert state == TaskInstanceState.FAILED
    mock_log.exception.assert_called_once()