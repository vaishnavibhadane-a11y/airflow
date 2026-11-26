from __future__ import annotations
from unittest import mock
import pytest
from airflow.providers.google.cloud.triggers.dataflow import DataflowJobStatusTrigger


TEST_PROJECT_ID = "test-project"
TEST_LOCATION = "us-central1"

class AsyncPager:
    def __init__(self, items):
        self.items = items

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self.items:
            raise StopAsyncIteration
        return self.items.pop(0)


class TestDataflowJobStatusTriggerJobName:

    @pytest.mark.asyncio
    async def test_run_finds_job_by_name(self):
        trigger = DataflowJobStatusTrigger(
            job_id=None,
            job_name="test-job",
            expected_statuses={"JOB_STATE_DONE"},
            project_id=TEST_PROJECT_ID,
            location=TEST_LOCATION,
        )

        mock_job = mock.Mock()
        mock_job.name = "test-job"
        mock_job.id = "job-123"
        mock_job.create_time = mock.Mock()
        mock_job.start_time = mock.Mock()

        mock_status = mock.Mock()
        mock_status.name = "JOB_STATE_DONE"

        with (
            mock.patch.object(
                trigger.async_hook,
                "list_jobs",
                new=mock.AsyncMock(return_value=AsyncPager([mock_job])),
            ) as list_jobs_mock,
            mock.patch.object(
                trigger.async_hook,
                "get_job_status",
                new=mock.AsyncMock(return_value=mock_status),
            ) as get_job_status_mock,
        ):
            event = await trigger.run().__anext__()

        list_jobs_mock.assert_awaited_once_with(
            project_id=TEST_PROJECT_ID,
            location=TEST_LOCATION,
        )

        get_job_status_mock.assert_awaited_once_with(
            job_id="job-123",
            project_id=TEST_PROJECT_ID,
            location=TEST_LOCATION,
        )

        assert event.payload["status"] == "success"

    @pytest.mark.asyncio
    async def test_run_waits_when_job_name_not_found(self):
        trigger = DataflowJobStatusTrigger(
            job_id=None,
            job_name="test-job",
            expected_statuses={"JOB_STATE_DONE"},
            project_id=TEST_PROJECT_ID,
            location=TEST_LOCATION,
        )

        trigger.async_hook.list_jobs = mock.AsyncMock(
            return_value=AsyncPager([])
        )
        trigger.async_hook.get_job_status = mock.AsyncMock()

        with mock.patch("asyncio.sleep", side_effect=Exception("stop")):
            event = await trigger.run().__anext__()

        trigger.async_hook.list_jobs.assert_awaited_once()
        trigger.async_hook.get_job_status.assert_not_awaited()

        assert event.payload["status"] == "error"

    @pytest.mark.asyncio
    async def test_run_selects_newest_job_by_name(self):
        trigger = DataflowJobStatusTrigger(
            job_id=None,
            job_name="test-job",
            expected_statuses={"JOB_STATE_DONE"},
            project_id=TEST_PROJECT_ID,
            location=TEST_LOCATION,
        )

        old_job = mock.Mock()
        old_job.name = "test-job"
        old_job.id = "old-job"
        old_job.create_time = "2026-11-10"

        new_job = mock.Mock()
        new_job.name = "test-job"
        new_job.id = "new-job"
        new_job.create_time = "2026-11-12"

        status = mock.Mock()
        status.name = "JOB_STATE_DONE"

        trigger.async_hook.list_jobs = mock.AsyncMock(
            return_value=AsyncPager([old_job, new_job])
        )
        trigger.async_hook.get_job_status = mock.AsyncMock(
            return_value=status
        )

        event = await trigger.run().__anext__()

        trigger.async_hook.get_job_status.assert_awaited_once_with(
            job_id="new-job",
            project_id=TEST_PROJECT_ID,
            location=TEST_LOCATION,
        )

        assert event.payload["status"] == "success"

    