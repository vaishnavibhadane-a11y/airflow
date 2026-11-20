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

import gc
import multiprocessing
import os
import signal
import threading
import time
from multiprocessing import SimpleQueue
from multiprocessing.queues import SimpleQueue as SimpleQueueType
from pathlib import Path
from unittest import mock

import pytest
from kgb import spy_on
from uuid6 import uuid7

from airflow._shared.timezones import timezone
from airflow.executors import workloads
from airflow.executors.base_executor import BaseExecutor, ExecutorConf, get_execution_api_server_url
from airflow.executors.local_executor import LocalExecutor
from airflow.executors.workloads.base import BundleInfo
from airflow.executors.workloads.callback import CallbackDTO
from airflow.executors.workloads.task import TaskInstanceDTO
from airflow.models.callback import CallbackFetchMethod
from airflow.settings import Session
from airflow.utils.state import State

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.markers import skip_if_force_lowest_dependencies_marker

pytestmark = pytest.mark.db_test
_ORIGINAL_THREAD_START = threading.Thread.start

# Mock patching doesn't work across process boundaries with 'spawn' (default on macOS)
# or 'forkserver' (default on Linux with Python 3.14+).
skip_non_fork_mp_start = pytest.mark.skipif(
    multiprocessing.get_start_method() != "fork",
    reason="mock patching in test doesn't work with non-fork multiprocessing start methods",
)


class TestLocalExecutorMpStartMethod:
    @mock.patch("airflow.executors.local_executor.multiprocessing.get_start_method", autospec=True)
    def test_is_mp_using_fork_resolved_per_instance(self, mock_get_start_method):
        """``is_mp_using_fork`` is resolved at ``__init__`` (reflecting any configured start
        method) rather than once at import time."""
        mock_get_start_method.return_value = "fork"
        assert LocalExecutor(parallelism=1).is_mp_using_fork is True

        mock_get_start_method.return_value = "forkserver"
        assert LocalExecutor(parallelism=1).is_mp_using_fork is False


skip_fork_mp_start = pytest.mark.skipif(
    multiprocessing.get_start_method() == "fork",
    reason="tests non-fork (lazy-spawning) behavior",
)


def _make_task_workload():
    """Create a minimal ExecuteTask workload for tests."""
    return workloads.ExecuteTask(
        ti=TaskInstanceDTO(
            id=uuid7(),
            dag_version_id=uuid7(),
            task_id="test_task",
            dag_id="test_dag",
            run_id="test_run",
            try_number=1,
            pool_slots=1,
            queue="default",
            priority_weight=1,
        ),
        dag_rel_path="some/path",
        bundle_info=BundleInfo(name="test_bundle"),
        token="test_token",
        log_path=None,
    )


class TestLocalExecutor:
    """
    When the executor is started, end() must be called before the test finishes.
    Otherwise, subprocesses will remain running, preventing the test from terminating and causing a timeout.
    """

    TEST_SUCCESS_COMMANDS = 5

    def test_sentry_integration(self):
        assert not LocalExecutor.sentry_integration

    def test_is_local_default_value(self):
        assert LocalExecutor.is_local

    def test_supports_multi_team(self):
        assert LocalExecutor.supports_multi_team

    def test_serve_logs_default_value(self):
        assert LocalExecutor.serve_logs

    @skip_non_fork_mp_start
    @mock.patch.object(gc, "unfreeze")
    @mock.patch.object(gc, "freeze")
    def test_executor_worker_spawned(self, mock_freeze, mock_unfreeze):
        executor = LocalExecutor(parallelism=5)
        executor.start()

        mock_freeze.assert_called_once()
        mock_unfreeze.assert_called_once()

        assert len(executor.workers) == 5

        executor.end()

    @skip_fork_mp_start
    @mock.patch.object(gc, "unfreeze")
    @mock.patch.object(gc, "freeze")
    def test_executor_lazy_worker_spawning(self, mock_freeze, mock_unfreeze):
        """On non-fork start methods, workers are spawned lazily and gc.freeze is not called."""
        executor = LocalExecutor(parallelism=3)
        executor.start()

        try:
            # No workers should be pre-spawned
            assert len(executor.workers) == 0
            mock_freeze.assert_not_called()
            mock_unfreeze.assert_not_called()

            # Simulate a queued message so _check_workers spawns one worker on demand
            with executor._unread_messages:
                executor._unread_messages.value = 1
            executor.activity_queue.put(None)  # poison pill so the worker exits cleanly
            executor._check_workers()

            assert len(executor.workers) == 1
            # gc.freeze is still not used for non-fork
            mock_freeze.assert_not_called()
        finally:
            executor.end()

    @skip_non_fork_mp_start
    @mock.patch("airflow.executors.base_executor.BaseExecutor.run_workload")
    def test_execution(self, mock_run_workload):
        success_tis = [
            TaskInstanceDTO(
                id=uuid7(),
                dag_version_id=uuid7(),
                task_id=f"success_{i}",
                dag_id="mydag",
                run_id="run1",
                try_number=1,
                state="queued",
                pool_slots=1,
                queue="default",
                priority_weight=1,
                map_index=-1,
                start_date=timezone.utcnow(),
            )
            for i in range(self.TEST_SUCCESS_COMMANDS)
        ]
        fail_ti = success_tis[0].model_copy(update={"id": uuid7(), "task_id": "failure"})

        # We just mock both styles here, only one will be hit though
        has_failed_once = False

        def fake_run_workload(workload, **kwargs):
            nonlocal has_failed_once
            if workload.ti.id == fail_ti.id and not has_failed_once:
                has_failed_once = True
                raise RuntimeError("fake failure")
            return 0

        mock_run_workload.side_effect = fake_run_workload

        executor = LocalExecutor(parallelism=2)

        with spy_on(executor._spawn_worker) as spawn_worker:
            executor.start()

            assert executor.result_queue.empty()

            for ti in success_tis:
                executor.queue_workload(
                    workloads.ExecuteTask(
                        token="",
                        ti=ti,
                        dag_rel_path="some/path",
                        log_path=None,
                        bundle_info=dict(name="hi", version="hi"),
                    ),
                    session=mock.MagicMock(spec=Session),
                )

            executor.queue_workload(
                workloads.ExecuteTask(
                    token="",
                    ti=fail_ti,
                    dag_rel_path="some/path",
                    log_path=None,
                    bundle_info=dict(name="hi", version="hi"),
                ),
                session=mock.MagicMock(spec=Session),
            )

            # Process queued workloads to trigger worker spawning
            executor._process_workloads(list(executor.queued_tasks.values()))

            executor.end()

            expected = 2
            # Depending on how quickly the tasks run, we might not need to create all the workers we could
            assert 1 <= len(spawn_worker.calls) <= expected

        # By that time Queues are already shutdown so we cannot check if they are empty
        assert len(executor.running) == 0
        assert executor._unread_messages.value == 0

        for ti in success_tis:
            assert executor.event_buffer[ti.key][0] == State.SUCCESS
        assert executor.event_buffer[fail_ti.key][0] == State.FAILED

    @mock.patch("airflow.executors.local_executor.LocalExecutor.sync")
    @mock.patch("airflow.executors.base_executor.BaseExecutor.trigger_tasks")
    @mock.patch("airflow.executors.base_executor.stats.gauge")
    def test_gauge_executor_metrics(self, mock_stats_gauge, mock_trigger_tasks, mock_sync):
        executor = LocalExecutor()
        executor.heartbeat()
        calls = [
            mock.call(
                "executor.open_slots",
                value=mock.ANY,
                tags={"status": "open", "executor_class_name": "LocalExecutor"},
            ),
            mock.call(
                "executor.queued_tasks",
                value=mock.ANY,
                tags={"status": "queued", "executor_class_name": "LocalExecutor"},
            ),
            mock.call(
                "executor.running_tasks",
                value=mock.ANY,
                tags={"status": "running", "executor_class_name": "LocalExecutor"},
            ),
        ]
        mock_stats_gauge.assert_has_calls(calls)

    @skip_if_force_lowest_dependencies_marker
    @pytest.mark.execution_timeout(30)
    def test_clean_stop_on_signal(self):

        executor = LocalExecutor(parallelism=2)
        executor.start()

        # We want to ensure we start a worker process, as we now only create them on demand
        executor._spawn_worker()

        try:
            os.kill(os.getpid(), signal.SIGINT)
        except KeyboardInterrupt:
            pass
        finally:
            executor.end()

    @pytest.mark.parametrize(
        ("conf_values", "expected_server"),
        [
            (
                {
                    ("api", "base_url"): "http://test-server",
                    ("core", "execution_api_server_url"): None,
                },
                "http://test-server/execution/",
            ),
            (
                {
                    ("api", "base_url"): "http://test-server",
                    ("core", "execution_api_server_url"): "http://custom-server/execution/",
                },
                "http://custom-server/execution/",
            ),
            ({}, "http://localhost:8080/execution/"),
            ({("api", "base_url"): "/"}, "http://localhost:8080/execution/"),
            ({("api", "base_url"): "/airflow/"}, "http://localhost:8080/airflow/execution/"),
        ],
        ids=[
            "base_url_fallback",
            "custom_server",
            "no_base_url_no_custom",
            "base_url_no_custom",
            "relative_base_url",
        ],
    )
    @mock.patch("airflow.executors.base_executor.BaseExecutor.run_workload")
    def test_execution_api_server_url_config(self, mock_run_workload, conf_values, expected_server):
        """Test that execution_api_server_url is correctly configured with fallback"""

        with conf_vars(conf_values):
            team_conf = ExecutorConf(team_name=None)
            BaseExecutor.run_workload(_make_task_workload(), server=get_execution_api_server_url(team_conf))

            mock_run_workload.assert_called_once()
            assert mock_run_workload.call_args.kwargs["server"] == expected_server

    @mock.patch("airflow.executors.base_executor.BaseExecutor.run_workload")
    def test_team_and_global_config_isolation(self, mock_run_workload):
        """Test that team-specific and global executors use correct configurations side-by-side"""

        team_name = "ml_team"
        team_server = "http://team-ml-server:8080/execution/"
        default_server = "http://default-server/execution/"

        # Set up global configuration
        config_overrides = {
            ("api", "base_url"): "http://default-server",
            ("core", "execution_api_server_url"): default_server,
        }

        # Use environment variables for team-specific config
        import os

        team_env_key = f"AIRFLOW__{team_name.upper()}___CORE__EXECUTION_API_SERVER_URL"

        with mock.patch.dict(os.environ, {team_env_key: team_server}):
            with conf_vars(config_overrides):
                # Test team-specific config
                team_conf = ExecutorConf(team_name=team_name)
                BaseExecutor.run_workload(
                    _make_task_workload(), server=get_execution_api_server_url(team_conf)
                )

                # Verify team-specific server URL was used
                assert mock_run_workload.call_count == 1
                assert mock_run_workload.call_args.kwargs["server"] == team_server

                mock_run_workload.reset_mock()

                # Test global config (no team)
                global_conf = ExecutorConf(team_name=None)
                BaseExecutor.run_workload(
                    _make_task_workload(), server=get_execution_api_server_url(global_conf)
                )

                # Verify default server URL was used
                assert mock_run_workload.call_count == 1
                assert mock_run_workload.call_args.kwargs["server"] == default_server

    def test_multiple_team_executors_isolation(self):
        """Test that multiple team executors can coexist with isolated resources"""
        team_a_executor = LocalExecutor(parallelism=2, team_name="team_a")
        team_b_executor = LocalExecutor(parallelism=3, team_name="team_b")

        team_a_executor.start()
        team_b_executor.start()

        try:
            # Verify each executor has its own queues
            assert team_a_executor.activity_queue is not team_b_executor.activity_queue
            assert team_a_executor.result_queue is not team_b_executor.result_queue

            # Verify each executor has its own workers dict
            assert team_a_executor.workers is not team_b_executor.workers

            if team_a_executor.is_mp_using_fork:
                # fork pre-spawns all workers at start()
                assert len(team_a_executor.workers) == 2
                assert len(team_b_executor.workers) == 3
            else:
                # forkserver/spawn use lazy spawning
                assert len(team_a_executor.workers) == 0
                assert len(team_b_executor.workers) == 0

            # Verify each executor has its own unread_messages counter
            assert team_a_executor._unread_messages is not team_b_executor._unread_messages

            # Verify each has correct team config
            assert team_a_executor.conf.team_name == "team_a"
            assert team_b_executor.conf.team_name == "team_b"

        finally:
            team_a_executor.end()
            team_b_executor.end()

    def test_global_executor_without_team_name(self):
        """Test that global executor (no team) works correctly"""
        executor = LocalExecutor(parallelism=2)

        # Verify executor has conf but no team name
        assert hasattr(executor, "conf")
        assert executor.conf.team_name is None

        executor.start()

        if executor.is_mp_using_fork:
            assert len(executor.workers) == 2
        else:
            # forkserver/spawn use lazy spawning
            assert len(executor.workers) == 0

        executor.end()


class TestLocalExecutorConnectionTestSupport:
    def test_supports_connection_test_flag_is_true(self):
        executor = LocalExecutor()
        assert executor.supports_connection_test is True


class TestLocalExecutorCallbackSupport:
    CALLBACK_UUID = "12345678-1234-5678-1234-567812345678"
    TEST_TOKEN = "test_token"
    TEST_SERVER = "http://localhost:8080/execution/"

    def test_supports_callbacks_flag_is_true(self):
        executor = LocalExecutor()
        assert executor.supports_callbacks is True

    @skip_non_fork_mp_start
    def test_process_callback_workload_queue_management(self):
        """Test that _process_workloads correctly removes callbacks from queued_callbacks."""
        executor = LocalExecutor(parallelism=1)
        callback_data = CallbackDTO(
            id=self.CALLBACK_UUID,
            fetch_method=CallbackFetchMethod.IMPORT_PATH,
            data={"path": "test.func", "kwargs": {}},
        )
        callback_workload = workloads.ExecuteCallback(
            callback=callback_data,
            dag_rel_path="test.py",
            bundle_info=BundleInfo(name="test_bundle", version="1.0"),
            token="test_token",
            log_path="test.log",
        )

        executor.start()

        try:
            executor.queued_callbacks[callback_workload.key] = callback_workload
            executor._process_workloads([callback_workload])
            assert len(executor.queued_callbacks) == 0
            # We can't easily verify worker execution without running the worker,
            # but we can verify the helper is called via mock

        finally:
            executor.end()

    @mock.patch("airflow.sdk.execution_time.callback_supervisor.supervise_callback", return_value=0)
    def test_execute_workload_calls_supervise_callback(self, mock_supervise_callback):
        callback_data = CallbackDTO(
            id=self.CALLBACK_UUID,
            fetch_method=CallbackFetchMethod.IMPORT_PATH,
            data={"path": "test.module.my_callback", "kwargs": {"arg1": "val1"}},
        )
        callback_workload = workloads.ExecuteCallback(
            callback=callback_data,
            dag_rel_path=Path("test.py"),
            bundle_info=BundleInfo(name="test_bundle", version="1.0"),
            token="test_token",
            log_path="test.log",
        )

        BaseExecutor.run_workload(callback_workload)

        mock_supervise_callback.assert_called_once_with(
            id=self.CALLBACK_UUID,
            callback_path="test.module.my_callback",
            callback_kwargs={"arg1": "val1"},
            dag_rel_path=Path("test.py"),
            log_path="test.log",
            bundle_info=BundleInfo(name="test_bundle", version="1.0"),
            token=TestLocalExecutorCallbackSupport.TEST_TOKEN,
            server=TestLocalExecutorCallbackSupport.TEST_SERVER,
        )

    @mock.patch(
        "airflow.sdk.execution_time.callback_supervisor.supervise_callback",
        side_effect=RuntimeError("Callback subprocess exited with code 1"),
    )
    def test_execute_workload_raises_on_callback_failure(self, mock_supervise_callback):
        callback_data = CallbackDTO(
            id=self.CALLBACK_UUID,
            fetch_method=CallbackFetchMethod.IMPORT_PATH,
            data={"path": "test.module.my_callback", "kwargs": {}},
        )
        callback_workload = workloads.ExecuteCallback(
            callback=callback_data,
            dag_rel_path=Path("test.py"),
            bundle_info=BundleInfo(name="test_bundle", version="1.0"),
            token="test_token",
            log_path="test.log",
        )

        with pytest.raises(RuntimeError, match="Callback subprocess exited with code 1"):
            BaseExecutor.run_workload(callback_workload)

    def test_end_drains_results_while_joining_workers(self):
        executor = LocalExecutor(parallelism=1)
        executor.activity_queue = mock.MagicMock()
        executor.result_queue = mock.MagicMock()
        executor.change_state = mock.MagicMock()

        proc = mock.MagicMock()
        proc.is_alive.side_effect = [True, True, True, False]
        executor.workers = {1234: proc}

        executor.result_queue.empty.side_effect = [True, False, True, True]
        executor.result_queue.get.return_value = ("task_key_1", State.SUCCESS, None)

        executor.end()

        executor.change_state.assert_called_once_with("task_key_1", State.SUCCESS)
        assert proc.join.call_count >= 2
        proc.close.assert_called_once()

    # def test_end_drains_result_queue_to_avoid_join_deadlock(self):
    #     """Verify end() drains a full result_queue pipe so a blocked worker can exit."""

    #     def _blocked_writer_worker(result_q):
    #         payload = "x" * 4096
    #         for i in range(40):
    #             result_q.put((f"key_{i}", State.SUCCESS, payload))

    #     executor = LocalExecutor(parallelism=1)
    #     executor.activity_queue = SimpleQueue()
    #     executor.result_queue = SimpleQueue()
    #     executor.change_state = mock.MagicMock()

    #     proc = multiprocessing.Process(target=_blocked_writer_worker, args=(executor.result_queue,))
    #     proc.start()
    #     executor.workers = {proc.pid: proc}

    #     time.sleep(0.1)

    #     executor.end()

    #     assert not proc.is_alive()
    #     assert executor.change_state.call_count == 40

    def test_end_drains_result_queue_to_avoid_join_deadlock(self):
        """Verify end() drains a full result_queue pipe so a blocked worker can exit."""

        def _blocked_writer_worker(result_q):
            payload = "x" * 4096
            for i in range(40):
                result_q.put((f"key_{i}", State.SUCCESS, payload))

        executor = LocalExecutor(parallelism=1)
        executor.activity_queue = SimpleQueue()
        executor.result_queue = SimpleQueue()
        executor.change_state = mock.MagicMock()

        proc = multiprocessing.Process(target=_blocked_writer_worker, args=(executor.result_queue,))
        proc.start()
        executor.workers = {proc.pid: proc}

        time.sleep(0.1)

        executor.end()

        assert proc._closed
        assert executor.change_state.call_count == 40

    def test_read_results_handles_pipe_errors(self):
        executor = LocalExecutor(parallelism=1)
        executor.result_queue = mock.MagicMock()
        executor.result_queue.empty.return_value = False
        executor.result_queue.get.side_effect = EOFError("Pipe closed")

        executor._read_results()

    def test_terminate_escalates_sigterm_to_sigkill(self):
        executor = LocalExecutor(parallelism=1)
        proc = mock.MagicMock()
        proc.pid = 9999
        proc.is_alive.side_effect = [True, True]
        executor.workers = {9999: proc}

        executor.terminate()

        proc.terminate.assert_called_once()
        proc.kill.assert_called_once()

    def test_end_force_terminates_workers_on_keyboard_interrupt(self):
        executor = LocalExecutor(parallelism=1)
        executor.activity_queue = mock.MagicMock()
        executor.result_queue = mock.MagicMock()
        executor.result_queue.empty.return_value = True

        proc = mock.MagicMock()
        proc.pid = 8888
        proc.is_alive.return_value = True
        proc.join.side_effect = [KeyboardInterrupt(), None, None]
        executor.workers = {8888: proc}

        with pytest.raises(KeyboardInterrupt):
            executor.end()

        proc.terminate.assert_called_once()
        proc.kill.assert_called_once()
        executor.activity_queue.close.assert_called_once()
        executor.result_queue.close.assert_called_once()

    # --- PR #70545 & PR #75086: Runtime dispatch draining, blocked put & rollback ---

    # def test_process_workloads_drains_results_before_put(self):
    #     executor = LocalExecutor(parallelism=1)
    #     executor.start()
    #     try:
    #         call_order = []
    #         workload = _make_task_workload()
    #         executor.queued_tasks[workload.key] = workload

    #         executor._read_results = lambda: call_order.append("read_results")
    #         executor.activity_queue.put = lambda item: call_order.append("put")

    #         executor._process_workloads([workload])

    #         assert call_order == ["read_results", "put"]
    #         assert workload.key not in executor.queued_tasks
    #         assert workload.key in executor.running
    #     finally:
    #         executor.end()

    def test_process_workloads_drains_results_before_put(self):
        executor = LocalExecutor(parallelism=1)
        executor.activity_queue = mock.MagicMock(spec=SimpleQueueType)
        executor._unread_messages = multiprocessing.Value("I", 0)
        executor._check_workers = mock.MagicMock(spec=executor._check_workers)

        call_order = []
        workload = _make_task_workload()
        executor.queued_tasks[workload.key] = workload

        executor._read_results = lambda: call_order.append("read_results")
        executor.activity_queue.put = lambda item: call_order.append("put")

        executor._process_workloads([workload])

        assert call_order == ["read_results", "put"]
        assert workload.key not in executor.queued_tasks

    def test_put_workload_drains_results_while_put_is_blocked(self):
        """A put blocked on a full activity pipe must not stop the result queue from being drained."""
        executor = LocalExecutor(parallelism=1)
        executor.activity_queue = mock.MagicMock(spec=SimpleQueueType)
        executor.workers = {1: mock.Mock(spec=multiprocessing.Process, **{"is_alive.return_value": True})}
        put_started = threading.Event()
        drained_during_put = threading.Event()

        def _put_blocked_until_drained(_workload):
            put_started.set()
            if not drained_during_put.wait(timeout=10):
                raise TimeoutError("result queue was not drained while the put was blocked")

        executor.activity_queue.put.side_effect = _put_blocked_until_drained
        executor._read_results = mock.MagicMock(
            side_effect=lambda: put_started.is_set() and drained_during_put.set()
        )

        executor._put_workload(_make_task_workload())

        assert drained_during_put.is_set()

    def test_put_workload_keeps_draining_until_put_completes_when_interrupted(self):
        """An interruption during a blocked put must not abandon the writer that end() would queue behind."""
        executor = LocalExecutor(parallelism=1)
        executor.activity_queue = mock.MagicMock(spec=SimpleQueueType)
        executor.workers = {1: mock.Mock(spec=multiprocessing.Process, **{"is_alive.return_value": True})}
        drains = []
        put_finished = threading.Event()

        def _put_blocked_until_drained_twice(_workload):
            deadline = time.monotonic() + 10
            while len(drains) < 2 and time.monotonic() < deadline:
                time.sleep(0.01)
            put_finished.set()

        def _read_results():
            drains.append(None)
            if len(drains) == 1:
                raise SystemExit(1)

        executor.activity_queue.put.side_effect = _put_blocked_until_drained_twice
        executor._read_results = mock.MagicMock(spec=executor._read_results, side_effect=_read_results)

        with pytest.raises(SystemExit):
            executor._put_workload(_make_task_workload())

        assert put_finished.is_set()
        assert len(drains) >= 2

    @mock.patch.object(threading.Thread, "start", autospec=True)
    def test_put_workload_keeps_draining_when_interrupted_while_starting_the_writer(self, mock_start):
        """An interruption raised while the writer is starting must not skip the drain either."""
        executor = LocalExecutor(parallelism=1)
        executor.activity_queue = mock.MagicMock(spec=SimpleQueueType)
        executor.workers = {1: mock.Mock(spec=multiprocessing.Process, **{"is_alive.return_value": True})}
        drains = []
        put_finished = threading.Event()

        def _put_blocked_until_drained(_workload):
            deadline = time.monotonic() + 10
            while not drains and time.monotonic() < deadline:
                time.sleep(0.01)
            put_finished.set()

        executor.activity_queue.put.side_effect = _put_blocked_until_drained
        executor._read_results = mock.MagicMock(
            spec=executor._read_results, side_effect=lambda: drains.append(None)
        )

        def _start_then_interrupt(thread):
            _ORIGINAL_THREAD_START(thread)
            raise SystemExit(1)

        mock_start.side_effect = _start_then_interrupt

        with pytest.raises(SystemExit):
            executor._put_workload(_make_task_workload())

        assert put_finished.is_set()
        assert drains

    def test_put_workload_reraises_interruption_when_no_worker_can_take_the_put(self):
        """Without a live worker the blocked write can never complete, so the interruption is re-raised."""
        executor = LocalExecutor(parallelism=1)
        executor.activity_queue = mock.MagicMock(spec=SimpleQueueType)
        executor.workers = {}
        executor._unread_messages = multiprocessing.Value("I", 0)
        release_put = threading.Event()
        put_done = threading.Event()

        def _put_blocked_until_released(_workload):
            release_put.wait(timeout=10)
            put_done.set()

        executor.activity_queue.put.side_effect = _put_blocked_until_released
        executor._read_results = mock.MagicMock(
            spec=executor._read_results, side_effect=[SystemExit(1), *[None] * 1000]
        )

        try:
            with pytest.raises(SystemExit):
                executor._put_workload(_make_task_workload())
            assert not put_done.is_set()
        finally:
            release_put.set()

    def test_put_workload_returns_put_error(self):
        executor = LocalExecutor(parallelism=1)
        executor.activity_queue = mock.MagicMock(spec=SimpleQueueType)
        error = ValueError("unpicklable")
        executor.activity_queue.put.side_effect = error

        assert executor._put_workload(_make_task_workload()) is error

    @pytest.mark.parametrize(
        ("earlier_dispatches", "still_running"),
        [
            pytest.param(0, False, id="no-earlier-dispatch"),
            pytest.param(1, True, id="earlier-dispatch-still-running"),
        ],
    )
    def test_process_workloads_undoes_dispatch_when_put_fails(self, earlier_dispatches, still_running):
        """A failed put undoes only its own dispatch, so an earlier dispatch of the same key stays running."""
        executor = LocalExecutor(parallelism=1)
        executor.workers = {}
        executor.activity_queue = mock.MagicMock(spec=SimpleQueueType)
        executor.activity_queue.put.side_effect = ValueError("unpicklable")
        executor._read_results = mock.MagicMock(spec=executor._read_results)
        executor._unread_messages = multiprocessing.Value("I", 0)
        executor._check_workers = mock.MagicMock(spec=executor._check_workers)
        workload = _make_task_workload()
        key = workload.key
        executor.queued_tasks[key] = workload
        if earlier_dispatches:
            executor.running.add(key)

        with pytest.raises(ValueError, match="unpicklable"):
            executor._process_workloads([workload])

        assert (key in executor.running) is still_running
        assert executor.queued_tasks[key] is workload
        assert executor._unread_messages.value == 0

    def test_process_workloads_counts_workload_before_put(self):
        """A worker decrements the count when it takes the message, so it must be counted first."""
        executor = LocalExecutor(parallelism=1)
        executor.activity_queue = mock.MagicMock(spec=SimpleQueueType)
        executor._read_results = mock.MagicMock(spec=executor._read_results)
        executor._unread_messages = multiprocessing.Value("I", 0)
        executor._check_workers = mock.MagicMock(spec=executor._check_workers)
        workload = _make_task_workload()
        executor.queued_tasks[workload.key] = workload
        counted_at_put = []
        executor.activity_queue.put.side_effect = lambda _workload: counted_at_put.append(
            executor._unread_messages.value
        )

        executor._process_workloads([workload])

        assert counted_at_put == [1]

    def test_put_workload_spawns_workers_up_to_parallelism_while_one_is_busy(self):
        """A busy worker must not stop more workers from being spawned while a put is blocked."""
        executor = LocalExecutor(parallelism=2)
        executor.activity_queue = mock.MagicMock(spec=SimpleQueueType)
        executor._read_results = mock.MagicMock(spec=executor._read_results)
        busy_worker = mock.Mock(spec=multiprocessing.Process, **{"is_alive.return_value": True})
        executor.workers = {1: busy_worker}
        second_worker_started = threading.Event()

        def _spawn_worker():
            executor.workers = {
                1: busy_worker,
                2: mock.Mock(spec=multiprocessing.Process, **{"is_alive.return_value": True}),
            }
            second_worker_started.set()

        executor._check_workers = mock.MagicMock(spec=executor._check_workers, side_effect=_spawn_worker)
        executor.activity_queue.put.side_effect = lambda _workload: second_worker_started.wait(timeout=10)

        assert executor._put_workload(_make_task_workload()) is None

        assert second_worker_started.is_set()

    def test_put_workload_spawns_a_worker_when_none_is_alive(self):
        """With no live worker the blocked put can never complete, so workers are spawned while it waits."""
        executor = LocalExecutor(parallelism=1)
        executor.activity_queue = mock.MagicMock(spec=SimpleQueueType)
        executor._read_results = mock.MagicMock(spec=executor._read_results)
        executor.workers = {}
        worker_started = threading.Event()

        def _spawn_worker():
            executor.workers = {1: mock.Mock(spec=multiprocessing.Process, **{"is_alive.return_value": True})}
            worker_started.set()

        executor._check_workers = mock.MagicMock(spec=executor._check_workers, side_effect=_spawn_worker)
        executor.activity_queue.put.side_effect = lambda _workload: worker_started.wait(timeout=10)

        assert executor._put_workload(_make_task_workload()) is None

        assert worker_started.is_set()

    def test_process_workloads_registers_running_before_put(self):
        """A result read while the put is in flight is dropped unless the key is already running."""
        executor = LocalExecutor(parallelism=1)
        executor.activity_queue = mock.MagicMock(spec=SimpleQueueType)
        executor._read_results = mock.MagicMock(spec=executor._read_results)
        executor._unread_messages = multiprocessing.Value("I", 0)
        executor._check_workers = mock.MagicMock(spec=executor._check_workers)
        workload = _make_task_workload()
        key = workload.key
        executor.queued_tasks[key] = workload
        running_at_put = []
        executor.activity_queue.put.side_effect = lambda _workload: running_at_put.append(
            key in executor.running
        )

        executor._process_workloads([workload])

        assert running_at_put == [True]
