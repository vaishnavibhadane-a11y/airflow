from unittest.mock import Mock
import httpx
from airflowctl.api.operations import TasksOperations, TaskInstancesOperations


class TestTasksOperations:
    def test_list_tasks(self):
        mock_client = Mock()
        expected_response = Mock(spec=httpx.Response)

        mock_client.get.return_value = expected_response

        operations = TasksOperations(client=mock_client)

        response = operations.list(dag_id="example_dag")

        mock_client.get.assert_called_once_with(
            "/dags/example_dag/tasks",
            params={"order_by": "task_id"},
        )

        assert response is expected_response

    def test_get_task(self):
        mock_client = Mock()
        expected_response = Mock(spec=httpx.Response)

        mock_client.get.return_value = expected_response

        operations = TasksOperations(client=mock_client)

        response = operations.get(
            dag_id="example_dag",
            task_id="task_1",
        )

        mock_client.get.assert_called_once_with("/dags/example_dag/tasks/task_1")

        assert response is expected_response


class TestTaskInstancesOperations:
    def test_list_task_instances(self):
        mock_client = Mock()
        expected_response = Mock(spec=httpx.Response)

        mock_client.get.return_value = expected_response

        operations = TaskInstancesOperations(client=mock_client)

        response = operations.list(
            dag_id="example_dag",
            dag_run_id="scheduled__2026-10-30",
        )

        mock_client.get.assert_called_once_with(
            "/dags/example_dag/dagRuns/scheduled__2026-10-30/taskInstances",
            params={
                "limit": 50,
                "offset": 0,
                "order_by": "map_index",
            },
        )

        assert response is expected_response

    def test_get_task_instance(self):
        mock_client = Mock()
        expected_response = Mock(spec=httpx.Response)

        mock_client.get.return_value = expected_response

        operations = TaskInstancesOperations(client=mock_client)

        response = operations.get(
            dag_id="example_dag",
            dag_run_id="scheduled__2026-10-30",
            task_id="task_1",
        )

        mock_client.get.assert_called_once_with(
            "/dags/example_dag/dagRuns/scheduled__2026-10-30/taskInstances/task_1"
        )

        assert response is expected_response
