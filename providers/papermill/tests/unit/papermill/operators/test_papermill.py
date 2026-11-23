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

from unittest.mock import MagicMock, patch

import pytest

from airflow.providers.papermill.operators.papermill import PapermillOperator
from airflow.utils import timezone

DEFAULT_DATE = timezone.datetime(2021, 1, 1)
TEST_INPUT_URL = "/foo/bar"
TEST_OUTPUT_URL = "/spam/egg"


class TestNoteBook:
    """Test NoteBook object."""

    def test_templated_fields(self):
        from airflow.providers.papermill.operators.papermill import NoteBook

        assert hasattr(NoteBook, "template_fields")
        assert "parameters" in NoteBook.template_fields


class TestPapermillOperator:
    """Test PapermillOperator."""

    def test_mandatory_attributes(self):
        """Test missing Input or Output notebooks."""
        with pytest.raises(ValueError, match="Input notebook is not specified"):
            PapermillOperator(task_id="missing_input_nb", output_nb="foo-bar")

        with pytest.raises(ValueError, match="Output notebook is not specified"):
            PapermillOperator(task_id="missing_input_nb", input_nb="foo-bar")

    @pytest.mark.parametrize(
        ("output_nb_url", "output_as_object"),
        [
            pytest.param(TEST_OUTPUT_URL, False, id="output-as-string"),
            pytest.param(TEST_OUTPUT_URL, True, id="output-as-notebook-object"),
        ],
    )
    @pytest.mark.parametrize(
        ("input_nb_url", "input_as_object"),
        [
            pytest.param(TEST_INPUT_URL, False, id="input-as-string"),
            pytest.param(TEST_INPUT_URL, True, id="input-as-notebook-object"),
        ],
    )
    @patch("airflow.providers.papermill.operators.papermill.pm")
    @patch("airflow.providers.papermill.operators.papermill.PapermillOperator.hook")
    def test_notebooks_objects(
        self,
        mock_papermill,
        mock_hook,
        input_nb_url: str,
        output_nb_url: str,
        input_as_object: bool,
        output_as_object: bool,
    ):
        """Test different type of Input/Output notebooks arguments."""
        from airflow.providers.papermill.operators.papermill import NoteBook, PapermillOperator

        input_nb: NoteBook | str = NoteBook(input_nb_url) if input_as_object else input_nb_url
        output_nb: NoteBook | str = NoteBook(output_nb_url) if output_as_object else output_nb_url

        op = PapermillOperator(task_id="test_notebooks_objects", input_nb=input_nb, output_nb=output_nb)

        op.execute(context={})

        assert op.input_nb.url == TEST_INPUT_URL  # type: ignore
        assert op.output_nb.url == TEST_OUTPUT_URL  # type: ignore

    @patch("airflow.providers.papermill.operators.papermill.pm")
    def test_execute(self, mock_papermill):
        in_nb = "/tmp/does_not_exist"
        out_nb = "/tmp/will_not_exist"
        kernel_name = "python3"
        language_name = "python"
        parameters = {"msg": "hello_world", "train": 1}

        from airflow.providers.papermill.operators.papermill import PapermillOperator

        op = PapermillOperator(
            input_nb=in_nb,
            output_nb=out_nb,
            parameters=parameters,
            task_id="papermill_operator_test",
            kernel_name=kernel_name,
            language_name=language_name,
            dag=None,
        )

        op.execute(context={})

        mock_papermill.execute_notebook.assert_called_once_with(
            in_nb,
            out_nb,
            parameters=parameters,
            kernel_name=kernel_name,
            language=language_name,
            progress_bar=False,
            report_mode=True,
            log_output=False,
            engine_name=None,
        )

    @patch("airflow.providers.papermill.hooks.kernel.KernelHook.get_connection")
    @patch("airflow.providers.papermill.operators.papermill.pm")
    def test_execute_remote_kernel(self, mock_papermill, kernel_hook):
        in_nb = "/tmp/does_not_exist"
        out_nb = "/tmp/will_not_exist"
        kernel_name = "python3"
        language_name = "python"
        parameters = {"msg": "hello_world", "train": 1}
        conn = MagicMock()
        conn.host = "127.0.0.1"
        conn.extra_dejson = {"session_key": "notebooks"}
        kernel_hook.return_value = conn

        from airflow.providers.papermill.operators.papermill import PapermillOperator

        op = PapermillOperator(
            input_nb=in_nb,
            output_nb=out_nb,
            parameters=parameters,
            task_id="papermill_operator_test",
            kernel_name=kernel_name,
            language_name=language_name,
            kernel_conn_id="jupyter_kernel_default",
            dag=None,
        )

        op.execute(context={})

        from airflow.providers.papermill.hooks.kernel import (
            JUPYTER_KERNEL_CONTROL_PORT,
            JUPYTER_KERNEL_HB_PORT,
            JUPYTER_KERNEL_IOPUB_PORT,
            JUPYTER_KERNEL_SHELL_PORT,
            JUPYTER_KERNEL_STDIN_PORT,
            REMOTE_KERNEL_ENGINE,
        )

        mock_papermill.execute_notebook.assert_called_once_with(
            in_nb,
            out_nb,
            parameters=parameters,
            kernel_name=kernel_name,
            language=language_name,
            progress_bar=False,
            report_mode=True,
            log_output=False,
            engine_name=REMOTE_KERNEL_ENGINE,
            kernel_session_key="notebooks",
            kernel_shell_port=JUPYTER_KERNEL_SHELL_PORT,
            kernel_iopub_port=JUPYTER_KERNEL_IOPUB_PORT,
            kernel_stdin_port=JUPYTER_KERNEL_STDIN_PORT,
            kernel_control_port=JUPYTER_KERNEL_CONTROL_PORT,
            kernel_hb_port=JUPYTER_KERNEL_HB_PORT,
            kernel_ip="127.0.0.1",
        )

    @patch("airflow.providers.papermill.hooks.kernel.register_remote_gateway_kernel_engine")
    @patch("airflow.providers.papermill.hooks.kernel.KernelHook.get_connection")
    @patch("airflow.providers.papermill.operators.papermill.pm")
    def test_execute_gateway_kernel(self, mock_papermill, kernel_hook, mock_gateway_register):
        from airflow.providers.papermill.hooks.kernel import (
            REMOTE_GATEWAY_KERNEL_ENGINE,
            GatewayKernelConnection,
        )
        from airflow.providers.papermill.operators.papermill import PapermillOperator

        gateway_connection = GatewayKernelConnection(
            url="https://gateway.example.com",
            token="gateway-token",
            verify_ssl=True,
        )

        # The hook selects gateway mode based on the URL scheme.
        conn = MagicMock()
        conn.host = "https://gateway.example.com"
        conn.extra_dejson = {}
        conn.password = "gateway-token"
        kernel_hook.return_value = conn

        op = PapermillOperator(
            input_nb="/tmp/input.ipynb",
            output_nb="/tmp/output.ipynb",
            parameters={},
            task_id="papermill_gateway_test",
            kernel_name="python3",
            kernel_conn_id="jupyter_kernel_default",
        )

        with patch.object(
            op.hook,
            "get_conn",
            return_value=gateway_connection,
        ):
            op.execute(context={})

        mock_papermill.execute_notebook.assert_called_once_with(
            "/tmp/input.ipynb",
            "/tmp/output.ipynb",
            parameters={},
            kernel_name="python3",
            language=None,
            progress_bar=False,
            report_mode=True,
            log_output=False,
            engine_name=REMOTE_GATEWAY_KERNEL_ENGINE,
            gateway_url="https://gateway.example.com",
            gateway_token="gateway-token",
            gateway_auth_scheme="token",
            gateway_auth_header_key="Authorization",
            gateway_verify_ssl=True,
            gateway_ca_certs=None,
            gateway_client_cert=None,
            gateway_client_key=None,
            gateway_request_timeout=None,
            gateway_connect_timeout=None,
            gateway_kernel_id=None,
            gateway_headers=None,
            gateway_kernels_endpoint="/api/kernels",
        )

    @patch("airflow.providers.papermill.hooks.kernel.register_remote_gateway_kernel_engine")
    @patch("airflow.providers.papermill.hooks.kernel.KernelHook.get_connection")
    @patch("airflow.providers.papermill.operators.papermill.pm")
    def test_execute_gateway_kernel_forwards_custom_kernels_endpoint(
        self, mock_papermill, kernel_hook, mock_gateway_register
    ):
        """The real hook parses the connection, so this covers hook -> operator end to end."""
        from airflow.providers.papermill.operators.papermill import PapermillOperator

        conn = MagicMock()
        conn.host = "https://gateway.example.com"
        conn.port = None
        conn.password = "gateway-token"
        conn.extra_dejson = {"kernels_endpoint": "/custom/kernels"}
        kernel_hook.return_value = conn

        op = PapermillOperator(
            input_nb="/tmp/input.ipynb",
            output_nb="/tmp/output.ipynb",
            task_id="papermill_gateway_endpoint_test",
            kernel_conn_id="jupyter_kernel_default",
        )
        op.execute(context={})

        kwargs = mock_papermill.execute_notebook.call_args.kwargs
        assert kwargs["gateway_kernels_endpoint"] == "/custom/kernels"
        assert kwargs["gateway_url"] == "https://gateway.example.com"
        assert kwargs["gateway_token"] == "gateway-token"

    @patch("airflow.providers.papermill.operators.papermill.pm")
    def test_execute_with_log_output(self, mock_papermill):
        from airflow.providers.papermill.operators.papermill import PapermillOperator

        op = PapermillOperator(
            input_nb="/tmp/in.ipynb",
            output_nb="/tmp/out.ipynb",
            task_id="test_log_output",
            log_output=True,
        )
        op.execute(context={})
        call_kwargs = mock_papermill.execute_notebook.call_args
        assert call_kwargs.kwargs["log_output"] is True

    @pytest.mark.db_test
    def test_render_template(self, create_task_instance_of_operator):
        """Test rendering fields."""
        from airflow.providers.papermill.operators.papermill import PapermillOperator

        ti = create_task_instance_of_operator(
            PapermillOperator,
            input_nb="/tmp/{{ dag.dag_id }}.ipynb",
            output_nb="/tmp/out-{{ dag.dag_id }}.ipynb",
            parameters={"msgs": "dag id is {{ dag.dag_id }}!", "test_dt": "{{ ds }}"},
            kernel_name="{{ params.kernel_name }}",
            language_name="{{ params.language_name }}",
            # Additional parameters for render fields
            params={
                "kernel_name": "python3",
                "language_name": "python",
            },
            # TI Settings
            dag_id="test_render_template",
            task_id="render_dag_test",
        )
        task = ti.render_templates()

        # Test render Input/Output notebook attributes
        assert task.input_nb == "/tmp/test_render_template.ipynb"
        assert task.output_nb == "/tmp/out-test_render_template.ipynb"

        # Test render other templated attributes
        assert task.kernel_name == "python3"
        assert task.language_name == "python"
