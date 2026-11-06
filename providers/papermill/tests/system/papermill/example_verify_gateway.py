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
"""
Run a notebook with Papermill on a kernel behind a Jupyter Server / Kernel Gateway
over HTTPS + WSS, then verify the output.

Needs a connection whose host starts with ``https://`` (so ``KernelHook`` picks gateway mode), e.g.:

    export AIRFLOW_CONN_JUPYTER_GATEWAY_DEFAULT='{
        "conn_type": "jupyter_kernel",
        "host": "https://localhost:8888",
        "password": "<jupyter token>",
        "extra": {"ca_certs": "/full/path/to/cert.pem"}
    }'
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

import scrapbook as sb

from airflow import DAG

try:
    from airflow.sdk import task
except ImportError:
    # Airflow 2 path
    from airflow.decorators import task  # type: ignore[attr-defined,no-redef]
from airflow.providers.papermill.operators.papermill import PapermillOperator

START_DATE = datetime(2021, 1, 1)
DAGRUN_TIMEOUT = timedelta(minutes=60)
ENV_ID = os.environ.get("SYSTEM_TESTS_ENV_ID")
DAG_ID = "example_papermill_operator_verify_gateway"
KERNEL_CONN_ID = os.environ.get("PAPERMILL_GATEWAY_CONN_ID", "jupyter_gateway_default")

INPUT_NB = os.path.join(os.path.dirname(os.path.realpath(__file__)), "input_notebook_gateway.ipynb")
OUTPUT_NB = "/tmp/out-gateway-{{ run_id }}.ipynb"


# [START howto_verify_operator_papermill_gateway_kernel]
@task
def check_notebook(output_notebook, logical_date):
    """Verify the message the notebook saved with scrapbook."""
    notebook = sb.read_notebook(output_notebook)
    scraps = notebook.scraps

    message = scraps["message"].data
    print(f"Message in notebook: {message!r}")
    print(f"Executed on kernel host={scraps['kernel_host'].data} pid={scraps['kernel_pid'].data}")

    expected = f"Ran from Airflow at {logical_date}!"
    if message != expected:
        raise ValueError(f"Unexpected message: {message!r}, expected {expected!r}")


with DAG(
    dag_id=DAG_ID,
    schedule="@once",
    start_date=START_DATE,
    dagrun_timeout=DAGRUN_TIMEOUT,
    catchup=False,
    tags=["example", "papermill"],
) as dag:
    run_this = PapermillOperator(
        task_id="run_example_notebook_on_gateway",
        input_nb=INPUT_NB,
        output_nb=OUTPUT_NB,
        parameters={"msgs": "Ran from Airflow at {{ logical_date }}!"},
        kernel_name="python3",
        kernel_conn_id=KERNEL_CONN_ID,
    )

    run_this >> check_notebook(output_notebook=OUTPUT_NB, logical_date="{{ logical_date }}")
# [END howto_verify_operator_papermill_gateway_kernel]

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example DAG with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)
