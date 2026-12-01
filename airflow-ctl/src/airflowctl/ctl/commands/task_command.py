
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
# software distributed under the License is distributed on
# an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Task-related airflowctl commands."""

from __future__ import annotations

import sys

import rich
from rich.markup import escape

from airflowctl.api.client import NEW_API_CLIENT, ClientKind, provide_api_client
from airflowctl.api.operations import ServerResponseError


@provide_api_client(kind=ClientKind.CLI)
def logs(args, api_client=NEW_API_CLIENT) -> None:
    """Get the logs of a task instance for a given try number."""
    try:
        response = api_client.task_instances.logs(
            dag_id=args.dag_id,
            dag_run_id=args.dag_run_id,
            task_id=args.task_id,
            try_number=args.try_number,
            map_index=args.map_index,
            suppress_error_log=True,
        )
    except ServerResponseError as e:
        if e.response.status_code == 404:
            map_index_part = (
                f" with map index {args.map_index}" if args.map_index >= 0 else ""
            )
            message = (
                f"Task instance logs for task {args.task_id!r}"
                f"{map_index_part} in Dag run {args.dag_run_id!r} "
                f"of Dag {args.dag_id!r} not found"
            )
            rich.print(f"[red]{escape(message)}[/red]")
            sys.exit(1)
        raise

    for entry in response.content:
        print(entry.event if hasattr(entry, "event") else entry)
