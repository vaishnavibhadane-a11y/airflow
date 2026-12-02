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
Regression tests for migration 0094 (e812941398f4).

These tests focus on the defensive NULL-callback path: legacy MySQL
deployments that ran the original (buggy) 0080 left ``deadline.callback``
rows as NULL. 0094 must heal those rows instead of crashing on
``json.loads(None)``.
"""

from __future__ import annotations

import importlib.util
import json
import uuid
from pathlib import Path

import pytest
import sqlalchemy as sa

from airflow import settings
from airflow.serialization.serialized_objects import BaseSerialization

from tests_common.test_utils.paths import AIRFLOW_CORE_SOURCES_PATH

_MIGRATION_PATH = (
    Path(AIRFLOW_CORE_SOURCES_PATH)
    / "airflow/migrations/versions/0094_3_2_0_replace_deadline_inline_callback_with_fkey.py"
)
_spec = importlib.util.spec_from_file_location("migration_0094", _MIGRATION_PATH)
_migration = importlib.util.module_from_spec(_spec)  # type: ignore[arg-type]
_spec.loader.exec_module(_migration)  # type: ignore[union-attr]


# Minimal post-0080 / pre-0094 schema. 0094 adds ``missed`` and ``callback_id``
# itself before invoking ``_upgrade_mysql_sqlite``; we mimic that here so we
# can call the inner helper directly without driving the full alembic chain.
_POST_0080_DDL = [
    """
    CREATE TABLE dag_run (
        id      INTEGER PRIMARY KEY,
        dag_id  TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE deadline (
        id              TEXT    PRIMARY KEY,
        dagrun_id       INTEGER NOT NULL,
        deadline_time   TEXT    NOT NULL,
        callback        TEXT,
        callback_state  TEXT,
        trigger_id      INTEGER,
        callback_id     TEXT,
        missed          BOOLEAN
    )
    """,
    """
    CREATE TABLE callback (
        id              TEXT    PRIMARY KEY,
        type            TEXT    NOT NULL,
        fetch_method    TEXT    NOT NULL,
        data            TEXT    NOT NULL,
        state           TEXT    NOT NULL,
        priority_weight INTEGER NOT NULL,
        created_at      TEXT    NOT NULL
    )
    """,
]


def _make_engine():
    engine = sa.create_engine("sqlite:///:memory:")
    with engine.connect() as conn:
        for ddl in _POST_0080_DDL:
            conn.execute(sa.text(ddl))
        conn.commit()
    return engine


def _insert_dagrun(conn, dagrun_id: int = 1, dag_id: str = "test_dag"):
    conn.execute(
        sa.text("INSERT INTO dag_run (id, dag_id) VALUES (:id, :dag_id)"),
        {"id": dagrun_id, "dag_id": dag_id},
    )


def _insert_deadline(conn, deadline_id: str, callback, callback_state: str | None = None):
    conn.execute(
        sa.text(
            "INSERT INTO deadline (id, dagrun_id, deadline_time, callback, callback_state)"
            " VALUES (:id, 1, '2025-01-01', :cb, :state)"
        ),
        {"id": deadline_id, "cb": callback, "state": callback_state},
    )


class TestMigration0094NullCallbackRepair:
    """A NULL callback row from a buggy 0080 must not crash 0094's upgrade."""

    def test_null_callback_does_not_crash(self):
        engine = _make_engine()
        # `_upgrade_mysql_sqlite` declares ``id`` as ``sa.Uuid()``; on SQLite the
        # write path emits the hex (no-dash) form. Insert IDs in that same form so
        # the UPDATE in the migration loop matches the row we created.
        deadline_id = uuid.uuid4().hex
        with engine.begin() as conn:
            _insert_dagrun(conn)
            _insert_deadline(conn, deadline_id, callback=None)

        # _upgrade_mysql_sqlite reads from `deadline` and writes to `callback`;
        # it does not depend on alembic's batch_alter_table prelude.
        with engine.begin() as conn:
            _migration._upgrade_mysql_sqlite(conn, batch_size=10)

        with engine.connect() as conn:
            deadline_rows = conn.execute(sa.text("SELECT * FROM deadline")).mappings().all()
            callback_rows = conn.execute(sa.text("SELECT * FROM callback")).mappings().all()

        assert len(deadline_rows) == 1
        assert len(callback_rows) == 1
        assert deadline_rows[0]["callback_id"] == callback_rows[0]["id"]
        assert deadline_rows[0]["missed"] == 0  # SQLite: False -> 0

        cb_data = json.loads(callback_rows[0]["data"])
        assert cb_data == {
            "__type": "dict",
            "__var": {
                "path": "",
                "kwargs": {"__type": "dict", "__var": {}},
                "prefix": "deadline_alerts",
                "dag_id": "test_dag",
            },
        }
        deserialized = BaseSerialization.deserialize(cb_data)
        assert deserialized["path"] == ""
        assert deserialized["kwargs"] == {}
        assert deserialized["dag_id"] == "test_dag"

    def test_mixed_null_and_valid_callbacks(self):
        """A batch with both NULL and well-formed rows must migrate both."""
        engine = _make_engine()
        null_id = uuid.uuid4().hex
        valid_id = uuid.uuid4().hex
        valid_callback = json.dumps(
            {
                "__data__": {"path": "mymodule.cb", "kwargs": {"k": "v"}},
                "__classname__": "airflow.sdk.definitions.deadline.AsyncCallback",
                "__version__": 0,
            }
        )
        with engine.begin() as conn:
            _insert_dagrun(conn)
            _insert_deadline(conn, null_id, callback=None)
            _insert_deadline(conn, valid_id, callback=valid_callback)

        with engine.begin() as conn:
            _migration._upgrade_mysql_sqlite(conn, batch_size=10)

        with engine.connect() as conn:
            rows = (
                conn.execute(
                    sa.text(
                        "SELECT d.id AS deadline_id, c.data"
                        " FROM deadline d JOIN callback c ON d.callback_id = c.id"
                    )
                )
                .mappings()
                .all()
            )

        by_id = {r["deadline_id"]: BaseSerialization.deserialize(json.loads(r["data"])) for r in rows}
        assert by_id[null_id]["path"] == ""
        assert by_id[null_id]["kwargs"] == {}
        assert by_id[valid_id]["path"] == "mymodule.cb"
        assert by_id[valid_id]["kwargs"] == {"k": "v"}


class TestMigration0094ExtendedJsonEncoding:
    """Regression tests for #69980: recursive ExtendedJSON encoding & downgrade decoding."""

    def test_nested_kwargs_and_empty_lists_encode_and_deserialize(self):
        engine = _make_engine()
        deadline_id = uuid.uuid4().hex
        nested_kwargs = {
            "tags": {"env": "prod", "owner": {"team": "data"}},
            "empty_list": [],
            "nested_list": [{"step": 1}, {"step": 2}],
        }
        inline_cb = json.dumps(
            {
                "__data__": {"path": "alerts.notify", "kwargs": nested_kwargs},
                "__classname__": "airflow.sdk.definitions.deadline.AsyncCallback",
                "__version__": 0,
            }
        )
        with engine.begin() as conn:
            _insert_dagrun(conn, dag_id="my_dag")
            _insert_deadline(conn, deadline_id, callback=inline_cb)

        with engine.begin() as conn:
            _migration._upgrade_mysql_sqlite(conn, batch_size=10)

        with engine.connect() as conn:
            row = conn.execute(sa.text("SELECT data FROM callback")).mappings().one()

        raw_data = json.loads(row["data"])
        assert raw_data["__type"] == "dict"
        assert raw_data["__var"]["kwargs"]["__type"] == "dict"
        assert raw_data["__var"]["kwargs"]["__var"]["tags"]["__type"] == "dict"
        assert raw_data["__var"]["kwargs"]["__var"]["tags"]["__var"]["owner"]["__type"] == "dict"
        assert raw_data["__var"]["kwargs"]["__var"]["empty_list"] == []
        assert raw_data["__var"]["kwargs"]["__var"]["nested_list"][0]["__type"] == "dict"

        deserialized = BaseSerialization.deserialize(raw_data)
        assert deserialized == {
            "path": "alerts.notify",
            "kwargs": nested_kwargs,
            "prefix": "deadline_alerts",
            "dag_id": "my_dag",
        }

    def test_downgrade_unwraps_extended_json_and_strips_context(self):
        engine = _make_engine()
        wrapped_deadline_id = uuid.uuid4().hex
        wrapped_cb_id = uuid.uuid4().hex
        unwrapped_deadline_id = uuid.uuid4().hex
        unwrapped_cb_id = uuid.uuid4().hex

        wrapped_payload = _migration._serialize_extended(
            {
                "path": "alerts.notify",
                "kwargs": {
                    "tags": {"env": "prod"},
                    "context": {"dag_run": {"run_id": "manual__1"}},
                },
                "prefix": "deadline_alerts",
                "dag_id": "my_dag",
            }
        )
        # Simulate a legacy pre-fix row where callback.data was stored unwrapped
        legacy_unwrapped_payload = {
            "path": "alerts.legacy",
            "kwargs": {"k": "v", "context": {"dag_run": {}}},
            "prefix": "deadline_alerts",
            "dag_id": "my_dag",
        }

        with engine.begin() as conn:
            _insert_dagrun(conn, dag_id="my_dag")
            conn.execute(
                sa.text(
                    "INSERT INTO callback (id, type, fetch_method, data, state, priority_weight, created_at)"
                    " VALUES (:id, 'triggerer', 'import_path', :data, 'pending', 1, '2025-01-01')"
                ),
                [
                    {"id": wrapped_cb_id, "data": json.dumps(wrapped_payload)},
                    {"id": unwrapped_cb_id, "data": json.dumps(legacy_unwrapped_payload)},
                ],
            )
            conn.execute(
                sa.text(
                    "INSERT INTO deadline (id, dagrun_id, deadline_time, callback, callback_state, callback_id, missed)"
                    " VALUES (:id, 1, '2025-01-01', NULL, NULL, :cb_id, 0)"
                ),
                [
                    {"id": wrapped_deadline_id, "cb_id": wrapped_cb_id},
                    {"id": unwrapped_deadline_id, "cb_id": unwrapped_cb_id},
                ],
            )

        with engine.begin() as conn:
            _migration._downgrade_mysql_sqlite(conn, batch_size=10)

        with engine.connect() as conn:
            rows = conn.execute(sa.text("SELECT id, callback, callback_id FROM deadline")).mappings().all()

        by_id = {r["id"]: r for r in rows}
        assert by_id[wrapped_deadline_id]["callback_id"] is None
        assert json.loads(by_id[wrapped_deadline_id]["callback"]) == {
            "__data__": {"path": "alerts.notify", "kwargs": {"tags": {"env": "prod"}}},
            "__classname__": "airflow.sdk.definitions.deadline.AsyncCallback",
            "__version__": 0,
        }
        assert json.loads(by_id[unwrapped_deadline_id]["callback"]) == {
            "__data__": {"path": "alerts.legacy", "kwargs": {"k": "v"}},
            "__classname__": "airflow.sdk.definitions.deadline.AsyncCallback",
            "__version__": 0,
        }


@pytest.mark.db_test
class TestMigration0094PostgresEncoding:
    """PostgreSQL-backed tests exercising pg_temp.encode_extended/decode_extended and CTEs."""

    @staticmethod
    def _create_pg_temp_tables(conn):
        conn.execute(
            sa.text(
                """
                CREATE TEMP TABLE dag_run (
                    id      INTEGER PRIMARY KEY,
                    dag_id  TEXT NOT NULL
                ) ON COMMIT DROP;

                CREATE TEMP TABLE deadline (
                    id              UUID PRIMARY KEY,
                    dagrun_id       INTEGER NOT NULL,
                    deadline_time   TIMESTAMPTZ NOT NULL,
                    callback        JSON,
                    callback_state  VARCHAR(20),
                    trigger_id      INTEGER,
                    callback_id     UUID,
                    missed          BOOLEAN
                ) ON COMMIT DROP;

                CREATE TEMP TABLE callback (
                    id              UUID PRIMARY KEY,
                    type            VARCHAR(20) NOT NULL,
                    fetch_method    VARCHAR(20) NOT NULL,
                    data            JSON NOT NULL,
                    state           VARCHAR(10) NOT NULL,
                    priority_weight INTEGER NOT NULL,
                    created_at      TIMESTAMPTZ NOT NULL
                ) ON COMMIT DROP;
                """
            )
        )

    @pytest.mark.backend("postgres")
    def test_upgrade_postgresql_encodes_nested_kwargs_and_empty_lists(self):
        null_id = str(uuid.uuid4())
        empty_kw_id = str(uuid.uuid4())
        nested_id = str(uuid.uuid4())
        nested_kwargs = {
            "tags": {"env": "prod", "owner": {"team": "data"}},
            "empty_list": [],
            "nested_list": [{"step": 1}, {"step": 2}],
        }

        with settings.engine.begin() as conn:
            self._create_pg_temp_tables(conn)
            conn.execute(sa.text("INSERT INTO dag_run (id, dag_id) VALUES (1, 'pg_dag')"))
            conn.execute(
                sa.text(
                    "INSERT INTO deadline (id, dagrun_id, deadline_time, callback, callback_state)"
                    " VALUES (:id, 1, '2025-01-01T00:00:00Z', CAST(:cb AS json), :state)"
                ),
                [
                    {"id": null_id, "cb": None, "state": None},
                    {
                        "id": empty_kw_id,
                        "cb": json.dumps(
                            {
                                "__data__": {"path": "alerts.empty", "kwargs": {}},
                                "__classname__": "airflow.sdk.definitions.deadline.AsyncCallback",
                                "__version__": 0,
                            }
                        ),
                        "state": "pending",
                    },
                    {
                        "id": nested_id,
                        "cb": json.dumps(
                            {
                                "__data__": {"path": "alerts.nested", "kwargs": nested_kwargs},
                                "__classname__": "airflow.sdk.definitions.deadline.AsyncCallback",
                                "__version__": 0,
                            }
                        ),
                        "state": "queued",
                    },
                ],
            )

            # batch_size=2 forces both the main loop and final-batch execution paths
            _migration._upgrade_postgresql(conn, batch_size=2)

            rows = (
                conn.execute(
                    sa.text(
                        "SELECT d.id::text AS deadline_id, d.missed, c.data"
                        " FROM deadline d JOIN callback c ON d.callback_id = c.id"
                    )
                )
                .mappings()
                .all()
            )

        by_id = {r["deadline_id"]: r for r in rows}
        assert len(by_id) == 3
        assert by_id[null_id]["missed"] is False

        nested_raw = by_id[nested_id]["data"]
        if isinstance(nested_raw, str):
            nested_raw = json.loads(nested_raw)
        assert nested_raw["__type"] == "dict"
        assert nested_raw["__var"]["kwargs"]["__type"] == "dict"
        assert nested_raw["__var"]["kwargs"]["__var"]["tags"]["__type"] == "dict"
        assert nested_raw["__var"]["kwargs"]["__var"]["tags"]["__var"]["owner"]["__type"] == "dict"
        assert nested_raw["__var"]["kwargs"]["__var"]["empty_list"] == []
        assert nested_raw["__var"]["kwargs"]["__var"]["nested_list"][0]["__type"] == "dict"

        assert BaseSerialization.deserialize(nested_raw) == {
            "path": "alerts.nested",
            "kwargs": nested_kwargs,
            "prefix": "deadline_alerts",
            "dag_id": "pg_dag",
        }
        empty_raw = by_id[empty_kw_id]["data"]
        if isinstance(empty_raw, str):
            empty_raw = json.loads(empty_raw)
        assert BaseSerialization.deserialize(empty_raw) == {
            "path": "alerts.empty",
            "kwargs": {},
            "prefix": "deadline_alerts",
            "dag_id": "pg_dag",
        }

    @pytest.mark.backend("postgres")
    def test_downgrade_postgresql_unwraps_and_strips_context(self):
        wrapped_deadline_id = str(uuid.uuid4())
        wrapped_cb_id = str(uuid.uuid4())
        unwrapped_deadline_id = str(uuid.uuid4())
        unwrapped_cb_id = str(uuid.uuid4())
        third_deadline_id = str(uuid.uuid4())
        third_cb_id = str(uuid.uuid4())

        wrapped_payload = _migration._serialize_extended(
            {
                "path": "alerts.notify",
                "kwargs": {
                    "tags": {"env": "prod"},
                    "context": {"dag_run": {"run_id": "manual__1"}},
                },
                "prefix": "deadline_alerts",
                "dag_id": "pg_dag",
            }
        )
        legacy_unwrapped_payload = {
            "path": "alerts.legacy",
            "kwargs": {"k": "v", "context": {"dag_run": {}}},
            "prefix": "deadline_alerts",
            "dag_id": "pg_dag",
        }
        third_payload = _migration._serialize_extended(
            {
                "path": "alerts.third",
                "kwargs": {"items": [{"a": 1}], "context": "strip_me"},
                "prefix": "deadline_alerts",
                "dag_id": "pg_dag",
            }
        )

        with settings.engine.begin() as conn:
            self._create_pg_temp_tables(conn)
            conn.execute(sa.text("INSERT INTO dag_run (id, dag_id) VALUES (1, 'pg_dag')"))
            conn.execute(
                sa.text(
                    "INSERT INTO callback (id, type, fetch_method, data, state, priority_weight, created_at)"
                    " VALUES (:id, 'triggerer', 'import_path', CAST(:data AS json), 'pending', 1, '2025-01-01T00:00:00Z')"
                ),
                [
                    {"id": wrapped_cb_id, "data": json.dumps(wrapped_payload)},
                    {"id": unwrapped_cb_id, "data": json.dumps(legacy_unwrapped_payload)},
                    {"id": third_cb_id, "data": json.dumps(third_payload)},
                ],
            )
            conn.execute(
                sa.text(
                    "INSERT INTO deadline (id, dagrun_id, deadline_time, callback, callback_state, callback_id, missed)"
                    " VALUES (:id, 1, '2025-01-01T00:00:00Z', NULL, NULL, :cb_id, FALSE)"
                ),
                [
                    {"id": wrapped_deadline_id, "cb_id": wrapped_cb_id},
                    {"id": unwrapped_deadline_id, "cb_id": unwrapped_cb_id},
                    {"id": third_deadline_id, "cb_id": third_cb_id},
                ],
            )

            # batch_size=2 exercises both the windowed batch UPDATE and final-batch UPDATE
            _migration._downgrade_postgresql(conn, batch_size=2)

            rows = (
                conn.execute(sa.text("SELECT id::text AS id, callback, callback_id FROM deadline"))
                .mappings()
                .all()
            )

        by_id = {r["id"]: r for r in rows}
        assert by_id[wrapped_deadline_id]["callback_id"] is None
        cb1 = by_id[wrapped_deadline_id]["callback"]
        cb2 = by_id[unwrapped_deadline_id]["callback"]
        cb3 = by_id[third_deadline_id]["callback"]
        if isinstance(cb1, str):
            cb1 = json.loads(cb1)
        if isinstance(cb2, str):
            cb2 = json.loads(cb2)
        if isinstance(cb3, str):
            cb3 = json.loads(cb3)

        assert cb1 == {
            "__data__": {"path": "alerts.notify", "kwargs": {"tags": {"env": "prod"}}},
            "__classname__": "airflow.sdk.definitions.deadline.AsyncCallback",
            "__version__": 0,
        }
        assert cb2 == {
            "__data__": {"path": "alerts.legacy", "kwargs": {"k": "v"}},
            "__classname__": "airflow.sdk.definitions.deadline.AsyncCallback",
            "__version__": 0,
        }
        assert cb3 == {
            "__data__": {"path": "alerts.third", "kwargs": {"items": [{"a": 1}]}},
            "__classname__": "airflow.sdk.definitions.deadline.AsyncCallback",
            "__version__": 0,
        }
