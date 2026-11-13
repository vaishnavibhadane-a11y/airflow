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

"""Add event_type to asset_event

Revision ID: 7ce817fb7935
Revises: d2f4e1b3c5a7
Create Date: 2026-11-12 10:58:00.452899

"""

import sqlalchemy as sa
from alembic import op


# revision identifiers, used by Alembic.
revision = "7ce817fb7935"
down_revision = "d2f4e1b3c5a7"
branch_labels = None
depends_on = None


def upgrade():
    """Add event_type column to asset_event."""
    with op.batch_alter_table("asset_event", schema=None) as batch_op:
        batch_op.add_column(
            sa.Column(
                "event_type",
                sa.Enum(
                    "manual",
                    "scheduler",
                    "asset_watcher",
                    name="asseteventtype",
                    native_enum=False,
                    length=32,
                ),
                nullable=True,
            )
        )


def downgrade():
    """Remove event_type column from asset_event."""
    with op.batch_alter_table("asset_event", schema=None) as batch_op:
        batch_op.drop_column("event_type")
