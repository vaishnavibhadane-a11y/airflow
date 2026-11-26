
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0.

from __future__ import annotations

from collections.abc import Callable


def suggest_partition_key(
    *,
    partitioned: bool,
    partitioned_at_runtime: bool,
    compute_key: Callable[[], str | None] | None = None,
) -> str | None:
    """Suggest a partition key when automatic selection is supported."""
    if not partitioned or partitioned_at_runtime or compute_key is None:
        return None

    return compute_key()
