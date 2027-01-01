from __future__ import annotations

import os
from typing import Any

from wd_notability.db_env import credentials_from_env, require_env_value


DEFAULT_REPLICA_QUERY_TIMEOUT_SECONDS = max(
    1.0,
    float(os.getenv("WD_NOTABILITY_REPLICA_QUERY_TIMEOUT_SECONDS", "30.0")),
)


def connect_replica(
    pymysql_module: Any,
    *,
    host: str,
    port: int,
    database: str,
    autocommit: bool = True,
    connect_timeout: int | float | None = None,
    read_timeout: int | float | None = None,
    write_timeout: int | float | None = None,
):
    credentials = credentials_from_env(
        "REPLICADB_USER",
        "REPLICADB_PASSWORD",
    )
    host = require_env_value("REPLICADB_HOST")
    port = int(require_env_value("REPLICADB_PORT"))
    kwargs = dict(
        user=credentials.user,
        password=credentials.password,
        host=host,
        port=port,
        database=database,
        charset="utf8mb4",
        autocommit=autocommit,
    )
    query_timeout = DEFAULT_REPLICA_QUERY_TIMEOUT_SECONDS
    kwargs["connect_timeout"] = (
        min(10.0, query_timeout)
        if connect_timeout is None
        else connect_timeout
    )
    kwargs["read_timeout"] = query_timeout if read_timeout is None else read_timeout
    kwargs["write_timeout"] = query_timeout if write_timeout is None else write_timeout
    return pymysql_module.connect(**kwargs)
