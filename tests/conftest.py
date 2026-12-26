from __future__ import annotations

import os

import pytest


USER_DB_TEST_ENV = "WD_NOTABILITY_TEST_USER_DB"
TEST_DATABASE = "wd_notability_pytest_unconfigured"
_USER_DB_ENABLED = os.environ.get(USER_DB_TEST_ENV, "").strip() == "1"


def _validate_user_db_opt_in() -> None:
    if not _USER_DB_ENABLED:
        return
    host = os.environ.get("TOOLSDB_HOST", "").strip().lower()
    database = os.environ.get("TOOLSDB_DATABASE", "").strip().lower()
    if host not in {"127.0.0.1", "localhost", "::1"}:
        raise pytest.UsageError(
            f"{USER_DB_TEST_ENV}=1 requires a loopback TOOLSDB_HOST"
        )
    if "test" not in database:
        raise pytest.UsageError(
            f"{USER_DB_TEST_ENV}=1 requires a dedicated test TOOLSDB_DATABASE"
        )


_validate_user_db_opt_in()

# Package imports load the repository .env. Pre-populate user-database settings
# so ordinary test collection cannot inherit a production tunnel from that file.
if not _USER_DB_ENABLED:
    os.environ.update(
        {
            "TOOLSDB_HOST": "127.0.0.1",
            "TOOLSDB_PORT": "1",
            "TOOLSDB_DATABASE": TEST_DATABASE,
            "TOOLSDB_USER": "pytest",
            "TOOLSDB_PASSWORD": "pytest",
            # Builders publish best-effort cache notifications. Unit tests must
            # not inherit the developer's Redis endpoint from .env.
            "WD_NOTABILITY_REDIS_PREFIX": "",
        }
    )


def pytest_collection_modifyitems(config, items) -> None:
    if _USER_DB_ENABLED:
        return
    skip = pytest.mark.skip(
        reason=(
            "requires an explicitly configured isolated user database; set "
            f"{USER_DB_TEST_ENV}=1 with a loopback host and test database"
        )
    )
    for item in items:
        if item.get_closest_marker("user_db") is not None:
            item.add_marker(skip)


@pytest.fixture(autouse=True)
def block_unconfigured_user_database(monkeypatch):
    """Fail immediately if an unmarked test reaches the user database."""
    if _USER_DB_ENABLED:
        yield
        return

    import pymysql

    real_connect = pymysql.connect

    def guarded_connect(*args, **kwargs):
        if kwargs.get("database") == TEST_DATABASE:
            raise AssertionError(
                "User database access is disabled in ordinary pytest runs; "
                "mark the integration test with @pytest.mark.user_db"
            )
        return real_connect(*args, **kwargs)

    monkeypatch.setattr(pymysql, "connect", guarded_connect)
    yield
