from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

from wd_notability import creations
from wd_notability.creations import _mysql_timestamp_to_epoch_seconds


def test_mysql_timestamp_to_epoch_seconds_accepts_datetime() -> None:
    value = datetime(2026, 8, 1, 1, 2, 3, tzinfo=UTC)

    assert _mysql_timestamp_to_epoch_seconds(value) == 1_785_546_123


def test_mysql_timestamp_to_epoch_seconds_accepts_epoch_like_values() -> None:
    assert _mysql_timestamp_to_epoch_seconds(1_785_546_123) == 1_785_546_123
    assert _mysql_timestamp_to_epoch_seconds(1_785_546_123.9) == 1_785_546_123


def test_bootstrap_revision_creation_cursor_uses_current_replica_max(monkeypatch) -> None:
    monkeypatch.setattr(creations.CREATIONS, "_config", SimpleNamespace(enabled=True))
    events: list[dict[str, object]] = []

    class FakeCursor:
        def execute(self, sql):
            assert "SELECT COALESCE(MAX(rev_id), 0) + 1" in sql
            assert "WHERE rev_parent_id = 0" in sql

        def fetchone(self):
            return (1234,)

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            return None

    monkeypatch.setattr(creations.CREATIONS, "_connect_replica", lambda: FakeConnection())
    monkeypatch.setattr(creations, "emit_sql_event", lambda **event: events.append(event))

    assert creations.CREATIONS.bootstrap_revision_creation_cursor() == 1234
    assert [event["event"] for event in events] == ["start", "finish", "start", "finish"]
    assert events[2]["extra"]["phase"] == "bootstrap_creation_cursor"


def test_creation_replica_connection_uses_timeouts(monkeypatch) -> None:
    monkeypatch.setattr(creations.CREATIONS, "_config", SimpleNamespace(enabled=True, host="replica", port=3306, database="db"))

    captured: dict[str, object] = {}

    def fake_connect_replica(pymysql_module, **kwargs):  # noqa: ANN001
        captured["pymysql_module"] = pymysql_module
        captured.update(kwargs)

        class FakeConn:
            pass

        return FakeConn()

    monkeypatch.setattr(creations, "connect_replica", fake_connect_replica)

    conn = creations.CREATIONS._connect_replica()

    assert conn.__class__.__name__ == "FakeConn"
    assert captured["host"] == "replica"
    assert captured["port"] == 3306
    assert captured["database"] == "db"
    assert captured["connect_timeout"] == min(10.0, creations.CreationStore.REPLICA_QUERY_TIMEOUT_SECONDS)
    assert captured["read_timeout"] == creations.CreationStore.REPLICA_QUERY_TIMEOUT_SECONDS
    assert captured["write_timeout"] == creations.CreationStore.REPLICA_QUERY_TIMEOUT_SECONDS


def test_fetch_creation_metadata_from_revisions_emits_audit(monkeypatch) -> None:
    monkeypatch.setattr(creations.CREATIONS, "_config", SimpleNamespace(enabled=True))

    events: list[dict[str, object]] = []
    monkeypatch.setattr(creations, "emit_sql_event", lambda **kwargs: events.append(kwargs))

    class FakeCursor:
        def mogrify(self, sql, params):  # noqa: ANN001
            return f"rendered({params[0]}, {params[1]})"

        def execute(self, sql, params):  # noqa: ANN001
            self.sql = sql
            self.params = params

        def fetchall(self):
            return [
                (12, "Q1", 34, "20260815010203"),
                (11, "not-a-qid", 35, "20260815010204"),
            ]

    class FakeConn:
        def __init__(self):
            self.cursor_obj = FakeCursor()
            self.closed = False

        def cursor(self):
            return self.cursor_obj

        def close(self):
            self.closed = True

    fake_conn = FakeConn()
    monkeypatch.setattr(creations.CREATIONS, "_connect_replica", lambda: fake_conn)

    rows, last_rev_id = creations.CREATIONS.fetch_creation_metadata_from_revisions(start_rev_id=99, limit=2)

    assert last_rev_id == 11
    assert [row.qid for row in rows] == ["Q1"]
    assert [event["event"] for event in events] == ["start", "finish", "start", "finish"]
    assert events[0]["operation"] == "replica_connect"
    assert events[1]["operation"] == "replica_connect"
    assert events[0]["database"] == "replica"
    assert events[2]["database"] == "replica"
    assert events[2]["sql"] == "rendered(99, 2)"
    assert events[2]["extra"] == {
        "worker": "recent_changes",
        "task": "revision_creation.backfill",
        "phase": "fetch_creation_metadata_from_revisions",
        "params": [99, 2],
    }
    assert events[3]["result_count"] == 2


def test_fetch_creation_metadata_from_revisions_logs_connection_failure(monkeypatch) -> None:
    monkeypatch.setattr(creations.CREATIONS, "_config", SimpleNamespace(enabled=True))

    events: list[dict[str, object]] = []
    monkeypatch.setattr(creations, "emit_sql_event", lambda **kwargs: events.append(kwargs))

    def fail_connect_replica():
        raise RuntimeError("replica unavailable")

    monkeypatch.setattr(creations.CREATIONS, "_connect_replica", fail_connect_replica)

    try:
        creations.CREATIONS.fetch_creation_metadata_from_revisions(start_rev_id=99, limit=1)
    except RuntimeError as exc:
        assert str(exc) == "replica unavailable"
    else:  # pragma: no cover - defensive
        raise AssertionError("expected connection failure")

    assert [event["event"] for event in events] == ["start", "error"]
    assert [event["operation"] for event in events] == ["replica_connect", "replica_connect"]
    assert events[0]["database"] == "replica"
    assert isinstance(events[1]["error"], RuntimeError)
    assert str(events[1]["error"]) == "replica unavailable"


def test_fetch_actor_metadata_uses_replica_and_audits(monkeypatch) -> None:
    monkeypatch.setattr(creations.CREATIONS, "_config", SimpleNamespace(enabled=True))

    events: list[dict[str, object]] = []
    monkeypatch.setattr(creations, "emit_sql_event", lambda **kwargs: events.append(kwargs))

    class FakeCursor:
        def mogrify(self, sql, params):  # noqa: ANN001
            return f"rendered({params[0]})"

        def execute(self, sql, params):  # noqa: ANN001
            self.sql = sql
            self.params = params

        def fetchall(self):
            return [(1, "Alice"), (2, b"Bob")]

    class FakeConn:
        def __init__(self):
            self.cursor_obj = FakeCursor()

        def cursor(self):
            return self.cursor_obj

        def close(self):
            return None

    fake_conn = FakeConn()
    monkeypatch.setattr(creations.CREATIONS, "_connect_replica", lambda: fake_conn)

    rows = creations.CREATIONS.fetch_actor_metadata_from_ids([1, 2])
    assert rows == [
        creations.ActorMetadata(actor_id=1, actor_name="Alice"),
        creations.ActorMetadata(actor_id=2, actor_name="Bob"),
    ]
    assert [event["event"] for event in events] == ["start", "finish", "start", "finish"]
    assert events[2]["sql"] == "rendered(1)"
    assert events[2]["extra"]["task"] == "recent_changes.actor_backfill"
    assert events[2]["extra"]["phase"] == "fetch_actor_metadata_from_ids"

    events.clear()
    assert creations.CREATIONS.fetch_actor_rename_rows(0, 1000) == [(1, "Alice"), (2, "Bob")]
    assert "log_namespace = 2" in fake_conn.cursor_obj.sql
    assert "log_type = 'renameuser'" in fake_conn.cursor_obj.sql
    assert "log_id > %s" in fake_conn.cursor_obj.sql
    assert fake_conn.cursor_obj.params == (0, 1000)
    assert events[2]["extra"]["phase"] == "fetch_actor_rename_rows"

    events.clear()
    rows = creations.CREATIONS.fetch_actor_metadata_from_names(["Alice"])
    assert rows == [creations.ActorMetadata(actor_id=1, actor_name="Alice"), creations.ActorMetadata(actor_id=2, actor_name="Bob")]
    assert events[2]["extra"]["task"] == "recent_changes.actor_rename"
    assert events[2]["extra"]["phase"] == "fetch_actor_metadata_from_names"
