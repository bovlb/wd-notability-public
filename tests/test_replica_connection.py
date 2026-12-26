from types import SimpleNamespace

from wd_notability import replica_connection


def test_connect_replica_supplies_default_timeouts(monkeypatch):
    captured: dict[str, object] = {}

    def fake_connect(**kwargs):
        captured.update(kwargs)
        return object()

    monkeypatch.setattr(
        replica_connection,
        "credentials_from_env",
        lambda *_args: SimpleNamespace(user="replica", password="secret"),
    )
    monkeypatch.setattr(
        replica_connection,
        "require_env_value",
        lambda name: {
            "REPLICADB_HOST": "localhost",
            "REPLICADB_PORT": "3306",
        }[name],
    )

    replica_connection.connect_replica(
        SimpleNamespace(connect=fake_connect),
        host="ignored",
        port=0,
        database="wikidatawiki_p",
    )

    timeout = replica_connection.DEFAULT_REPLICA_QUERY_TIMEOUT_SECONDS
    assert captured["connect_timeout"] == min(10.0, timeout)
    assert captured["read_timeout"] == timeout
    assert captured["write_timeout"] == timeout
