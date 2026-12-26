from __future__ import annotations

import asyncio

import httpx
import pytest

import wd_notability.external_usage.osm.builder as build_osm_cache_module


@pytest.mark.asyncio
@pytest.mark.parametrize("interrupt", [False, True])
async def test_build_osm_cache_stages_pages_before_swapping(monkeypatch, tmp_path, interrupt):
    key_rows = [
        {"key": "wikidata", "count_all": 3},
        {"key": "name:wikidata", "count_all": 2},
        {"key": "zero:wikidata", "count_all": 0},
    ]
    fetched_keys: list[str] = []
    keepalive_seen = asyncio.Event()

    async def fake_fetch_keys(client, page, page_size):
        await asyncio.wait_for(keepalive_seen.wait(), timeout=1)
        return key_rows if page == 1 else []

    async def fake_fetch_key_batches(client, tag_key, page_size):
        fetched_keys.append(tag_key)
        if tag_key == "wikidata":
            yield [(1, "wikidata", 3)]
        if tag_key == "name:wikidata":
            yield [(1, "name:wikidata", 2)]
            assert fake_backend.db.commit_calls == 3
            if interrupt:
                raise httpx.RemoteProtocolError("Taginfo disconnected")
            yield [(2, "name:wikidata", 4)]

    class FakeCursor:
        def __init__(self):
            self.executed = []
            self.executemany_calls = []

        def execute(self, sql):
            if sql == "DO 1":
                keepalive_seen.set()
                return
            self.executed.append(sql.strip())

        def executemany(self, sql, params):
            self.executemany_calls.append((sql.strip(), list(params)))

    class FakeDB:
        def __init__(self):
            self.cursor_obj = FakeCursor()
            self.commit_calls = 0
            self.rollback_calls = 0

        def cursor(self):
            return self.cursor_obj

        def commit(self):
            self.commit_calls += 1

        def rollback(self):
            self.rollback_calls += 1

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    class FakeBackend:
        def __init__(self):
            self.db = FakeDB()

        def _connect(self):
            return self.db

    class FakeCache:
        def __init__(self, backend):
            self.backend = backend
            self.initialize_called = False

        def initialize(self):
            self.initialize_called = True

    fake_backend = FakeBackend()
    monkeypatch.setattr(build_osm_cache_module, "DB_KEEPALIVE_SECONDS", 0.001)
    monkeypatch.setattr(build_osm_cache_module, "_fetch_keys", fake_fetch_keys)
    monkeypatch.setattr(build_osm_cache_module, "_fetch_key_batches", fake_fetch_key_batches)
    monkeypatch.setattr(build_osm_cache_module, "create_lookup_backend", lambda: fake_backend)
    monkeypatch.setattr(build_osm_cache_module, "LookupCache", FakeCache)
    monkeypatch.setattr(build_osm_cache_module, "acquire_lookup_builder_lock", lambda *args: None)
    monkeypatch.setattr(build_osm_cache_module, "release_lookup_builder_lock", lambda *args: None)

    if interrupt:
        with pytest.RaisesGroup(httpx.RemoteProtocolError):
            await build_osm_cache_module.build_osm_cache(tmp_path, page_size=999)
        assert fake_backend.db.cursor_obj.executed == ["DELETE FROM osm_usage_staging"]
        return

    await build_osm_cache_module.build_osm_cache(tmp_path, page_size=999)

    assert fake_backend.db.commit_calls == 6
    assert fake_backend.db.rollback_calls == 0
    assert fake_backend.db.cursor_obj.executed == [
        "DELETE FROM osm_usage_staging",
        "START TRANSACTION",
        "DELETE FROM osm_usage_v2",
        """
                    INSERT INTO osm_usage_v2 (qid, tag, count)
                    SELECT qid, tag, count
                    FROM osm_usage_staging
                    ORDER BY qid, tag
                    """.strip(),
        "DELETE FROM osm_usage_staging",
    ]
    batches = []
    for sql, rows in fake_backend.db.cursor_obj.executemany_calls:
        assert sql.endswith("ON DUPLICATE KEY UPDATE count = GREATEST(count, VALUES(count))")
        batches.append(rows)
    assert batches == [
        [(1, "wikidata", 3)],
        [(1, "name:wikidata", 2)],
        [(2, "name:wikidata", 4)],
    ]
    assert fetched_keys == ["wikidata", "name:wikidata"]


@pytest.mark.asyncio
async def test_build_osm_cache_honors_limit(monkeypatch, tmp_path):
    key_rows = [{"key": "wikidata", "count_all": 2}]

    async def fake_fetch_keys(client, page, page_size):
        return key_rows if page == 1 else []

    async def fake_fetch_key_batches(client, tag_key, page_size):
        yield [(1, tag_key, 1), (2, tag_key, 2)]
        pytest.fail("Downloaded another page after reaching the limit")

    class FakeCursor:
        def __init__(self):
            self.executemany_calls = []
            self.executed = []

        def execute(self, sql):
            self.executed.append(sql.strip())

        def executemany(self, sql, params):
            self.executemany_calls.append((sql.strip(), list(params)))

    class FakeDB:
        def __init__(self):
            self.cursor_obj = FakeCursor()
            self.commit_calls = 0

        def cursor(self):
            return self.cursor_obj

        def commit(self):
            self.commit_calls += 1

        def rollback(self):
            pass

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    class FakeBackend:
        def __init__(self):
            self.db = FakeDB()

        def _connect(self):
            return self.db

    class FakeCache:
        def __init__(self, backend):
            self.backend = backend
            self.initialize_called = False

        def initialize(self):
            self.initialize_called = True

    fake_backend = FakeBackend()
    monkeypatch.setattr(build_osm_cache_module, "_fetch_keys", fake_fetch_keys)
    monkeypatch.setattr(build_osm_cache_module, "_fetch_key_batches", fake_fetch_key_batches)
    monkeypatch.setattr(build_osm_cache_module, "create_lookup_backend", lambda: fake_backend)
    monkeypatch.setattr(build_osm_cache_module, "LookupCache", FakeCache)
    monkeypatch.setattr(build_osm_cache_module, "acquire_lookup_builder_lock", lambda *args: None)
    monkeypatch.setattr(build_osm_cache_module, "release_lookup_builder_lock", lambda *args: None)

    await build_osm_cache_module.build_osm_cache(tmp_path, page_size=999, limit=1)

    assert fake_backend.db.commit_calls == 4
    assert len(fake_backend.db.cursor_obj.executemany_calls) == 1
    sql, params = fake_backend.db.cursor_obj.executemany_calls[0]
    assert sql.endswith("ON DUPLICATE KEY UPDATE count = GREATEST(count, VALUES(count))")
    assert params == [(1, "wikidata", 1)]


@pytest.mark.asyncio
async def test_key_and_value_pages_retry_transport_and_service_errors(monkeypatch):
    attempts: dict[tuple[str, str], int] = {}

    def handle(request):
        key = (request.url.path, request.url.params["page"])
        attempts[key] = attempts.get(key, 0) + 1
        if key[1] == "2":
            return httpx.Response(200, json={"data": []})
        if attempts[key] == 1:
            if key[0].endswith("/keys/all"):
                raise httpx.RemoteProtocolError("Taginfo disconnected", request=request)
            return httpx.Response(503)
        return httpx.Response(200, json={"data": [
            {"key": "wikidata", "value": "Q1", "count_all": 7},  # Q1: Universe
        ]})

    monkeypatch.setattr(build_osm_cache_module._fetch_taginfo_page.retry, "wait", lambda _: 0)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        keys = await build_osm_cache_module._fetch_keys(client, 1, 999)
        rows = [
            page async for page in build_osm_cache_module._fetch_key_batches(client, "wikidata", 999)
        ]

    assert keys[0]["key"] == "wikidata"
    assert rows == [[(1, "wikidata", 7)]]
    assert attempts == {("/api/4/keys/all", "1"): 2,
                        ("/api/4/key/values", "1"): 2,
                        ("/api/4/key/values", "2"): 1}
