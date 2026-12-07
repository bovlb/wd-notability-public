from __future__ import annotations

import pytest

import server.app as app_module
import server.routes_api as routes_api


@pytest.mark.asyncio
async def test_api_admin_clear_item_inlinks_cache_deletes_row(monkeypatch):
    captured: dict[str, object] = {}

    class FakeCache:
        async def delete_inlinks_many(self, qids):
            captured["qids"] = qids
            return 1

    monkeypatch.setattr(app_module, "CACHE", FakeCache())

    payload = await routes_api.api_admin_clear_item_inlinks_cache("q42")

    assert payload == {
        "qid": "Q42",
        "cache": "inlinks",
        "deleted": 1,
    }
    assert captured["qids"] == ["Q42"]


@pytest.mark.asyncio
async def test_api_admin_clear_item_content_cache_deletes_row(monkeypatch):
    captured: dict[str, object] = {}

    class FakeCache:
        async def delete_content_many(self, qids):
            captured["qids"] = qids
            return 2

    monkeypatch.setattr(app_module, "CACHE", FakeCache())

    payload = await routes_api.api_admin_clear_item_content_cache("Q42")

    assert payload == {
        "qid": "Q42",
        "cache": "content",
        "deleted": 2,
    }
    assert captured["qids"] == ["Q42"]


@pytest.mark.asyncio
async def test_api_admin_clear_item_cache_rejects_invalid_qid():
    with pytest.raises(routes_api.HTTPException) as excinfo:
        await routes_api.api_admin_clear_item_inlinks_cache("not-a-qid")

    assert excinfo.value.status_code == 400
    assert excinfo.value.detail == "qid must look like Q42"
