from __future__ import annotations

import httpx
import pytest

import wd_notability.external_usage.namespace.builder as build_namespace_cache_module


class FakeClient:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def get(self, url: str) -> httpx.Response:
        self.calls.append(url)
        return httpx.Response(200, json={"query": {"namespaces": {}}}, request=httpx.Request("GET", url))


class FakeSession:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def get_with_timings(self, url: str):
        self.calls.append(url)
        response = httpx.Response(200, json={"sitematrix": {}}, request=httpx.Request("GET", url))
        return response, object()


@pytest.mark.asyncio
async def test_fetch_json_uses_wikidata_session_for_wikidata_urls(monkeypatch):
    fake_session = FakeSession()
    fake_client = FakeClient()
    monkeypatch.setattr(build_namespace_cache_module, "wikidata_session", fake_session)

    payload = await build_namespace_cache_module._fetch_json(
        fake_client,
        "https://www.wikidata.org/w/api.php?action=sitematrix&format=json",
    )

    assert payload == {"sitematrix": {}}
    assert fake_session.calls
    assert fake_client.calls == []


@pytest.mark.asyncio
async def test_fetch_json_uses_client_for_non_wikidata_urls(monkeypatch):
    fake_session = FakeSession()
    fake_client = FakeClient()
    monkeypatch.setattr(build_namespace_cache_module, "wikidata_session", fake_session)

    payload = await build_namespace_cache_module._fetch_json(
        fake_client,
        "https://en.wikipedia.org/w/api.php?action=query&meta=siteinfo&siprop=namespaces&format=json",
    )

    assert payload == {"query": {"namespaces": {}}}
    assert fake_session.calls == []
    assert fake_client.calls == [
        "https://en.wikipedia.org/w/api.php?action=query&meta=siteinfo&siprop=namespaces&format=json"
    ]


def _configure_json_refresh_test(monkeypatch, tmp_path):
    output_dir = tmp_path / "data"
    namespaces_json = tmp_path / "namespaces_by_site.json"
    namespaces_json.write_text(
        '{"sites":{"enwiki":{"Wikipedia":4,"Talk":1,"User":2}}}',
        encoding="utf-8",
    )
    site_api_urls_json = tmp_path / "site_api_urls.json"
    site_api_urls_json.write_text(
        '{"site_api_urls":{"enwiki":"https://en.wikipedia.org/w/api.php?'
        'action=query&meta=siteinfo&siprop=namespaces&format=json"}}',
        encoding="utf-8",
    )
    written = {}

    class FakeBackend:
        def replace_namespace_data(self, *, namespaces_by_site, site_api_urls):
            written["namespaces_by_site"] = namespaces_by_site
            written["site_api_urls"] = site_api_urls

    monkeypatch.setattr(
        build_namespace_cache_module,
        "create_lookup_backend",
        FakeBackend,
    )
    return output_dir, namespaces_json, site_api_urls_json, written


def test_refresh_namespace_cache_from_json(monkeypatch, tmp_path):
    output_dir, namespaces_json, site_api_urls_json, written = _configure_json_refresh_test(
        monkeypatch,
        tmp_path,
    )

    build_namespace_cache_module.refresh_namespace_cache_from_json(
        output_dir,
        namespaces_json,
        site_api_urls_json,
    )

    assert written["namespaces_by_site"]["enwiki"] == {
        "wikipedia": 4,
        "talk": 1,
        "user": 2,
    }
    assert written["site_api_urls"]["enwiki"] == (
        "https://en.wikipedia.org/w/api.php?"
        "action=query&meta=siteinfo&siprop=namespaces&format=json"
    )


@pytest.mark.asyncio
async def test_build_namespace_cache_from_json_does_not_reacquire_lock(monkeypatch, tmp_path):
    output_dir, namespaces_json, site_api_urls_json, written = _configure_json_refresh_test(
        monkeypatch,
        tmp_path,
    )

    await build_namespace_cache_module.build_namespace_cache(
        output_dir,
        concurrency=1,
        limit=0,
        from_json=True,
        namespaces_json=namespaces_json,
        site_api_urls_json=site_api_urls_json,
    )

    assert "enwiki" in written["namespaces_by_site"]
    assert "enwiki" in written["site_api_urls"]
