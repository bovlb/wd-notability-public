import re

import httpx
import pytest

import server.app as app_module


@pytest.mark.asyncio
async def test_shared_navigation_on_reports_help_and_tools(monkeypatch):
    monkeypatch.setattr(app_module, "ITEM_TRACE_ENABLED", True)
    reports = [
        "/", "/creations", "/creations/history", "/user", "/creations/event",
        "/creations/instructor", "/creations/campaign", "/creations.md", "/help.md",
    ]
    tools = ["/admin/cache", "/observability", "/pubsub", "/item-trace", "/badge.md"]
    transport = httpx.ASGITransport(app=app_module.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        assert (await client.get("/static/navigation.css")).status_code == 200
        for path in reports + tools:
            response = await client.get(path)
            assert response.status_code == 200, path
            menus = re.findall(r'<nav class="site-nav"[^>]*>(.*?)</nav>', response.text, re.S)
            assert len(menus) == 1, path
            assert re.findall(r'href="([^"]+)"', menus[0]) == reports, path
            assert ">Home</a>" in menus[0]
            assert ">Creations dashboard</a>" in menus[0]
            active = re.findall(r'href="([^"]+)" aria-current="page"', menus[0])
            assert active == ([path] if path in reports else []), path
