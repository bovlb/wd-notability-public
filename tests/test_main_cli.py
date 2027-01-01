from __future__ import annotations

import asyncio
from argparse import Namespace
from types import SimpleNamespace

import pytest

import main


def test_parse_args_accepts_main_cache_migration(monkeypatch):
    monkeypatch.setattr(main.sys, "argv", ["main.py", "migrate-main-cache"])

    args = main.parse_args()

    assert args.command == "migrate-main-cache"


def test_parse_args_accepts_lookup_cache_migration(monkeypatch):
    monkeypatch.setattr(main.sys, "argv", ["main.py", "migrate-lookup-cache"])

    args = main.parse_args()

    assert args.command == "migrate-lookup-cache"


def test_parse_args_accepts_redeploy_alias(monkeypatch):
    monkeypatch.setattr(main.sys, "argv", ["main.py", "stop+deploy"])

    args = main.parse_args()

    assert args.command == "stop+deploy"


def test_parse_args_accepts_hold_interest(monkeypatch):
    monkeypatch.setattr(main.sys, "argv", [
        "main.py",
        "hold-interest",
        "--count",
        "3",
    ])

    args = main.parse_args()

    assert args.command == "hold-interest"
    assert args.count == 3
    assert args.max_qid == 1_000_000
    assert args.host == "localhost"
    assert args.port == 8000


def test_parse_args_accepts_creation_buckets(monkeypatch):
    monkeypatch.setattr(main.sys, "argv", [
        "main.py",
        "creation-buckets",
        "--window",
        "1w",
        "--end-offset",
        "1w",
    ])

    args = main.parse_args()

    assert args.command == "creation-buckets"
    assert args.window == "1w"
    assert args.end_offset == "1w"
    assert args.host == "localhost"
    assert args.port == 8000


def test_parse_args_accepts_creator_buckets(monkeypatch):
    monkeypatch.setattr(main.sys, "argv", [
        "main.py",
        "creator-buckets",
        "Alice",
        "--group-by",
        "day",
    ])

    args = main.parse_args()

    assert args.command == "creator-buckets"
    assert args.username == "Alice"
    assert args.group_by == "day"
    assert args.window == "10w"
    assert args.end_offset == "0s"


def test_redeploy_stops_before_deploying(monkeypatch):
    calls: list[tuple[str, object]] = []
    manifest = SimpleNamespace(defaults_env={"WD_NOTABILITY_TOOLFORGE": "1"})
    units = [SimpleNamespace(name="webserver", groups=("toolforge",))]

    monkeypatch.setattr(main, "parse_args", lambda: Namespace(
        command="redeploy",
        manifest=None,
        names=None,
        groups=None,
        image="example/image:latest",
        mount="none",
        dry_run=True,
        once=False,
        log_level="INFO",
        third_party_log_level="WARNING",
        log_format="%(message)s",
        log_date_format="%Y-%m-%d %H:%M:%S",
        profile=False,
        profile_sort="cumulative",
        profile_limit=50,
        profile_output="",
    ))
    monkeypatch.setattr(main, "configure_logging", lambda args: None)

    def fake_load_runtime_manifest(path, command_variant):
        calls.append(("load", command_variant))
        return manifest

    def fake_select_units(manifest_arg, *, names, groups, default_groups):
        calls.append(("select", tuple(default_groups)))
        return units

    def fake_stop_units(selected_units, dry_run):
        calls.append(("stop", dry_run, tuple(unit.name for unit in selected_units)))

    def fake_deploy_units(selected_units, **kwargs):
        calls.append(("deploy", tuple(unit.name for unit in selected_units), kwargs["dry_run"]))

    monkeypatch.setattr(main, "load_runtime_manifest", fake_load_runtime_manifest)
    monkeypatch.setattr(main, "select_units", fake_select_units)
    monkeypatch.setattr(main, "stop_units", fake_stop_units)
    monkeypatch.setattr(main, "deploy_units", fake_deploy_units)

    main.main()

    assert calls == [
        ("load", "prod"),
        ("select", ("toolforge",)),
        ("stop", True, ("webserver",)),
        ("deploy", ("webserver",), True),
    ]


def test_hold_interest_dispatches_to_helper(monkeypatch):
    calls: list[tuple[str, object]] = []

    monkeypatch.setattr(main, "parse_args", lambda: Namespace(
        command="hold-interest",
        count=4,
        max_qid=25,
        priority=10,
        sleep_seconds=0.1,
        seed=7,
        host="localhost",
        port=8000,
        manifest=None,
        names=None,
        groups=None,
        log_level="INFO",
        third_party_log_level="WARNING",
        log_format="%(message)s",
        log_date_format="%Y-%m-%d %H:%M:%S",
        profile=False,
        profile_sort="cumulative",
        profile_limit=50,
        profile_output="",
    ))
    monkeypatch.setattr(main, "configure_logging", lambda args: None)

    async def fake_hold_interest(**kwargs):
        calls.append(("helper", kwargs))

    def fake_run(coro):
        calls.append(("run", getattr(coro, "cr_code", None).co_name if getattr(coro, "cr_code", None) else type(coro).__name__))
        try:
            coro.send(None)
        except StopIteration:
            pass

    monkeypatch.setattr(main, "_hold_random_interest", fake_hold_interest)
    monkeypatch.setattr(main.asyncio, "run", fake_run)

    main.main()

    assert calls[0][0] == "run"
    assert calls[1] == (
        "helper",
        {
            "count": 4,
            "max_qid": 25,
            "priority": 10,
            "sleep_seconds": 0.1,
            "seed": 7,
            "host": "localhost",
            "port": 8000,
        },
    )


def test_creation_bucket_report_dispatches_to_helper(monkeypatch):
    calls: list[tuple[str, object]] = []

    monkeypatch.setattr(main, "parse_args", lambda: Namespace(
        command="creation-buckets",
        start="2026-07-01T00:00:00Z",
        end="2026-07-08T00:00:00Z",
        window="1w",
        end_offset="0s",
        host="localhost",
        port=8000,
        manifest=None,
        names=None,
        groups=None,
        log_level="INFO",
        third_party_log_level="WARNING",
        log_format="%(message)s",
        log_date_format="%Y-%m-%d %H:%M:%S",
        profile=False,
        profile_sort="cumulative",
        profile_limit=50,
        profile_output="",
    ))
    monkeypatch.setattr(main, "configure_logging", lambda args: None)

    async def fake_report(**kwargs):
        calls.append(("helper", kwargs))
        return "{| class=\"wikitable\""

    def fake_run(coro):
        calls.append(("run", getattr(coro, "cr_code", None).co_name if getattr(coro, "cr_code", None) else type(coro).__name__))
        try:
            coro.send(None)
        except StopIteration as exc:
            return exc.value

    monkeypatch.setattr(main, "_creation_bucket_report", fake_report)
    monkeypatch.setattr(main.asyncio, "run", fake_run)

    main.main()

    assert calls[0][0] == "run"
    assert calls[1] == (
        "helper",
        {
            "start": "2026-07-01T00:00:00Z",
            "end": "2026-07-08T00:00:00Z",
            "window": "1w",
            "end_offset": "0s",
            "host": "localhost",
            "port": 8000,
        },
    )


def test_creator_bucket_report_dispatches_to_helper(monkeypatch):
    calls: list[tuple[str, object]] = []

    monkeypatch.setattr(main, "parse_args", lambda: Namespace(
        command="creator-buckets",
        username="Alice",
        start="2026-06-01T00:00:00Z",
        end="2026-06-08T00:00:00Z",
        window="1w",
        end_offset="0s",
        group_by="day",
        host="localhost",
        port=8000,
        manifest=None,
        names=None,
        groups=None,
        log_level="INFO",
        third_party_log_level="WARNING",
        log_format="%(message)s",
        log_date_format="%Y-%m-%d %H:%M:%S",
        profile=False,
        profile_sort="cumulative",
        profile_limit=50,
        profile_output="",
    ))
    monkeypatch.setattr(main, "configure_logging", lambda args: None)

    async def fake_report(**kwargs):
        calls.append(("helper", kwargs))
        return "{| class=\"wikitable sortable\""

    def fake_run(coro):
        calls.append(("run", getattr(coro, "cr_code", None).co_name if getattr(coro, "cr_code", None) else type(coro).__name__))
        try:
            coro.send(None)
        except StopIteration as exc:
            return exc.value

    monkeypatch.setattr(main, "_creator_bucket_report", fake_report)
    monkeypatch.setattr(main.asyncio, "run", fake_run)

    main.main()

    assert calls[0][0] == "run"
    assert calls[1] == (
        "helper",
        {
            "username": "Alice",
            "start": "2026-06-01T00:00:00Z",
            "end": "2026-06-08T00:00:00Z",
            "window": "1w",
            "end_offset": "0s",
            "group_by": "day",
            "host": "localhost",
            "port": 8000,
        },
    )


@pytest.mark.asyncio
async def test_creator_bucket_report_waits_until_known_and_groups_by_day(monkeypatch):
    calls: list[tuple[str, object]] = []
    stream_calls = 0
    post_calls = 0

    class FakeResponse:
        def __init__(self, payload: dict[str, object], path: str):
            self.payload = payload
            self.path = path

        def raise_for_status(self):
            calls.append(("status", self.path))

        def json(self):
            return self.payload

    class FakeStreamResponse:
        def __init__(self, path: str, cycle: int):
            self.path = path
            self.cycle = cycle

        async def __aenter__(self):
            calls.append(("stream.enter", self.path))
            return self

        async def __aexit__(self, exc_type, exc, tb):
            calls.append(("stream.exit", self.path))

        def raise_for_status(self):
            calls.append(("stream.status", self.path))

        async def aiter_lines(self):
            if self.cycle == 1:
                yield 'data: {"event": "summary_change", "qid": "Q1", "overall": "strong"}'
                yield 'data: {"event": "summary_change", "qid": "Q2", "overall": "unknown"}'
            else:
                yield 'data: {"event": "summary_change", "qid": "Q3", "overall": "weak"}'
            yield 'data: {"event": "stream_end"}'

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs):
            calls.append(("client.init", kwargs.get("base_url")))
            calls.append(("client.trust_env", kwargs.get("trust_env")))

        async def __aenter__(self):
            calls.append(("client.enter", None))
            return self

        async def __aexit__(self, exc_type, exc, tb):
            calls.append(("client.exit", None))

        async def post(self, path, json=None):
            calls.append(("post", path, json))
            nonlocal post_calls
            post_calls += 1
            return FakeResponse(
                {
                    "subscription_id": f"sub-{post_calls}",
                },
                path,
            )

        async def get(self, path, params=None):
            calls.append(("get", path, params))
            assert path == "/api/creations"
            assert params == [
                ("start", "2026-06-01T00:00:00Z"),
                ("end", "2026-06-08T00:00:00Z"),
                ("creators", "Alice"),
            ]
            return FakeResponse(
                {
                    "start": "2026-06-01T00:00:00Z",
                    "end": "2026-06-08T00:00:00Z",
                    "creators": ["Alice"],
                    "items": [
                        {"qid": "Q1", "creator": "Alice", "creation_time": "2026-06-01T12:00:00Z"},
                        {"qid": "Q2", "creator": "Alice", "creation_time": "2026-06-01T13:00:00Z"},
                        {"qid": "Q3", "creator": "Alice", "creation_time": "2026-06-02T13:00:00Z"},
                    ],
                },
                path,
            )

        def stream(self, method, path):
            calls.append(("stream", method, path))
            nonlocal stream_calls
            stream_calls += 1
            return FakeStreamResponse(path, stream_calls)

    monkeypatch.setattr(main.httpx, "AsyncClient", FakeAsyncClient)

    report = await main._creator_bucket_report(
        username="Alice",
        start="2026-06-01T00:00:00Z",
        end="2026-06-08T00:00:00Z",
        window="1w",
        end_offset="0s",
        group_by="day",
        host="localhost",
        port=8000,
    )

    assert calls[0] == ("client.init", "http://localhost:8000")
    assert calls[1] == ("client.trust_env", False)
    assert calls[2] == ("client.enter", None)
    assert calls[3] == (
        "get",
        "/api/creations",
        [
            ("start", "2026-06-01T00:00:00Z"),
            ("end", "2026-06-08T00:00:00Z"),
            ("creators", "Alice"),
        ],
    )
    assert calls[4] == ("status", "/api/creations")
    assert calls[5] == (
        "post",
        "/subscribe",
        {
            "qids": ["Q1", "Q2", "Q3"],
            "wanted_fields": ["overall", "is_deleted", "redirect"],
            "change_fields": ["overall", "is_deleted", "redirect"],
        },
    )
    assert calls[6] == ("status", "/subscribe")
    assert calls[7] == (
        "stream",
        "GET",
        "/api/pubsub/sessions/gadget/sub-1/events?poll_seconds=1.0",
    )
    assert calls[8] == ("stream.enter", "/api/pubsub/sessions/gadget/sub-1/events?poll_seconds=1.0")
    assert calls[9] == ("stream.status", "/api/pubsub/sessions/gadget/sub-1/events?poll_seconds=1.0")
    assert calls[10] == ("stream.exit", "/api/pubsub/sessions/gadget/sub-1/events?poll_seconds=1.0")
    assert calls[11] == (
        "post",
        "/subscribe",
        {
            "qids": ["Q1", "Q2", "Q3"],
            "wanted_fields": ["overall", "is_deleted", "redirect"],
            "change_fields": ["overall", "is_deleted", "redirect"],
        },
    )
    assert calls[12] == ("status", "/subscribe")
    assert calls[13] == (
        "stream",
        "GET",
        "/api/pubsub/sessions/gadget/sub-2/events?poll_seconds=1.0",
    )
    assert report.index("| 2026-06-02 || 1 ||") < report.index("| 2026-06-01 || 2 ||")
    assert "Bucket breakdown" not in report
    assert 'title="STRONG 1 (50.0%), UNKNOWN 1 (50.0%)"' in report
    assert 'title="WEAK 1 (100.0%)"' in report
    assert "! Total !! 3 !!" in report


@pytest.mark.asyncio
async def test_creation_bucket_report_waits_until_all_known(monkeypatch):
    calls: list[tuple[str, object]] = []
    stream_calls = 0
    post_calls = 0

    class FakeStreamResponse:
        def __init__(self, lines: list[str], path: str):
            self.lines = lines
            self.path = path

        async def __aenter__(self):
            calls.append(("stream.enter", self.path))
            return self

        async def __aexit__(self, exc_type, exc, tb):
            calls.append(("stream.exit", self.path))

        def raise_for_status(self):
            calls.append(("stream.status", self.path))

        async def aiter_lines(self):
            for line in self.lines:
                yield line

    class FakeResponse:
        def __init__(self, payload: dict[str, object], path: str):
            self.payload = payload
            self.path = path

        def raise_for_status(self):
            calls.append(("status", self.path))

        def json(self):
            return self.payload

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs):
            calls.append(("client.init", kwargs.get("base_url")))
            calls.append(("client.trust_env", kwargs.get("trust_env")))

        async def __aenter__(self):
            calls.append(("client.enter", None))
            return self

        async def __aexit__(self, exc_type, exc, tb):
            calls.append(("client.exit", None))

        async def get(self, path, params=None):
            calls.append(("get", path, params))
            return FakeResponse(
                {"items": [{"qid": "Q1"}, {"qid": "Q2"}]},
                path,
            )

        async def post(self, path, json=None):
            nonlocal post_calls
            post_calls += 1
            calls.append(("post", path, json))
            subscription_id = f"sub-{post_calls}"
            return FakeResponse({"subscription_id": subscription_id}, path)

        def stream(self, method, path):
            calls.append(("stream", method, path))
            nonlocal stream_calls
            stream_calls += 1
            if stream_calls == 1:
                lines = [
                    'data: {"event": "summary_change", "qid": "Q1", "overall": "strong"}',
                    'data: {"event": "summary_change", "qid": "Q2", "overall": "unknown"}',
                    'data: {"event": "stream_end"}',
                ]
            else:
                lines = [
                    'data: {"event": "summary_change", "qid": "Q2", "overall": "weak"}',
                    'data: {"event": "stream_end"}',
                ]
            return FakeStreamResponse(lines, path)

    monkeypatch.setattr(main.httpx, "AsyncClient", FakeAsyncClient)

    report = await main._creation_bucket_report(
        start="2026-07-01T00:00:00Z",
        end="2026-07-08T00:00:00Z",
        window="1w",
        end_offset="0s",
        host="localhost",
        port=8000,
    )

    assert calls[0] == ("client.init", "http://localhost:8000")
    assert calls[1] == ("client.trust_env", False)
    assert calls[2] == ("client.enter", None)
    assert calls[3] == (
        "get",
        "/api/creations",
        {"start": "2026-07-01T00:00:00Z", "end": "2026-07-08T00:00:00Z"},
    )
    assert calls[4] == ("status", "/api/creations")
    assert calls[5] == (
        "post",
        "/subscribe",
        {
            "qids": ["Q1", "Q2"],
            "wanted_fields": ["overall", "is_deleted", "redirect"],
            "change_fields": ["overall", "is_deleted", "redirect"],
        },
    )
    assert calls[6][0] == "status"
    assert calls[7] == (
        "stream",
        "GET",
        "/api/pubsub/sessions/gadget/sub-1/events?poll_seconds=1.0",
    )
    assert "| STRONG || 1 || 50.0%" in report
    assert "| WEAK || 1 || 50.0%" in report
    assert "! Total !! 2 !! 100.0%" in report


@pytest.mark.asyncio
async def test_creation_bucket_report_chunks_large_subscription(monkeypatch):
    calls: list[tuple[str, object]] = []
    stream_calls = 0
    post_calls = 0

    class FakeStreamResponse:
        def __init__(self, lines: list[str], path: str):
            self.lines = lines
            self.path = path

        async def __aenter__(self):
            calls.append(("stream.enter", self.path))
            return self

        async def __aexit__(self, exc_type, exc, tb):
            calls.append(("stream.exit", self.path))

        def raise_for_status(self):
            calls.append(("stream.status", self.path))

        async def aiter_lines(self):
            for line in self.lines:
                await asyncio.sleep(0)
                yield line

    class FakeResponse:
        def __init__(self, payload: dict[str, object], path: str):
            self.payload = payload
            self.path = path

        def raise_for_status(self):
            calls.append(("status", self.path))

        def json(self):
            return self.payload

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs):
            calls.append(("client.init", kwargs.get("base_url")))
            calls.append(("client.trust_env", kwargs.get("trust_env")))

        async def __aenter__(self):
            calls.append(("client.enter", None))
            return self

        async def __aexit__(self, exc_type, exc, tb):
            calls.append(("client.exit", None))

        async def get(self, path, params=None):
            calls.append(("get", path, params))
            return FakeResponse(
                {
                    "start": "2026-07-01T00:00:00Z",
                    "end": "2026-07-08T00:00:00Z",
                    "creators": ["Alice"],
                    "items": [
                        {"qid": "Q1", "creator": "Alice", "creation_time": "2026-07-01T12:00:00Z"},
                        {"qid": "Q2", "creator": "Alice", "creation_time": "2026-07-01T13:00:00Z"},
                        {"qid": "Q3", "creator": "Alice", "creation_time": "2026-07-02T12:00:00Z"},
                        {"qid": "Q4", "creator": "Alice", "creation_time": "2026-07-02T13:00:00Z"},
                        {"qid": "Q5", "creator": "Alice", "creation_time": "2026-07-03T12:00:00Z"},
                        {"qid": "Q6", "creator": "Alice", "creation_time": "2026-07-03T13:00:00Z"},
                        {"qid": "Q7", "creator": "Alice", "creation_time": "2026-07-04T12:00:00Z"},
                        {"qid": "Q8", "creator": "Alice", "creation_time": "2026-07-04T13:00:00Z"},
                        {"qid": "Q9", "creator": "Alice", "creation_time": "2026-07-05T12:00:00Z"},
                        {"qid": "Q10", "creator": "Alice", "creation_time": "2026-07-05T13:00:00Z"},
                    ],
                },
                path,
            )

        async def post(self, path, json=None):
            nonlocal post_calls
            post_calls += 1
            calls.append(("post", path, json))
            return FakeResponse({"subscription_id": f"sub-{post_calls}"}, path)

        def stream(self, method, path):
            calls.append(("stream", method, path))
            nonlocal stream_calls
            stream_calls += 1
            if stream_calls == 1:
                lines = [
                    'data: {"event": "summary_change", "qid": "Q1", "overall": "strong"}',
                    'data: {"event": "summary_change", "qid": "Q2", "overall": "unknown"}',
                    'data: {"event": "summary_change", "qid": "Q3", "overall": "weak"}',
                    'data: {"event": "summary_change", "qid": "Q4", "overall": "strong"}',
                    'data: {"event": "stream_end"}',
                ]
            elif stream_calls == 2:
                lines = [
                    'data: {"event": "summary_change", "qid": "Q5", "overall": "strong"}',
                    'data: {"event": "summary_change", "qid": "Q6", "overall": "weak"}',
                    'data: {"event": "summary_change", "qid": "Q7", "overall": "unknown"}',
                    'data: {"event": "summary_change", "qid": "Q8", "overall": "strong"}',
                    'data: {"event": "stream_end"}',
                ]
            else:
                lines = [
                    'data: {"event": "summary_change", "qid": "Q9", "overall": "strong"}',
                    'data: {"event": "summary_change", "qid": "Q10", "overall": "weak"}',
                    'data: {"event": "stream_end"}',
                ]
            return FakeStreamResponse(lines, path)

    monkeypatch.setattr(main.httpx, "AsyncClient", FakeAsyncClient)
    monkeypatch.setattr(main, "CREATION_BUCKET_SUBSCRIPTION_CHUNK_SIZE", 5)

    report = await main._creator_bucket_report(
        username="Alice",
        start="2026-07-01T00:00:00Z",
        end="2026-07-08T00:00:00Z",
        window="1w",
        end_offset="0s",
        group_by="day",
        host="localhost",
        port=8000,
    )

    assert [call for call in calls if call[0] == "post"] == [
        ("post", "/subscribe", {
            "qids": ["Q1", "Q2", "Q3", "Q4", "Q5"],
            "wanted_fields": ["overall", "is_deleted", "redirect"],
            "change_fields": ["overall", "is_deleted", "redirect"],
        }),
        ("post", "/subscribe", {
            "qids": ["Q5", "Q6", "Q7", "Q8", "Q9"],
            "wanted_fields": ["overall", "is_deleted", "redirect"],
            "change_fields": ["overall", "is_deleted", "redirect"],
        }),
        ("post", "/subscribe", {
            "qids": ["Q9", "Q10"],
            "wanted_fields": ["overall", "is_deleted", "redirect"],
            "change_fields": ["overall", "is_deleted", "redirect"],
        }),
    ]
    assert report.index("| 2026-07-05 || 2 ||") < report.index("| 2026-07-01 || 2 ||")
    assert "Bucket breakdown" not in report
    assert "! Total !! 10 !!" in report


@pytest.mark.asyncio
async def test_hold_random_interest_samples_and_holds(monkeypatch):
    calls: list[tuple[str, object]] = []
    sample_calls = 0
    stream_calls = 0

    class FakeStreamResponse:
        def __init__(self, path, cycle):
            self.path = path
            self.cycle = cycle

        async def __aenter__(self):
            calls.append(("stream.enter", self.path))
            return self

        async def __aexit__(self, exc_type, exc, tb):
            calls.append(("stream.exit", self.path))

        def raise_for_status(self):
            calls.append(("stream.status", self.path))
            if self.cycle == 2:
                raise RuntimeError("stop")

        async def aiter_lines(self):
            yield 'data: {"event": "primed"}'
            yield 'data: {"event": "update", "qid": "Q1"}'

    class FakeResponse:
        def __init__(self, json_data=None, path=None):
            self._json_data = json_data or {}
            self.path = path

        def raise_for_status(self):
            calls.append(("status", self.path))

        def json(self):
            return self._json_data

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs):
            calls.append(("client.init", kwargs.get("base_url")))
            calls.append(("client.trust_env", kwargs.get("trust_env")))

        async def __aenter__(self):
            calls.append(("client.enter", None))
            return self

        async def __aexit__(self, exc_type, exc, tb):
            calls.append(("client.exit", None))

        async def post(self, path, json=None):
            calls.append(("post", path, json))
            return FakeResponse({"subscription_id": "sub-1"}, path=path)

        def stream(self, method, path):
            calls.append(("stream", method, path))
            nonlocal stream_calls
            stream_calls += 1
            return FakeStreamResponse(path, stream_calls)

    def fake_sample(self, population, k):
        nonlocal sample_calls
        sample_calls += 1
        start = 1 + (sample_calls - 1) * k
        return list(range(start, start + k))

    monkeypatch.setattr(main.random.Random, "sample", fake_sample)
    monkeypatch.setattr(main.httpx, "AsyncClient", FakeAsyncClient)

    with pytest.raises(RuntimeError, match="stop"):
        await main._hold_random_interest(
            count=3,
            max_qid=10,
            priority=10,
            sleep_seconds=0.1,
            seed=123,
            host="localhost",
            port=8000,
        )

    assert calls[0] == ("client.init", "http://localhost:8000")
    assert calls[1] == ("client.trust_env", False)
    assert calls[2] == ("client.enter", None)
    assert calls[3] == ("post", "/subscribe", {"qids": ["Q1", "Q2", "Q3"]})
    assert calls[4] == ("status", "/subscribe")
    assert calls[5] == ("stream", "GET", "/api/pubsub/sessions/gadget/sub-1/events?poll_seconds=0.1")
    assert calls[6] == ("stream.enter", "/api/pubsub/sessions/gadget/sub-1/events?poll_seconds=0.1")
    assert calls[7] == ("stream.status", "/api/pubsub/sessions/gadget/sub-1/events?poll_seconds=0.1")
    assert calls[8] == ("stream.exit", "/api/pubsub/sessions/gadget/sub-1/events?poll_seconds=0.1")
    assert calls[9] == ("post", "/subscribe", {"qids": ["Q4", "Q5", "Q6"]})
