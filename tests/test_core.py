"""Test discovery and sync without a live Attio workspace."""

import json
from email.utils import formatdate
from urllib.parse import urlsplit

import pytest
import requests
from hotglue_singer_sdk.testing import get_standard_tap_tests

from tap_attio.client import AttioStream
from tap_attio.tap import TapAttio

SAMPLE_CONFIG = {
    "access_token": "placeholder",
}
ORIGINAL_STREAMS = ("companies", "deals", "people")
ALL_STREAMS = (*ORIGINAL_STREAMS, "users", "workspaces")

# The SDK's connection test makes live HTTP calls.
_STANDARD_TESTS = [
    t
    for t in get_standard_tap_tests(TapAttio, config=SAMPLE_CONFIG)
    if getattr(t, "__name__", "") != "_test_stream_connections"
]


@pytest.mark.parametrize("test_func", _STANDARD_TESTS)
def test_standard(test_func):
    """Run built-in SDK tap tests (CLI output and catalog discovery)."""
    test_func()


def make_response(request, payload, status=200):
    """Build a response with the attributes the SDK uses during a sync."""
    response = requests.Response()
    response.request = request
    response.url = request.url
    response.status_code = status
    response._content = json.dumps(payload).encode()
    return response


@pytest.mark.parametrize(
    ("base_url_config", "expected_host"),
    [({}, "api.attio.com"), ({"api_base_url": "https://attio.example/v2/"}, "attio.example")],
)
@pytest.mark.parametrize(
    "catalog_streams",
    [ORIGINAL_STREAMS, ALL_STREAMS],
    ids=["existing-catalog", "all-streams"],
)
def test_full_refresh_emits_paginated_records(
    monkeypatch, capsys, base_url_config, expected_host, catalog_streams
):
    """Check extraction and selection with current and older catalogs."""
    default_values = {"custom_field": [{"attribute_type": "text", "value": "Example"}]}
    stream_values = {
        "users": {
            "user_id": [{"attribute_type": "text", "value": "product-user"}],
            "person": [
                {
                    "attribute_type": "record-reference",
                    "target_object": "people",
                    "target_record_id": "people-0",
                },
            ],
        },
        "workspaces": {
            "workspace_id": [{"attribute_type": "text", "value": "product-workspace"}],
            "company": [
                {
                    "attribute_type": "record-reference",
                    "target_object": "companies",
                    "target_record_id": "companies-0",
                },
            ],
        },
    }
    paths = {f"/v2/objects/{name}/records/query": name for name in catalog_streams}
    offsets = {name: [] for name in paths.values()}
    monkeypatch.setattr(AttioStream, "page_size", 2)

    def send(session, request, **kwargs):
        assert request.method == "POST"
        assert request.headers["Authorization"] == "Bearer placeholder"
        url = urlsplit(request.url)
        assert url.netloc == expected_host and not url.query
        stream = paths[url.path]
        payload = json.loads(request.body)
        assert payload.keys() == {"limit", "offset"}
        assert payload["limit"] == 2
        offset = payload["offset"]
        offsets[stream].append(offset)
        rows = [
            {
                "id": {
                    "record_id": f"{stream}-{index}",
                    "workspace_id": "workspace-id",
                    "object_id": f"{stream}-id",
                },
                "created_at": "2022-11-21T13:22:49.061281000Z",
                "web_url": f"https://app.attio.com/example/{stream}/{index}",
                "values": stream_values.get(stream, default_values),
            }
            for index in range(offset, min(offset + 2, 3))
        ]
        return make_response(request, {"data": rows})

    monkeypatch.setattr(requests.Session, "send", send)
    config = {
        **SAMPLE_CONFIG,
        "start_date": "2026-01-01T00:00:00Z",
        "api_url": "https://hotglue.example/v2/entity/auth",
        **base_url_config,
    }
    catalog = TapAttio(config=config).catalog_dict
    assert {entry["tap_stream_id"] for entry in catalog["streams"]} == set(ALL_STREAMS)
    assert all(entry.get("replication_key") is None for entry in catalog["streams"])
    catalog["streams"] = [
        entry for entry in catalog["streams"] if entry["tap_stream_id"] in catalog_streams
    ]

    tap = TapAttio(config=config, catalog=catalog)
    tap.sync_all()

    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    for name, requested_offsets in offsets.items():
        assert requested_offsets == [0, 2]
        assert tap.streams[name].replication_method == "FULL_TABLE"
        (schema,) = [m for m in messages if m["type"] == "SCHEMA" and m["stream"] == name]
        assert schema["key_properties"] == ["id"]
        assert not schema.get("bookmark_properties")
        assert "created_at" in schema["schema"]["properties"]
        records = [m["record"] for m in messages if m["type"] == "RECORD" and m["stream"] == name]
        assert [row["id"] for row in records] == [f"{name}-{index}" for index in range(3)]
        for row in records:
            assert row["workspace_id"] == "workspace-id"
            assert row["object_id"] == f"{name}-id"
            assert row["values"] == stream_values.get(name, default_values)


@pytest.mark.parametrize(
    ("timestamps", "delete_first_record", "short_page", "expected_exclusions"),
    [
        pytest.param([0, 1, 2, 3], True, None, [["b"], ["d"]], id="distinct-timestamps-deletion"),
        pytest.param([0, 0, 1], False, None, [["a", "b"], ["c"]], id="exactly-one-page-of-ties"),
        pytest.param(
            [0, 0, 0, 0, 1],
            True,
            None,
            [["a", "b"], ["a", "b", "c", "d"], ["e"]],
            id="tied-pages-deletion",
        ),
        pytest.param(
            [0, 1, 1, 1, 2], False, 2, [["b"], ["b", "c"], ["e"]], id="short-page-of-ties"
        ),
    ],
)
def test_incremental_created_at_pagination(
    monkeypatch, capsys, timestamps, delete_first_record, short_page, expected_exclusions
):
    """Page through surviving records while carrying exclusions only at the boundary."""
    rows = [
        {
            "id": {
                "record_id": record_id,
                "workspace_id": "workspace-id",
                "object_id": "companies-id",
            },
            "created_at": f"2026-02-01T12:00:{seconds:02d}.000000000Z",
            "values": {},
        }
        for record_id, seconds in zip("abcde", timestamps)
    ]
    requests_sent = []
    exclusions = []
    monkeypatch.setattr(AttioStream, "page_size", 2)

    def send(session, request, **kwargs):
        payload = json.loads(request.body)
        assert payload["offset"] == 0
        assert payload["sorts"] == [{"direction": "asc", "attribute": "created_at"}]
        requests_sent.append(payload)
        timestamp_filter = payload["filter"]
        excluded_ids = []
        if len(requests_sent) > 1:
            timestamp_filter, exclude_filter = payload["filter"]["$and"]
            excluded_ids = exclude_filter["$not"]["record_id"]["$in"]
            exclusions.append(excluded_ids)

        source = rows[1:] if delete_first_record and len(requests_sent) > 1 else rows
        cutoff = timestamp_filter["created_at"]["value"]["$gte"]
        eligible = [
            row
            for row in source
            if row["created_at"] >= cutoff and row["id"]["record_id"] not in excluded_ids
        ]
        page_limit = 1 if len(requests_sent) == short_page else payload["limit"]
        return make_response(request, {"data": eligible[:page_limit]})

    monkeypatch.setattr(requests.Session, "send", send)
    config = {
        **SAMPLE_CONFIG,
        "use_created_at_as_replication_key": True,
        "start_date": "2026-01-01T00:00:00Z",
    }
    catalog = TapAttio(config=config).catalog_dict
    catalog["streams"] = [
        entry for entry in catalog["streams"] if entry["tap_stream_id"] == "companies"
    ]

    tap = TapAttio(config=config, catalog=catalog)
    tap.sync_all()

    assert requests_sent[0]["filter"] == {
        "created_at": {"value": {"$gte": "2026-01-01T00:00:00Z"}},
    }
    assert exclusions == expected_exclusions
    timestamps_by_id = {row["id"]["record_id"]: row["created_at"] for row in rows}
    for request, excluded_ids in zip(requests_sent[1:], exclusions):
        cutoff = request["filter"]["$and"][0]["created_at"]["value"]["$gte"]
        assert {timestamps_by_id[record_id] for record_id in excluded_ids} == {cutoff}

    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    records = [m["record"] for m in messages if m["type"] == "RECORD"]
    assert [record["id"] for record in records] == list(timestamps_by_id)
    state = [m["value"] for m in messages if m["type"] == "STATE"][-1]
    assert state["bookmarks"]["companies"]["replication_key_value"] == rows[-1]["created_at"]


@pytest.mark.parametrize("discover_incremental", [True, False], ids=["incremental", "full-table"])
def test_incremental_created_at_filters_from_start_date(monkeypatch, capsys, discover_incremental):
    """Filter from start_date even when reusing a full-table catalog."""
    requests_sent = []
    monkeypatch.setattr(AttioStream, "page_size", 2)

    def send(session, request, **kwargs):
        payload = json.loads(request.body)
        requests_sent.append(payload)
        if "$and" in payload["filter"]:
            return make_response(request, {"data": []})
        offset = payload["offset"]
        rows = [
            {
                "id": {
                    "record_id": f"companies-{index}",
                    "workspace_id": "workspace-id",
                    "object_id": "companies-id",
                },
                "created_at": "2026-02-01T12:00:00.000000000Z",
                "web_url": f"https://app.attio.com/example/companies/{index}",
                "values": {},
            }
            for index in range(offset, min(offset + 2, 1))
        ]
        return make_response(request, {"data": rows})

    monkeypatch.setattr(requests.Session, "send", send)
    config = {
        **SAMPLE_CONFIG,
        "use_created_at_as_replication_key": True,
        "start_date": "2026-01-01T00:00:00Z",
    }
    discovery_config = {**config, "use_created_at_as_replication_key": discover_incremental}
    catalog = TapAttio(config=discovery_config).catalog_dict
    (companies,) = [entry for entry in catalog["streams"] if entry["tap_stream_id"] == "companies"]
    catalog["streams"] = [companies]
    if not discover_incremental:
        assert companies["replication_method"] == "FULL_TABLE"
        for entry in companies["metadata"]:
            if entry["breadcrumb"] in (["properties", "created_at"], ["properties", "web_url"]):
                entry["metadata"]["selected"] = False

    tap = TapAttio(config=config, catalog=catalog)
    tap.sync_all()

    assert requests_sent == [
        {
            "limit": 2,
            "offset": 0,
            "filter": {"created_at": {"value": {"$gte": "2026-01-01T00:00:00Z"}}},
            "sorts": [{"direction": "asc", "attribute": "created_at"}],
        },
        {
            "limit": 2,
            "offset": 0,
            "filter": {
                "$and": [
                    {"created_at": {"value": {"$gte": "2026-02-01T12:00:00.000000000Z"}}},
                    {"$not": {"record_id": {"$in": ["companies-0"]}}},
                ],
            },
            "sorts": [{"direction": "asc", "attribute": "created_at"}],
        },
    ]
    assert tap.streams["companies"].replication_method == "INCREMENTAL"
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    (schema,) = [m for m in messages if m["type"] == "SCHEMA"]
    assert schema["bookmark_properties"] == ["created_at"]
    (record,) = [m["record"] for m in messages if m["type"] == "RECORD"]
    assert record["created_at"] == "2026-02-01T12:00:00.000000000Z"
    if not discover_incremental:
        assert "web_url" not in record
    state = [m["value"] for m in messages if m["type"] == "STATE"][-1]
    assert state["bookmarks"]["companies"]["replication_key_value"] == record["created_at"]


@pytest.mark.parametrize(
    ("retry_after", "expected_wait"),
    [
        (formatdate(1_700_000_006, usegmt=True), 6),
        ("4", 4),
        (formatdate(1_699_999_999, usegmt=True), 1),
        ("invalid", 1),
        (None, 1),
    ],
)
def test_sync_retries_rate_limited_page(monkeypatch, retry_after, expected_wait):
    """Retry the same page after the server delay or the SDK's default delay."""
    waits = []
    requests_sent = []
    monkeypatch.setattr("tap_attio.client.time.time", lambda: 1_700_000_000)
    monkeypatch.setattr("tap_attio.client.time.sleep", waits.append)
    monkeypatch.setattr("backoff._jitter.random.uniform", lambda start, end: 1)

    def send(session, request, **kwargs):
        requests_sent.append(json.loads(request.body))
        if len(requests_sent) == 1:
            response = make_response(request, {"code": "rate_limit_exceeded"}, status=429)
            if retry_after is not None:
                response.headers["Retry-After"] = retry_after
            return response
        return make_response(request, {"data": []})

    monkeypatch.setattr(requests.Session, "send", send)
    stream = TapAttio(config=SAMPLE_CONFIG).streams["companies"]
    assert list(stream.get_records(None)) == []
    assert requests_sent == [{"limit": 500, "offset": 0}] * 2
    assert sum(waits) == pytest.approx(expected_wait)
