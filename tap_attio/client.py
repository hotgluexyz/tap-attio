"""REST client for Attio record queries."""

from __future__ import annotations

import sys
import time
from dataclasses import dataclass
from datetime import timezone
from email.utils import parsedate_to_datetime
from functools import cached_property
from typing import Any, Union

import pendulum
import requests
from hotglue_singer_sdk.authenticators import BearerTokenAuthenticator
from hotglue_singer_sdk.exceptions import RetriableAPIError
from hotglue_singer_sdk.helpers._singer import Catalog
from hotglue_singer_sdk.plugin_base import PluginBase
from hotglue_singer_sdk.streams import RESTStream
from singer import Schema
from typing_extensions import override


def _retry_after_seconds(value: str) -> float:
    """Convert a Retry-After header into a delay from the current time."""
    try:
        return max(0, int(value))
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(value)
        except (ValueError, TypeError, OverflowError):
            return 0

    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=timezone.utc)
    return max(0, retry_at.timestamp() - time.time())


def _format_created_at_filter(value: Any) -> str:
    """Format a Singer start time for Attio ``created_at`` filters (UTC, ``Z`` suffix)."""
    parsed = pendulum.instance(value).in_timezone("UTC")
    base = parsed.strftime("%Y-%m-%dT%H:%M:%S")
    if parsed.microsecond:
        frac = f"{parsed.microsecond:06d}".rstrip("0")
        return f"{base}.{frac}Z"
    return f"{base}Z"


@dataclass(frozen=True)
class _IncrementalPageToken:
    """The latest timestamp and the record IDs already seen at that timestamp."""

    created_at: str
    seen_ids: frozenset[str]


# Base classes are evaluated at import time, including on Python 3.9.
class AttioStream(RESTStream[Union[int, _IncrementalPageToken]]):  # noqa: UP007
    """Attio object records; full snapshots by default, optional created_at incremental."""

    rest_method = "POST"
    records_jsonpath = "$.data[*]"
    replication_key: str | None = None
    page_size = 500

    def __init__(
        self,
        tap: PluginBase,
        name: str | None = None,
        schema: dict[str, Any] | Schema | None = None,
        path: str | None = None,
    ) -> None:
        super().__init__(tap=tap, name=name, schema=schema, path=path)
        self.primary_keys = ["id"]
        if self.config.get("use_created_at_as_replication_key", False):
            self.replication_key = "created_at"

    @override
    def apply_catalog(self, catalog: Catalog) -> None:
        configured_key = self.replication_key
        super().apply_catalog(catalog)
        # The catalog supplies field selection and may contain an older replication mode.
        self.forced_replication_method = None
        self.replication_key = configured_key
        if configured_key:
            self.metadata[("properties", configured_key)].selected = True

    @override
    @property
    def url_base(self) -> str:
        return (self.config.get("api_base_url") or "https://api.attio.com/v2").rstrip("/")

    @override
    @cached_property
    def authenticator(self) -> BearerTokenAuthenticator:
        return BearerTokenAuthenticator(self, token=self.config["access_token"])

    @override
    def prepare_request_payload(
        self,
        context: dict | None,
        next_page_token: int | _IncrementalPageToken | None,
    ) -> dict:
        payload: dict[str, Any] = {"limit": self.page_size, "offset": 0}
        if self.replication_method != "INCREMENTAL":
            payload["offset"] = next_page_token if isinstance(next_page_token, int) else 0
            return payload

        payload["sorts"] = [{"direction": "asc", "attribute": "created_at"}]
        if isinstance(next_page_token, _IncrementalPageToken):
            payload["filter"] = {
                "$and": [
                    {"created_at": {"value": {"$gte": next_page_token.created_at}}},
                    {"$not": {"record_id": {"$in": sorted(next_page_token.seen_ids)}}},
                ],
            }
        else:
            start = self.get_starting_timestamp(context)
            if start is not None:
                payload["filter"] = {
                    "created_at": {"value": {"$gte": _format_created_at_filter(start)}}
                }
        return payload

    @override
    def get_next_page_token(
        self,
        response: requests.Response,
        previous_token: int | _IncrementalPageToken | None,
    ) -> int | _IncrementalPageToken | None:
        data = response.json()["data"]
        if self.replication_method != "INCREMENTAL":
            if len(data) < self.page_size:
                return None
            previous_offset = previous_token if isinstance(previous_token, int) else 0
            return previous_offset + self.page_size

        # A short incremental page can still leave unread IDs at its boundary.
        if not data:
            return None
        created_at = data[-1]["created_at"]
        seen_ids = frozenset(
            row["id"]["record_id"] for row in data if row["created_at"] == created_at
        )
        if (
            isinstance(previous_token, _IncrementalPageToken)
            and previous_token.created_at == created_at
        ):
            seen_ids |= previous_token.seen_ids
        return _IncrementalPageToken(created_at=created_at, seen_ids=seen_ids)

    @override
    def post_process(self, row: dict, context: dict | None = None) -> dict:
        identity = row["id"]
        return {
            **row,
            "id": identity["record_id"],
            "workspace_id": identity["workspace_id"],
            "object_id": identity["object_id"],
        }

    @override
    def backoff_handler(self, details: dict) -> None:
        # Backoff 1.x invokes this handler inside the active exception handler.
        error = details.get("exception") or sys.exc_info()[1]
        wait = details["wait"]
        delay = wait
        if isinstance(error, RetriableAPIError) and error.response is not None:
            retry_after = error.response.headers.get("Retry-After")
            if retry_after:
                delay = max(wait, _retry_after_seconds(retry_after))

        super().backoff_handler({**details, "wait": delay})
        if delay > wait:
            # The SDK still sleeps for its own jittered wait after this handler returns.
            time.sleep(delay - wait)
