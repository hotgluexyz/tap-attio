"""REST client for Attio record queries."""

from __future__ import annotations

import sys
import time
from datetime import timezone
from email.utils import parsedate_to_datetime
from functools import cached_property

import requests
from hotglue_singer_sdk.authenticators import BearerTokenAuthenticator
from hotglue_singer_sdk.exceptions import RetriableAPIError
from hotglue_singer_sdk.streams import RESTStream
from typing_extensions import override


def _retry_after_seconds(value: str) -> float:
    """Convert a Retry-After header into a delay from the current time."""
    try:
        return max(0, int(value))
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(value)
        except (ValueError, OverflowError):
            return 0

    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=timezone.utc)
    return max(0, retry_at.timestamp() - time.time())


class AttioStream(RESTStream[int]):
    """Full-refresh stream for records in an Attio object."""

    rest_method = "POST"
    records_jsonpath = "$.data[*]"
    primary_keys = ["id"]
    replication_key = None
    page_size = 500

    @override
    @property
    def url_base(self) -> str:
        return (self.config.get("api_base_url") or "https://api.attio.com/v2").rstrip("/")

    @override
    @cached_property
    def authenticator(self) -> BearerTokenAuthenticator:
        return BearerTokenAuthenticator(self, token=self.config["access_token"])

    @override
    def prepare_request_payload(self, context: dict | None, next_page_token: int | None) -> dict:
        return {"limit": self.page_size, "offset": next_page_token or 0}

    @override
    def get_next_page_token(
        self, response: requests.Response, previous_token: int | None
    ) -> int | None:
        if len(response.json()["data"]) < self.page_size:
            return None
        return (previous_token or 0) + self.page_size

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
