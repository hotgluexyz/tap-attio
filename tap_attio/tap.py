"""Attio tap class."""

from __future__ import annotations

from hotglue_singer_sdk import Stream, Tap
from hotglue_singer_sdk import typing as th  # JSON schema typing helpers
from typing_extensions import override

from tap_attio.streams import (
    CompaniesStream,
    DealsStream,
    PeopleStream,
    UsersStream,
    WorkspacesStream,
)

STREAM_TYPES = [
    CompaniesStream,
    DealsStream,
    PeopleStream,
    UsersStream,
    WorkspacesStream,
]


class TapAttio(Tap):
    """Singer tap for Attio."""

    name = "tap-attio"

    config_jsonschema = th.PropertiesList(
        th.Property(
            "full_table",
            th.BooleanType,
            default=True,
            description=(
                "Full snapshots for record edits in values; set false for "
                "incremental extraction on created_at"
            ),
        ),
        th.Property(
            "start_date",
            th.DateTimeType,
            description="Earliest created_at when full_table is false",
            default="2000-01-01T00:00:00Z",
        ),
        th.Property(
            "api_base_url",
            th.StringType,
            description="Base URL for the Attio API",
            default="https://api.attio.com/v2",
        ),
        th.Property(
            "access_token",
            th.CustomType({"type": "string", "minLength": 1}),
            required=True,
            description="Attio workspace access token issued by the OAuth authorization code flow",
        ),
    ).to_dict()

    @override
    def discover_streams(self) -> list[Stream]:
        """Return a list of discovered streams."""
        return [stream_class(tap=self) for stream_class in STREAM_TYPES]


if __name__ == "__main__":
    TapAttio.cli()
