"""Attio standard object streams."""

from __future__ import annotations

from hotglue_singer_sdk import typing as th

from tap_attio.client import AttioStream

RECORD_SCHEMA = th.PropertiesList(
    th.Property("id", th.StringType, required=True, description="Attio record ID"),
    th.Property("workspace_id", th.StringType, description="Attio workspace ID"),
    th.Property("object_id", th.StringType, description="Attio object ID"),
    th.Property("created_at", th.DateTimeType),
    th.Property("web_url", th.StringType),
    th.Property(
        "values",
        th.ObjectType(additional_properties=th.ArrayType(th.ObjectType())),
        description="Attribute values by API slug, including custom attributes",
    ),
).to_dict()


class CompaniesStream(AttioStream):
    """Records from Attio's Companies object."""

    name = "companies"
    path = "/objects/companies/records/query"
    schema = RECORD_SCHEMA


class PeopleStream(AttioStream):
    """Records from Attio's People object."""

    name = "people"
    path = "/objects/people/records/query"
    schema = RECORD_SCHEMA


class DealsStream(AttioStream):
    """Records from Attio's Deals object."""

    name = "deals"
    path = "/objects/deals/records/query"
    schema = RECORD_SCHEMA


class UsersStream(AttioStream):
    """Records from Attio's Users object."""

    name = "users"
    path = "/objects/users/records/query"
    schema = RECORD_SCHEMA


class WorkspacesStream(AttioStream):
    """Records from Attio's Workspaces object."""

    name = "workspaces"
    path = "/objects/workspaces/records/query"
    schema = RECORD_SCHEMA
