# tap-attio

Hotglue Singer tap for extracting CRM records from Attio.

## Streams

| Stream | Endpoint | Primary key | Replication |
| --- | --- | --- | --- |
| `companies` | `POST /v2/objects/companies/records/query` | `id` | Full table |
| `people` | `POST /v2/objects/people/records/query` | `id` | Full table |
| `deals` | `POST /v2/objects/deals/records/query` | `id` | Full table |
| `users` | `POST /v2/objects/users/records/query` | `id` | Full table |
| `workspaces` | `POST /v2/objects/workspaces/records/query` | `id` | Full table |

The tap emits Attio's `record_id` as `id` and preserves `workspace_id`,
`object_id`, and `values`. The `values` object includes both standard and custom
attributes on the selected object. For `workspaces`, the top-level
`workspace_id` identifies the Attio workspace. The ID of the workspace record
in your product data is in `values.workspace_id`.

All streams reread the full object on each sync to capture edits. Requests use
`limit` and `offset` to page through 500 records at a time. Enable Deals, Users,
or Workspaces in Attio before selecting the corresponding stream. Attio's Free
plan allows one of those objects alongside Companies and People.

## Installation

Use Python 3.10 for the local Hotglue SDK runtime.

```bash
uv venv --python 3.10 --seed .venv
uv pip install --python .venv/bin/python -e .
```

## Authentication and configuration

The tap uses a workspace access token from Attio's OAuth authorization code
flow. The app needs read access to Records (`record_permission:read`) and Object
configuration (`object_configuration:read`). Hotglue handles the code exchange
when a workspace admin authorizes the app. Attio access tokens currently have
no expiry, and the token endpoint returns the access token without a refresh
token.

| Setting | Required | Default | Meaning |
| --- | --- | --- | --- |
| `access_token` | Yes | — | Sensitive workspace access token issued by Attio OAuth |
| `api_base_url` | No | `https://api.attio.com/v2` | Attio API base URL |
| `start_date` | No | `2000-01-01T00:00:00Z` | Accepted from Hotglue config. Full-table streams read all records. |

Set `TAP_ATTIO_ACCESS_TOKEN` using your secret manager or process environment,
or pass a JSON config with `--config`. Optional environment settings are shown
in `.env.example`.

## Usage

From this directory, discover the catalog using the tap's local schemas.

```bash
mkdir -p .secrets
.venv/bin/tap-attio --config=ENV --discover > .secrets/catalog.json
```

Select the streams and fields you need in the catalog. Select Deals, Users, or
Workspaces only if the corresponding object is enabled. Then run the sync.

```bash
.venv/bin/tap-attio --config=ENV --catalog .secrets/catalog.json > .secrets/data.singer
```

HTTP 429 retries honor both the HTTP-date and delay-in-seconds forms of
`Retry-After`. A missing or invalid header uses the SDK's backoff. Keep local
credentials, catalogs, and extracted records under `.secrets/` out of Git.

## Development

```bash
uv pip install --python .venv/bin/python -e . pytest ruff
.venv/bin/pytest -q
.venv/bin/ruff check .
.venv/bin/ruff format --check .
```

The tests cover discovery, paginated record extraction, and rate-limit retries
with mocked Attio responses.

See the [Attio Records API](https://docs.attio.com/rest-api/endpoint-reference/records/list-records).

MIT license. See [LICENSE](LICENSE).
