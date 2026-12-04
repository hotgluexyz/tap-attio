# tap-attio

Hotglue Singer tap for extracting CRM records from Attio.

## Streams

| Stream | Endpoint | Primary key | Replication (default) |
| --- | --- | --- | --- |
| `companies` | `POST /v2/objects/companies/records/query` | `id` | Full table (`created_at` incremental optional) |
| `people` | `POST /v2/objects/people/records/query` | `id` | Full table (`created_at` incremental optional) |
| `deals` | `POST /v2/objects/deals/records/query` | `id` | Full table (`created_at` incremental optional) |
| `users` | `POST /v2/objects/users/records/query` | `id` | Full table (`created_at` incremental optional) |
| `workspaces` | `POST /v2/objects/workspaces/records/query` | `id` | Full table (`created_at` incremental optional) |

The tap emits Attio's `record_id` as `id` and preserves `workspace_id`,
`object_id`, and `values`. The `values` object includes both standard and custom
attributes on the selected object. For `workspaces`, the top-level
`workspace_id` identifies the Attio workspace. The ID of the workspace record
in your product data is in `values.workspace_id`.

By default, streams reread every record on each job so attribute edits in
`values` are included. Attio does not expose `updated_at` on records.

To sync by creation time, set `use_created_at_as_replication_key` to `true`.
The tap uses the later of `start_date` and the stream's Singer bookmark as an
inclusive `created_at` cutoff. It rereads records at the bookmark timestamp.
Edits to older records fall outside the window. Incremental sync keeps offset
at zero and continues from the last `created_at` returned. Each page excludes
IDs already read at that timestamp, so deletions cannot shift surviving
records past the next page. Full-table sync uses offset pagination.

Enable Deals, Users, or Workspaces in Attio before selecting the corresponding
stream. Attio's Free plan allows one of those objects alongside Companies and
People.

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
| `use_created_at_as_replication_key` | No | `false` | `true` enables `created_at` incremental sync |
| `start_date` | No | `2000-01-01T00:00:00Z` | Lower bound for `created_at` when incremental sync is enabled |

Set `TAP_ATTIO_ACCESS_TOKEN` using your secret manager or process environment,
or pass a JSON config with `--config`. Other optional environment settings are in
`.env.example`.

## Usage

From this directory, discover the catalog using the tap's local schemas.

```bash
mkdir -p .secrets
# Put access_token and any optional settings in config.json (see table above).
.venv/bin/tap-attio --config .secrets/config.json --discover > .secrets/catalog.json
```

Select the streams and fields you need in the catalog. Select Deals, Users, or
Workspaces only if the corresponding object is enabled. Then run the sync.

After setting `use_created_at_as_replication_key` to `true`, run discover again
so the catalog shows `INCREMENTAL` and includes `created_at` as a bookmark
field. Reusing a catalog from a full-table discover can leave stale stream
metadata.

Incremental sync needs `created_at` on each record for Singer bookmarks. Hotglue
selected catalogs mark it automatic; if you edit a catalog by hand, keep
`created_at` selected or the tap can raise `KeyError: 'created_at'` after the
first record.

```bash
.venv/bin/tap-attio --config .secrets/config.json --catalog .secrets/catalog.json > .secrets/data.singer
```

For subsequent local incremental runs, save the final Singer `STATE` message's
`value` as a JSON file after the downstream load succeeds. Add
`--state .secrets/state.json` to the sync command to resume from that file.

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

The tests cover discovery, full-table and incremental `created_at` extraction,
and rate-limit retries with mocked Attio responses.

See the [Attio Records API](https://docs.attio.com/rest-api/endpoint-reference/records/list-records).

MIT license. See [LICENSE](LICENSE).
