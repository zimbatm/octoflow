# Event format

## JSON message

Every SSE `data` field is one event:

```json
{
  "id": "3fa3a85c-6a48-11f0-8793-19d640392600",
  "event": "pull_request",
  "action": "opened",
  "hook_id": "12345",
  "hook_installation": "67890",
  "received_at": "2026-10-14T12:00:00.123456Z",
  "repository": "NixOS/nixpkgs",
  "repository_id": "4542716",
  "organization": "NixOS",
  "organization_id": "487568",
  "sender": "zimbatm",
  "sender_id": "2",
  "payload": { "action": "opened", "number": 450000, "pull_request": { "...": "..." } }
}
```

| Field | Type | Source | Present |
|---|---|---|---|
| `id` | string | `X-GitHub-Delivery` | always |
| `event` | string | `X-GitHub-Event` | always |
| `action` | string | `payload.action` | when the payload has one |
| `hook_id` | string | `X-GitHub-Hook-ID` | when GitHub sent it |
| `hook_installation` | string | `X-GitHub-Hook-Installation-Target-ID` | when GitHub sent it |
| `received_at` | RFC 3339, UTC | when the receiver took the delivery | always |
| `repository` | string | `payload.repository.full_name` | when the payload has a repository |
| `repository_id` | string | `payload.repository.id` | same |
| `organization` | string | `payload.organization.login`, else `payload.repository.owner.login` | when either exists |
| `organization_id` | string | `payload.organization.id`, else `payload.repository.owner.id` | same |
| `sender` | string | `payload.sender.login` | when the payload has a sender |
| `sender_id` | string | `payload.sender.id` | same |
| `payload` | object | the GitHub payload, unchanged | always; absent with `?payload=none` |

Ids are strings so that 64-bit values survive every JSON parser. A
string field that is not there is left out.

## SSE framing

```
retry: 5000

event: connected
data: {"status":"connected","stream_id":"repo-111","after":1000280461}

id: 1000280462
data: <the JSON message above on one line>

: heartbeat
```

- `id` is the [sequence](../explanation/architecture.md#the-sequence)
  of the event. A client sends the last one that it has as
  `Last-Event-ID` to go on.
- GitHub events carry no `event:` name, so the `onmessage` of a browser
  sees every type. Only `connected` and `error` are named.
- `connected` has `after`, the sequence after which the stream begins,
  and `"reset": true` when a `Last-Event-ID` was no id of this server.
- `: heartbeat` comes every 30 seconds while nothing else does.
- An `event: error` ends the stream; the client connects again.

## Packed file

The receiver packs the events of each closed log segment into one
Parquet file, `{first sequence}-{last sequence}.parquet` with both
numbers of 20 digits. The backup uploads it as
`{S3_KEY_PREFIX}/{YYYY}/{MM}/{DD}/{name}`, by the day of its first
event.

One row per event, in the order of the sequences, with these columns:

| Column | Parquet type | From |
|---|---|---|
| `id` | UTF8 | `id` |
| `event` | UTF8 | `event`; empty for an event that was wiped |
| `hook_id`, `hook_installation` | UTF8 | the same fields |
| `received_at` | INT64, TIMESTAMP_MILLIS | `received_at` |
| `payload` | UTF8 | the payload, as JSON text |
| `repository`, `organization`, `sender`, `action` | UTF8 | the same fields |
| `organization_id`, `repository_id`, `sender_id` | UTF8 | the same fields |
| `metadata` | UTF8 | always empty; a column of the first archive |
| `number` | INT64 | the number of the pull request or issue; 0 when the event has none |
| `ref` | UTF8 | the git ref of a `push`, `create` or `delete` |
| `users` | UTF8 | the ids of every user that the event involves, as `1,2,3` |
| `head_sha` | UTF8 | the head commit of a pull request or of a CI event |
| `prs` | UTF8 | the pull requests that a CI event names, as `1,2,3` |

The last five are what the readers build their index from, so that a
start reads no payload. The sequence of a row is the first sequence of
the file plus the place of the row.

Files are zstd-compressed.

## Daily file

`octoflow-rs compact` writes the events of one UTC day into one file,
`{S3_DAILY_PREFIX}/{YYYY-MM-DD}.parquet`, with the first 14 columns of
the packed file, from `id` to `metadata`, and nothing else.

| | Packed file | Daily file |
|---|---|---|
| Rows | the events of one log segment, 5 minutes, in the order of arrival | every event received on the day, sorted by `received_at`, then `id` |
| Same `id` twice | not within the last 600,000 deliveries: the receiver stores a delivery id that it knows once, and it knows that many | never |
| Wiped events | an empty row | left out |
| Row groups | small, for a replay | about 64 MiB of payload each |
| Written by | the receiver, once; `wipe` writes it again | `compact`, again on every run; `wipe` writes it again |
| Read by | the readers, `restore`, `compact`, `wipe` | a reader of a [public dataset](../how-to/publish-a-public-dataset.md), `import` |

The daily files of the Go services that ran before December 2026 have
the same columns. There `metadata` can have a JSON object, for an event
that came from the public Events API. A wipe that writes such a file
again leaves `metadata` empty in all its rows.
