# SSE API

Served by `octoflow-rs serve`. Machine-readable version:
[sse-openapi.yaml](sse-openapi.yaml). Each route is also an
[Atom feed](feeds.md): put `/feed` in the place of `/events`.

## Routes

All routes answer `GET` with `text/event-stream`.

| Route | Events |
|---|---|
| `/events` | every event |
| `/events/org/{org_id}`, `/events/org/{login}` | one organization |
| `/events/repo/{repo_id}`, `/events/repo/{owner}/{name}` | one repository |
| `/events/user/{user_id}`, `/events/user/{login}` | the events that involve one user: the sender, the author, an assignee, a requested reviewer, the author of a comment or of a review |
| `/events/pr/{repo_id}/{number}`, `/events/pr/{owner}/{name}/{number}` | one pull request: its events, its reviews, and the CI events of its head commits |
| `/events/issue/{repo_id}/{number}`, `/events/issue/{owner}/{name}/{number}` | one issue and its comments |
| `/events/type/{event_type}` | one GitHub event type |

Ids and numbers are digits only, and `{event_type}` is lower-case
letters and `_`. Anything else is a 404.

Notes on two routes:

- **pr:** GitHub sends a comment in the conversation of a pull request
  as an `issue_comment`. It is on the issue route of the same number,
  not on the pr route. The [feed](feeds.md) of a pull request has both.
  A CI event is on the route when it names the pull request, or when
  its head commit is the head of the pull request; GitHub does not name
  the pull request for a fork.
- **user:** the event types of `DISPATCH_USER_SKIP_EVENTS` are on no
  user route.

## Names in a route

`{login}`, `{owner}` and `{name}` are GitHub names:
`/events/repo/NixOS/nixpkgs` is `/events/repo/4542716`.

| Rule | Detail |
|---|---|
| Known names | The server knows a name from the events that it has. It does not ask GitHub. A user is known as the sender of an event |
| Case | Ignored, as on GitHub: `nixos/NixPkgs` is `NixOS/nixpkgs` |
| Digits only | `/events/org/{x}` and `/events/user/{x}` read an `{x}` of digits only as an id |
| Rename | The new name works from the first event that carries it. The old name points to the same id, until an event gives that name to another id |
| The id | It stays the same when a repository or a user gets a new name. Use it in a program |

A name that the server does not know is a 404:
`{"error":"octoflow has no event of this repository; it only knows the names it has seen in an event"}`.

## Other routes

| Route | Answers |
|---|---|
| `/stats` | JSON: `total_clients`, the open streams of this reader; `events_stored`; `last_sequence`; `stored_since`, the time of the oldest event |
| `/status` | JSON: events and refused deliveries per minute for the last 24 hours; see [Status](#status) |
| `/site` | JSON: `title`, `intro` and `streams` (`label`, `path`) of this deployment, and `"feeds": true`; the landing page reads it |
| `/health` | `{"status":"healthy"}` |
| `/feeds.opml` | the feeds of the site; see [Atom feeds](feeds.md) |

## Query parameters

| Parameter | Meaning |
|---|---|
| `last=N` | replay the last N events of the route, then new ones; default 50, maximum 1000, `0` for none. With `type` and `ref` it counts only those events |
| `since=T` | replay from a time, then new ones: an RFC 3339 time (`2026-11-22T08:00:00Z`), or a duration back from now (`90m`, `36h`, `2d`). No maximum. A bad value is a 400 |
| `type=a,b` | only these GitHub event types |
| `action=x,y` | only these actions. A filter after the replay is selected: `last=N` also counts the events that it drops |
| `ref=a,b` | only the events of these git refs: a branch name such as `nixos-unstable`, or a full ref such as `refs/tags/26.11`. Only `push`, `create` and `delete` events have a ref |
| `payload=none` | each event without its `payload` field; see [Payload](#payload). Any other value is a 400 |

## Where the stream starts

The first of these that the request has decides:

| Request has | The stream starts |
|---|---|
| the header `Last-Event-ID: <sequence>` | after that event |
| `since` | at the first event received at or after that time |
| `last=N`, or nothing (`last=50`) | at the last N events |

- `since` and `Last-Event-ID` go back as far as the files on the disk:
  the retention, 30 days by default. A `since` before that begins at
  the oldest event, and so does a `Last-Event-ID` of an event that left
  the disk. For an id that is no place in the history of this server,
  see `reset` below.
- A long range is a lot of data. An event is 13 to 30 kB, and nixpkgs
  has 1,000 events in 8 minutes. Select the types that you use with
  `type`, and leave the payload out with `payload=none`.
- The server takes a `Last-Event-ID` as a place in its history when it
  is not below the lowest sequence that the data directory ever gave
  (less one), and less than 1,000,000 above its last event. In that
  range the stream goes on with the next event that is there, also
  when no event has exactly that sequence. Any
  other id starts at the live end, and the `connected` event has
  `"reset": true`: the id is of another server, or of a directory from
  before a new start. A client that sees `reset` has lost its place;
  it can begin again with `since`.
- An id a little above the last event is from the other reader of the
  site, when this one is some records behind. The stream waits for the
  events after it.
- Write a time with `Z`, or encode the `+` of an offset as `%2B`.
- A reconnect of `EventSource` sends the same URL and `Last-Event-ID`,
  so `since` and `last` apply to the first connection only.

## Stream contents

See [Event format, SSE framing](event-format.md#sse-framing). In short:
`retry: 5000`, a `connected` event, then one unnamed event per GitHub
event with its sequence as `id`, a `: heartbeat` comment every 30
seconds, and an `error` event when a stored event could not be read.

## Limits

- At most 1,000 streams for each reader; beyond that a request gets a
  503. The [NixOS module](nixos-module.md) runs two readers, and its
  nginx gives one address 20 connections.
- A replay with payloads waits for a turn when 16 others run. A client
  that reads slowly keeps its turn until it has read its chunk.
- A stream ends when its reader stops. The client connects again and
  goes on with `Last-Event-ID`.

## Payload

An event is 13 to 30 kB, and the GitHub payload is nearly all of it.
`payload=none` sends each event without its `payload` field; every other
field of the [event](event-format.md) stays:

```json
{"id":"3fa3a85c-6a48-11f0-8793-19d640392600","event":"pull_request","action":"opened","received_at":"2026-10-14T12:00:00.123456Z","repository":"NixOS/nixpkgs","repository_id":"4542716","organization":"NixOS","organization_id":"487568","sender":"zimbatm","sender_id":"2"}
```

Use it to count, to list or to route events, and with a long `since`
range. A replay without payloads reads only the small columns of the
files, and is much faster.

## Status

`GET /status` says how much data flows, for a reader without access to
the metrics. The landing page draws it.

| Field | Meaning |
|---|---|
| `now` | when the answer was computed, UTC; the answer is reused for 10 seconds |
| `start` | start of the first minute of the series, UTC |
| `step` | seconds per entry, always 60 |
| `events` | 1440 counts, one per minute: the events received in that minute. The last entry is the current minute and still grows |
| `refused` | 1440 counts: the deliveries that the receiver refused and whose event is lost with it |
| `last_event` | time of the newest event |
| `events_1h`, `events_24h` | sums of the last 60 entries and of all entries of `events` |
| `refused_1h`, `refused_24h` | the same for `refused` |

- A refused delivery is one that the receiver answered with
  `store_error` (503), `too_large` (413), `invalid_payload` (400) or
  `read_error` (400). A bad signature, missing headers, a wrong content
  type and an organization that is not allowed are not counted.
- A delivery that never reached the receiver is not counted. The
  "Recent Deliveries" of the hook on GitHub show those.
- A reader sees a refused delivery up to 10 seconds late.

## From another origin

Every answer has `Access-Control-Allow-Origin: *` and
`Access-Control-Expose-Headers: ETag`, also an error. A page of another
site that sets `Last-Event-ID` itself makes the browser ask first with
`OPTIONS`; the server answers 204 and permits the header.

Every answer has `X-Robots-Tag: noindex`.
