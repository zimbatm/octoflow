# Atom feeds

The readers (`octoflow-rs serve`) give each route of the
[SSE API](sse-api.md) as an Atom feed: the newest events of the route as one
document, for a feed reader.

A stream is for a program that stays connected. A feed is for a person, or
for a program that asks from time to time.

## Routes

Put `/feed` in the place of `/events`:

| Route | Feed of |
|---|---|
| `/feed` | every event |
| `/feed/org/{org_id}`, `/feed/org/{login}` | one organization |
| `/feed/repo/{repo_id}`, `/feed/repo/{owner}/{name}` | one repository |
| `/feed/user/{user_id}`, `/feed/user/{login}` | the events that involve one user |
| `/feed/pr/{repo_id}/{number}`, `/feed/pr/{owner}/{name}/{number}` | one pull request: its events, its reviews and the comments on it |
| `/feed/issue/{repo_id}/{number}`, `/feed/issue/{owner}/{name}/{number}` | one issue and its comments |
| `/feed/type/{event_type}` | one GitHub event type |
| `/feeds.opml` | the feeds of the server as OPML, for the import of a feed reader |

A name that the server never saw in an event is a 404, as for a stream.

The feed of a pull request also has the comments in its conversation.
GitHub sends those as `issue_comment` events, and the stream
`/events/pr/...` does not have them. The feed has them while the server
has an event of the pull request itself, which says that the number is one
of a pull request. `pull_request_review_thread` events (a conversation was
resolved) are in the feed of the repository, not in that of the pull
request.

## Parameters

| Parameter | Meaning |
|---|---|
| `last=N` | the number of entries; default 50, at most 200 |
| `type=a,b` | only these event types |
| `action=x,y` | only these actions |
| `ref=a,b` | only these branches or full refs, for `push`, `create` and `delete` |

A feed answers any other parameter with 400, also `since` and `payload`
of a stream, and a query of more than 512 bytes.

Each feed has one address: the path with a letter, a digit and `-._~`
as they are and every other character as an escape (`dependabot%5Bbot%5D`),
an id or a number with no zero in front, then `last` when it is not 50,
`type`, `action` and `ref` in this order, each list sorted and with a
value once. A request in another form gets a 308 to that
address, before the server reads anything. A cache in front
then keeps one document for each feed.

`ref` works as for a stream: a name without `refs/` is the branch for a
`push`, and for `create` and `delete` it is the bare name that GitHub
sends, of a branch or of a tag.

### CI events are left out

Without `type`, a feed has no `check_run`, `check_suite`, `workflow_run`,
`workflow_job`, `status`, `deployment` and `deployment_status` events. They
are most of the events of a repository, and one pull request gives hundreds.
Ask for them by name: `/feed/pr/NixOS/nixpkgs/1234?type=workflow_run`, or
with the route of the type, `/feed/type/workflow_run`.

### `action=merged`

`action=merged` selects the `pull_request` events with the action `closed`
whose pull request was merged. `action=closed` selects every close, with
the merges. Only a feed has `merged`; a stream does not.

A feed with `action=merged` and no other action reads only `pull_request`
events, also without `type`.

### How far back a feed with `action` looks

The index of the server knows the type of an event, not its action. For a
feed with `action`, the server reads the newest events of the route and its
types until it has the entries, eight at a time from the newest back. It
stops after 2,000 events, or after the eight that take it past 32 MiB of
payloads. A feed of a rare action can have fewer entries than `last`, or
none.

The limit of 32 MiB is for every feed. Without `action` it needs events
of 160 kB and more to matter for 200 entries; then the feed has the
newest entries whose events fit, and one entry in any case.

Give the `type` with the `action`: `?type=issues&action=opened` reads only
issues, and `?action=opened` reads every event that is not CI.

## Useful feeds

| Feed | URL |
|---|---|
| pull requests that were merged | `/feed/repo/NixOS/nixpkgs?type=pull_request&action=merged` |
| new pull requests | `/feed/repo/NixOS/nixpkgs?type=pull_request&action=opened` |
| new issues | `/feed/repo/NixOS/nixpkgs?type=issues&action=opened` |
| releases | `/feed/repo/NixOS/nixpkgs?type=release` |
| a channel moved | `/feed/repo/NixOS/nixpkgs?type=push&ref=nixos-unstable` |
| one pull request | `/feed/pr/NixOS/nixpkgs/1234` |
| review requests that involve a person | `/feed/user/{login}?type=pull_request&action=review_requested` |

`/feeds.opml` lists, for each stream of [`SITE_STREAMS`](configuration.md),
its feed, and for a repository or an organization the first four of this
table. A stream that is configured with parameters is not in the list.
Without a stream in the list, it has the feed of all events.

## The document

The feed is Atom 1.0 (RFC 4287), `application/atom+xml`, with the newest
entry first.

| Element | Content |
|---|---|
| feed `id`, `link rel="self"` | the address of the feed in one form: the host and the path that were asked, then `last`, `type`, `action` and `ref` in this order |
| feed `title` | the site title, what the route is of, and the selection |
| feed `updated` | the time of the newest entry |
| entry `id` | `urn:uuid:` and the delivery id of GitHub in lower case; that id is the `id` of the event in a stream. For a delivery id that is no UUID, as one of a test: `urn:octoflow:delivery:` and the id, with escapes |
| entry `title` | one sentence, for example `PR #1234 merged by alice: the title` |
| entry `updated` | when Octoflow received the event |
| entry `author` | the sender of the event |
| entry `link` | the page on `github.com`: the pull request, the comment, the comparison of a push; if the event has none, the repository |
| entry `category` | the event type, the action and the repository |
| entry `summary` | plain text, at most 1,000 characters: the body of a new pull request, issue, comment, review or release, or the commit subjects of a push |
| entry `content` | only for an entry with no link: the summary, or the title |

A feed of more than one repository starts each title with the repository.
A payload in a shape that the server does not know still gets an entry,
with the type and the action as its title.

All text comes from GitHub users. It is escaped. A link is only written
when it is an address on `https://github.com/`. The entry of a `status`
event links to the repository, not to the target of the status: that is an
address of the CI system that set it.

The feed has no payload. Read the event from a stream when you need it.

The addresses in a feed and in `/feeds.opml` have the host of the request
and `https` when the proxy in front says so (`X-Forwarded-Proto`). The
nginx of the NixOS module gives the host without a port: serve the site
on the standard port.

## Caching

A feed reader asks again and again, mostly for a document that did not
change.

- Each answer has an `ETag` and
  `Cache-Control: public, max-age=0, s-maxage=60`: a cache in front keeps
  the document for a minute, and a feed reader asks each time. The
  `ETag` is a hash of the document: every reader of a site gives the same
  one, and it changes with all that is in the document. It is a weak
  tag (`W/"..."`), the same with and without compression.
- A request with `If-None-Match` and the current `ETag` gets a 304 with
  no body.
- The server keeps the `ETag` that it gave for an address, with what its
  index said then. While the index says the same, it answers without the
  document: one look at the index and no read of a file. A CI event does
  not change a feed without CI events. After a wipe, the retention or an
  import, after each file that the receiver packs (one each 5 minutes),
  and after a start, the server builds the document again to know its
  `ETag`.
- The [NixOS module](nixos-module.md) puts an nginx cache in front: many
  readers of one feed cost one request in a minute, and nginx answers a
  reader that has the document with a 304. So a feed can be a
  minute behind the stream, and an event that was
  [wiped](../how-to/wipe-events.md) can stay in it for that minute:
  nginx gives no copy that is past its minute. A reader
  sees a wipe a moment after it (a quarter of a second at most); when
  nginx asks in that moment, the event can stay for a second minute.
- The server builds at most two feeds at a time. A request that waits
  more than 10 seconds for its turn gets a 503 with `Retry-After`. The
  work for one request stops when its client is gone, and after 20
  seconds in any case, with a 503. nginx can keep its request to a reader
  open after its own client left, to fill its cache.
- nginx refuses a request with two `If-None-Match` lines; send the tags
  as one list. It gives the whole document to a request that has
  `If-Modified-Since` with `If-None-Match`: a feed has no
  `Last-Modified`, so send only `If-None-Match`.

A feed reader keeps the entries that it has read. A wipe does not take
an entry out of a feed reader.

## From another origin

Every answer of the read server has `Access-Control-Allow-Origin: *` and
`Access-Control-Expose-Headers: ETag`: the feeds, the streams, the 304 and
the errors. A page of another site that sets `If-None-Match` or
`Last-Event-ID` makes the browser ask first with `OPTIONS`; the server
answers 204 with `Access-Control-Allow-Headers: *`. That permits every
request header but `Authorization`: the server takes no credentials.

## Crawlers

Every answer of the read server has `X-Robots-Tag: noindex`: the feeds
and the API are data, and not pages for a search engine. The
`robots.txt` of the [NixOS module](nixos-module.md) keeps crawlers off
`/events`, `/stats`, `/status` and `/site`. It does not name `/feed`:
some feed readers obey `robots.txt`, and they must read the feeds.

## Metrics

`octoflow_feed_requests_total{route,result}`, with `result` one of:

| `result` | Meaning |
|---|---|
| `built` | the document was built and sent |
| `unchanged` | the document was built to know its `ETag`, and the client had it: a 304 |
| `not_modified` | a 304 from the kept `ETag`, with no read |
| `busy` | a 503: too many feeds at a time |
| `error` | a stored event could not be read |
