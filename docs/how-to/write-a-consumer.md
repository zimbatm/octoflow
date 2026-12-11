# Write a consumer

A consumer is a program that reads a stream over HTTP and remembers the
last event that it handled. It needs no key and no client library.

## 1. Pick the route

| You want | Route |
|---|---|
| everything | `/events` |
| one organization | `/events/org/{login}` |
| one repository | `/events/repo/{owner}/{name}` |
| everything that involves a user | `/events/user/{login}` |
| one pull request | `/events/pr/{owner}/{name}/{number}` |
| one issue | `/events/issue/{owner}/{name}/{number}` |
| one event type | `/events/type/{event_type}` |

Use the numeric id in a program: `/events/repo/4542716`. The id stays
the same when a repository or a user gets a new name. Find it with
`curl -s https://api.github.com/repos/OWNER/REPO | jq .id`, or in the
`repository_id` of an event.

Narrow the route with `type`, `action` and `ref`, and leave the payload
out with `payload=none` when the routing fields are enough. See the
[SSE API](../reference/sse-api.md).

## 2. Read the stream

Each event is two lines, `id:` and `data:`, and then an empty line. The
`data` is one JSON object on one line.

```python
import json, os, time
import requests


def save(cursor):
    # the new cursor in place of the old one, in one step: a crash in
    # the middle leaves the old one, and never an empty file
    with open("cursor.new", "w") as f:
        f.write(cursor)
    os.replace("cursor.new", "cursor")

URL = "https://events.example.org/events/repo/4542716?type=pull_request"
last_id = open("cursor").read().strip() if os.path.exists("cursor") else None


def handle(event):
    print(event["event"], event.get("action"), event.get("repository"))


while True:
    headers = {"Last-Event-ID": last_id} if last_id else {}
    try:
        with requests.get(URL, headers=headers, stream=True, timeout=(5, 90)) as stream:
            stream.raise_for_status()
            stream.encoding = "utf-8"
            event_id, named = None, None
            for line in stream.iter_lines(decode_unicode=True):
                if line.startswith("event: "):
                    named = line[7:]
                elif line.startswith("id: "):
                    event_id = line[4:]
                elif line.startswith("data: {") and named == "connected":
                    if json.loads(line[6:]).get("reset"):
                        print("the server did not know the cursor: events were missed")
                elif line.startswith("data: {") and event_id:
                    handle(json.loads(line[6:]))
                    last_id = event_id
                    save(last_id)
                elif line == "":
                    event_id, named = None, None
    except requests.RequestException as error:
        print("the stream ended:", error)
    time.sleep(2)
```

The loop connects again after every end of the stream: a deploy of the
server, a network fault, a read timeout. The read timeout of 90 seconds
is three heartbeats: the server sends one every 30 seconds while no
event comes.

## 3. Keep the cursor

The `id` of an event is its place in the history. Save the id of the
last event that you handled, after you handled it, and send it as
`Last-Event-ID` when you connect again. The stream then goes on with
the next event. This works across a restart of your program, a restart
of the server, and from one reader of the site to the other.

- Without a cursor, a first connection gets the last 50 events. Use
  `?last=0` to begin with new events only, or `?since=2d` to begin in
  the past.
- The server keeps 30 days on its disk by default. A consumer that was
  away for longer begins at the oldest event that is there. After a
  restore of the disk of the server, an old cursor can get `reset`
  instead; see the next point. The daily
  [Parquet files](query-the-parquet-archive.md) have the time before.
- When the `connected` event has `"reset": true`, the server did not
  know your cursor and began at the live end. This happens when the
  cursor is outside the range of the server, as one of another server
  mostly is. Do not move a cursor from one server to another: one that
  is inside the range is taken as a place there.

## 4. Handle an event twice

Save the cursor after you handled the event, and your program can see
an event again after a crash between the two. Make `handle` safe for
that: the `id` field of the event, the delivery id of GitHub, is the
same each time.

## 5. From the shell

```bash
curl -N 'https://events.example.org/events/repo/4542716?last=3&payload=none'
curl -N -H 'Last-Event-ID: 1000280461' 'https://events.example.org/events/repo/4542716'
```

## A consumer that only looks from time to time

A program that runs once an hour does not need a stream. It can read an
[Atom feed](../reference/feeds.md), or connect with its cursor, read
until the events stop, and leave.
