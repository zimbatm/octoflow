# Query the Parquet files

Octoflow has the events in two kinds of Parquet files, both
zstd-compressed and with one row per event:

- **Packed files:** one for each five minutes, under
  `{S3_KEY_PREFIX}/{year}/{month}/{day}/{first sequence}-{last sequence}.parquet`.
  They are the backup, and the files that the readers serve from.
- **Daily files:** with `octoflow-rs compact`, one for each UTC day,
  under `{S3_DAILY_PREFIX}/{YYYY-MM-DD}.parquet`. It is the file to
  read when the operator publishes the events: see
  [The daily files over HTTPS](#the-daily-files-over-https).

The columns are in [Event format](../reference/event-format.md#packed-file).
For a query, the daily files are the better source: sorted, and each
event once.

## The packed files with DuckDB

```sql
INSTALL httpfs; LOAD httpfs;

-- AWS: credentials from the environment or the shared credentials file.
-- R2 or rustfs: set the endpoint.
SET s3_endpoint = '<account>.r2.cloudflarestorage.com';
SET s3_access_key_id = '...';
SET s3_secret_access_key = '...';
SET s3_url_style = 'path';

-- Everything from October 2026
SELECT event, action, repository, count(*) AS n
FROM read_parquet('s3://octoflow/github-events/2026/10/*/*.parquet')
GROUP BY ALL
ORDER BY n DESC;
```

The payload is a JSON string. Pull fields out of it with the JSON
functions:

```sql
SELECT received_at, sender,
       json_extract_string(payload, '$.ref') AS ref,
       json_array_length(json_extract(payload, '$.commits')) AS commits
FROM read_parquet('s3://octoflow/github-events/2026/10/*/*.parquet')
WHERE event = 'push'
ORDER BY received_at DESC
LIMIT 20;
```

`received_at` is a timestamp in UTC. A packed file has an empty row for
an event that was [wiped](wipe-events.md): leave those out with
`WHERE event <> ''`. On the host itself, and with the local setup of
the tutorial, read the files of the data directory directly:

```sql
SELECT event, count(*) FROM read_parquet('.data/octoflow/parquet/*.parquet')
WHERE event <> '' GROUP BY event;
```

## The daily files over HTTPS

When the operator [publishes a dataset](publish-a-public-dataset.md),
there is one file per UTC day at a fixed URL:

```
https://data.example.org/github-events-daily/2026-11-21.parquet
```

`https://data.example.org/github-events-daily` is a placeholder. Use the
base URL that the operator of your instance gives. A file holds every
event received on that day, sorted by `received_at`, one row per `id`.
The file for a day appears early on the next day, in UTC. An old file
can change: the operator can remove events from it.

A plain HTTPS server has no listing, so `*` does not work in the URL.
Name each day.

### With DuckDB

DuckDB reads only the columns and row groups that a query needs. The
first query below does not download the payloads.

```sql
INSTALL httpfs; LOAD httpfs;

-- Events per type for a day
SELECT event, count(*) AS n
FROM read_parquet('https://data.example.org/github-events-daily/2026-11-21.parquet')
GROUP BY event
ORDER BY n DESC;

-- The pull requests opened on a day
SELECT received_at, repository,
       json_extract_string(payload, '$.pull_request.number') AS number,
       json_extract_string(payload, '$.pull_request.user.login') AS author,
       json_extract_string(payload, '$.pull_request.title') AS title
FROM read_parquet('https://data.example.org/github-events-daily/2026-11-21.parquet')
WHERE event = 'pull_request' AND action = 'opened'
ORDER BY received_at;

-- The failed workflow runs of a day
SELECT received_at, repository,
       json_extract_string(payload, '$.workflow_run.name') AS workflow,
       json_extract_string(payload, '$.workflow_run.head_branch') AS branch,
       json_extract_string(payload, '$.workflow_run.html_url') AS url
FROM read_parquet('https://data.example.org/github-events-daily/2026-11-21.parquet')
WHERE event = 'workflow_run' AND action = 'completed'
  AND json_extract_string(payload, '$.workflow_run.conclusion') = 'failure'
ORDER BY received_at;
```

For more than one day, give a list:

```sql
SELECT received_at::DATE AS day, count(*) AS n
FROM read_parquet([
  'https://data.example.org/github-events-daily/' || strftime(d, '%Y-%m-%d') || '.parquet'
  FOR d IN range(DATE '2026-11-01', DATE '2026-11-22', INTERVAL 1 DAY)
])
GROUP BY day
ORDER BY day;
```

The end of `range` is not included. A day without a file fails the
query.

### With ClickHouse

`url()` reads one file, or a set of files with `{a,b}` and `{01..30}`
in the URL. `clickhouse local` runs the same queries without a server.

```sql
-- Events per type for a day
SELECT event, count() AS n
FROM url('https://data.example.org/github-events-daily/2026-11-21.parquet', 'Parquet')
GROUP BY event
ORDER BY n DESC;

-- The pull requests opened on a day
SELECT received_at, repository,
       JSONExtractUInt(payload, 'pull_request', 'number') AS number,
       JSONExtractString(payload, 'pull_request', 'user', 'login') AS author,
       JSONExtractString(payload, 'pull_request', 'title') AS title
FROM url('https://data.example.org/github-events-daily/2026-11-21.parquet', 'Parquet')
WHERE event = 'pull_request' AND action = 'opened'
ORDER BY received_at;

-- The failed workflow runs of a day
SELECT received_at, repository,
       JSONExtractString(payload, 'workflow_run', 'name') AS workflow,
       JSONExtractString(payload, 'workflow_run', 'head_branch') AS branch,
       JSONExtractString(payload, 'workflow_run', 'html_url') AS url
FROM url('https://data.example.org/github-events-daily/2026-11-21.parquet', 'Parquet')
WHERE event = 'workflow_run' AND action = 'completed'
  AND JSONExtractString(payload, 'workflow_run', 'conclusion') = 'failure'
ORDER BY received_at;

-- Events per day, 19 to 21 November
SELECT toDate(received_at) AS day, count() AS n
FROM url('https://data.example.org/github-events-daily/2026-11-{19..21}.parquet', 'Parquet')
GROUP BY day
ORDER BY day;
```

`s3()` reads the bucket directly and accepts `*`, but it must list the
bucket. Use it with credentials, or when the operator allows the
listing:

```sql
SELECT toDate(received_at) AS day, count() AS n
FROM s3('https://<endpoint>/<bucket>/github-events-daily/2026-11-*.parquet', '<key id>', '<secret>', 'Parquet')
GROUP BY day
ORDER BY day;
```

An archive that began in November 2026 has some of its first batch
files with a wrong page index. ClickHouse refuses those with `Page size
out of bounds`. It reads every daily file.

### With Python

pandas and pyarrow read the URL through fsspec:
`pip install pandas pyarrow fsspec aiohttp`. `read_parquet` loads the
whole day, payloads included, so a busy day needs a few GB of memory.
Give `columns=[...]` to load less.

```python
import json

import pandas as pd

url = "https://data.example.org/github-events-daily/2026-11-21.parquet"
df = pd.read_parquet(url)

# Events per type for a day
print(df["event"].value_counts())

# The pull requests opened on a day
opened = df[(df["event"] == "pull_request") & (df["action"] == "opened")]
prs = pd.json_normalize(opened["payload"].map(json.loads).tolist())
print(prs[["pull_request.number", "pull_request.user.login", "pull_request.title"]])

# The failed workflow runs of a day
runs = df[(df["event"] == "workflow_run") & (df["action"] == "completed")]
runs = pd.json_normalize(runs["payload"].map(json.loads).tolist())
failed = runs[runs["workflow_run.conclusion"] == "failure"]
print(failed[["workflow_run.name", "workflow_run.head_branch", "workflow_run.html_url"]])
```

With pyarrow alone, for some columns:

```python
import fsspec
import pyarrow.parquet as pq

with fsspec.open(url) as f:
    table = pq.read_table(f, columns=["event", "action", "repository"])
print(table.group_by("event").aggregate([("event", "count")]))
```

## With other tools

Athena, Spark, Polars and pandas read the same layout; partition by the
year, month and day of the path. A packed file has the events of five
minutes, so a day has 288 small files. `octoflow-rs compact` makes one
file per day of them, see
[Publish a public dataset](publish-a-public-dataset.md).

## Retention

Octoflow deletes from the bucket only in a [wipe](wipe-events.md): the
daily file of a day that the wipe left empty, and a copy of a packed
file that an older version put under another day. The credentials of a
wipe need the right to delete. Set a lifecycle rule on the bucket for the retention that
you want. The retention of the units is for the disk: the days that the
streams can replay.
