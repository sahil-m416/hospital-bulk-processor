# Hospital Bulk Processing System

**Live:** https://hospital-bulk-processor.vercel.app
(interactive docs: https://hospital-bulk-processor.vercel.app/docs)

A FastAPI service that takes a CSV of hospitals, creates them concurrently through the
[Hospital Directory API](https://hospital-directory.onrender.com/docs), and activates the batch
only if every row succeeded. Failed batches can be resumed or rolled back.

- Python 3.11+, FastAPI, httpx. Batch state is in memory locally and in Redis on Vercel
- 101 tests, 98% coverage, `ruff` and `mypy --strict` clean
- Verified against the real upstream, locally and on the live deployment
  (see [Live run](#live-run-against-the-real-upstream))

Built with AI-assisted tooling (Claude Code); design decisions and review are mine.

## Quick start

### Local

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --port 8000
```

Interactive docs: http://localhost:8000/docs

### Docker

```bash
docker compose up --build
```

The image is `python:3.11-slim`, runs as a non-root user (uid 10001) and has a container healthcheck.

### Tests

```bash
pytest --cov=app          # 101 tests; the upstream and Redis are fakes, no network
ruff check . && ruff format --check .
mypy --strict app
```

## API

| Method | Path | What it does |
| --- | --- | --- |
| `POST` | `/hospitals/bulk` | Upload a CSV, create every hospital, activate if all succeed |
| `POST` | `/hospitals/bulk/validate` | Check a CSV without calling the upstream |
| `GET` | `/hospitals/bulk/{batch_id}/status` | Progress: totals and state |
| `POST` | `/hospitals/bulk/{batch_id}/resume` | Retry only the failed rows, then activate if all succeed |
| `DELETE` | `/hospitals/bulk/{batch_id}` | Rollback: delete the batch upstream |
| `GET` | `/health` | Liveness, and which store is in use (`memory` or `redis`) |

### CSV format

```csv
name,address,phone
Riverside General Hospital,"120 River Road, Springfield",555-0101
Hilltop Community Clinic,"9 Summit Avenue, Ogdenville",
```

Rules, all checked before any upstream call:

- UTF-8 (an Excel BOM is fine), at most 100 KB
- First line is the header. `name` and `address` are required, `phone` is optional (the column
  may be left out entirely). Header names are case-insensitive and may be in any order.
  Unknown columns are rejected, which catches typos like `adress`.
- 1 to 20 data rows. Values are trimmed. `name` and `address` must not be empty.
- Empty rows are rejected (blank lines at the very end of the file are ignored).
- Two rows with the same name and address are rejected. See [Idempotency](#idempotency-never-create-a-duplicate) for why.
- Row numbers in errors and responses count data rows from 1. The header is not row 1.

Samples: [`samples/hospitals.csv`](samples/hospitals.csv) (3 rows),
[`samples/hospitals_20.csv`](samples/hospitals_20.csv) (the 20-row maximum),
[`samples/hospitals_india_20.csv`](samples/hospitals_india_20.csv) (20 rows with commas inside
quoted values and some rows without a phone),
[`samples/invalid.csv`](samples/invalid.csv) (four different errors).

### Create a batch

```bash
curl -F "file=@samples/hospitals.csv" http://localhost:8000/hospitals/bulk
```

```json
{
  "batch_id": "9a1b7ae8-c697-4b6f-8f75-0292d460c250",
  "total_hospitals": 3,
  "processed_hospitals": 3,
  "failed_hospitals": 0,
  "processing_time_seconds": 6.804,
  "batch_activated": true,
  "hospitals": [
    {"row": 1, "hospital_id": 1, "name": "Riverside General Hospital", "status": "created_and_activated"},
    {"row": 2, "hospital_id": 3, "name": "Lakeview Medical Center", "status": "created_and_activated"},
    {"row": 3, "hospital_id": 2, "name": "Hilltop Community Clinic", "status": "created_and_activated"}
  ]
}
```

`status` is one of `created_and_activated`, `created`, `failed`. A failed row also carries `error`
and has `"hospital_id": null`. When any row fails the batch is left inactive:

```json
{
  "batch_id": "5d0e3c0a-6a0c-4f6e-9a55-2f1f0f0f7a11",
  "total_hospitals": 3,
  "processed_hospitals": 2,
  "failed_hospitals": 1,
  "processing_time_seconds": 16.412,
  "batch_activated": false,
  "hospitals": [
    {"row": 1, "hospital_id": 41, "name": "Riverside General Hospital", "status": "created"},
    {"row": 2, "hospital_id": null, "name": "Lakeview Medical Center", "status": "failed", "error": "upstream HTTP 503 after 3 attempts"},
    {"row": 3, "hospital_id": 42, "name": "Hilltop Community Clinic", "status": "created"}
  ]
}
```

(The partial-failure example is illustrative; the real upstream did not fail during my runs. The
behaviour is covered by tests.)

The request is synchronous by default. Add `?background=true` to get `202` with the `batch_id`
immediately and poll the status endpoint instead:

```bash
curl -F "file=@samples/hospitals.csv" "http://localhost:8000/hospitals/bulk?background=true"
```

```json
{"batch_id":"ea1bb96e-b83c-4dc2-8ec8-ec96578d261f","state":"pending","total_hospitals":3,"processed_hospitals":0,"failed_hospitals":0,"batch_activated":false}
```

Background mode is for local and Docker runs. It needs a process that keeps working after it has
answered, and a serverless function does not, so the Vercel deployment answers `400` to
`?background=true`.

An invalid CSV returns `422` with every problem found, and nothing is sent upstream:

```bash
curl -F "file=@samples/invalid.csv" http://localhost:8000/hospitals/bulk
```

```json
{
  "detail": "CSV validation failed",
  "errors": [
    {"row": 2, "field": "name", "message": "name is required"},
    {"row": 3, "field": "address", "message": "address is required"},
    {"row": 4, "field": null, "message": "duplicate of row 1 (same name and address)"},
    {"row": 5, "field": null, "message": "expected 3 columns but found 4; quote values that contain commas"}
  ]
}
```

`row` is `null` for problems with the file as a whole (empty file, missing header, too many rows,
too large, not UTF-8).

### Validate only

```bash
curl -F "file=@samples/hospitals.csv" http://localhost:8000/hospitals/bulk/validate
```

```json
{"valid":true,"total_hospitals":3,"errors":[]}
```

This returns `200` with `"valid": false` and the same `errors` list for a bad file. The dry run
itself succeeded, so it is not an HTTP error.

### Status

```bash
curl http://localhost:8000/hospitals/bulk/9a1b7ae8-c697-4b6f-8f75-0292d460c250/status
```

```json
{"batch_id":"9a1b7ae8-c697-4b6f-8f75-0292d460c250","state":"activated","total_hospitals":3,"processed_hospitals":3,"failed_hospitals":0,"batch_activated":true}
```

| State | Meaning |
| --- | --- |
| `pending` | Accepted, nothing sent upstream yet |
| `processing` | Rows are being created (first run or resume) |
| `activated` | Every row created and the batch is active |
| `partially_failed` | At least one row failed, batch left inactive. Resume or roll back |
| `completed` | Every row created but the activate call failed. Resume retries the activation |

### Resume

```bash
curl -X POST http://localhost:8000/hospitals/bulk/<batch_id>/resume
```

Retries only the rows that are not created yet, then activates if all rows are now created.
Returns the same body as the bulk endpoint. Calling it on an activated batch changes nothing
and returns the current result; calling it while the batch is processing returns `409`.

### Rollback

```bash
curl -X DELETE http://localhost:8000/hospitals/bulk/9a1b7ae8-c697-4b6f-8f75-0292d460c250
```

```json
{"batch_id":"9a1b7ae8-c697-4b6f-8f75-0292d460c250","rolled_back":true}
```

`404` if neither this service nor the upstream knows the batch, `409` while it is processing,
`502` if the upstream delete fails (the batch is kept so the call can be repeated).

## Live run against the real upstream

### On the Vercel deployment, 24 December 2026

[`samples/hospitals_india_20.csv`](samples/hospitals_india_20.csv) uploaded to the live service:
20 made-up hospitals in Raipur, Bengaluru and Hyderabad, four of them without a phone and one with
a comma in its name. This is the real, unedited response (`HTTP 200`, 21.9s for the whole request):

```bash
curl -F "file=@samples/hospitals_india_20.csv" https://hospital-bulk-processor.vercel.app/hospitals/bulk
```

```json
{"batch_id":"a97906ab-65e3-4067-a652-ba7dc5927b10","total_hospitals":20,"processed_hospitals":20,"failed_hospitals":0,"processing_time_seconds":21.563,"batch_activated":true,"hospitals":[{"row":1,"hospital_id":4,"name":"Mahanadi Multispeciality Hospital","status":"created_and_activated"},{"row":2,"hospital_id":5,"name":"Shanti Devi Memorial Hospital","status":"created_and_activated"},{"row":3,"hospital_id":6,"name":"Arpan Children's Hospital","status":"created_and_activated"},{"row":4,"hospital_id":7,"name":"Kosal Institute of Orthopaedics","status":"created_and_activated"},{"row":5,"hospital_id":8,"name":"Nava Raipur Community Health Centre","status":"created_and_activated"},{"row":6,"hospital_id":9,"name":"Sanjeevani Heart, Lung and Kidney Institute","status":"created_and_activated"},{"row":7,"hospital_id":12,"name":"Chitrakoot Eye Care Centre","status":"created_and_activated"},{"row":8,"hospital_id":11,"name":"Ulsoor Lakeside Hospital","status":"created_and_activated"},{"row":9,"hospital_id":13,"name":"Namma Arogya Multispeciality Hospital","status":"created_and_activated"},{"row":10,"hospital_id":10,"name":"Hebbal North Star Hospital","status":"created_and_activated"},{"row":11,"hospital_id":14,"name":"Whitefield Women and Child Clinic","status":"created_and_activated"},{"row":12,"hospital_id":17,"name":"Basavanagudi Heritage Nursing Home","status":"created_and_activated"},{"row":13,"hospital_id":15,"name":"Electronic City Trauma Centre","status":"created_and_activated"},{"row":14,"hospital_id":16,"name":"Malleshwaram Diabetes Centre","status":"created_and_activated"},{"row":15,"hospital_id":18,"name":"Deccan Crest Hospital","status":"created_and_activated"},{"row":16,"hospital_id":19,"name":"Musi Riverside General Hospital","status":"created_and_activated"},{"row":17,"hospital_id":20,"name":"Gachibowli Neuro and Spine Centre","status":"created_and_activated"},{"row":18,"hospital_id":21,"name":"Charminar Unani and General Hospital","status":"created_and_activated"},{"row":19,"hospital_id":22,"name":"Secunderabad Railway Colony Clinic","status":"created_and_activated"},{"row":20,"hospital_id":23,"name":"Kukatpally Sunrise Maternity Home","status":"created_and_activated"}]}
```

The status call was a separate request, so the batch had to come from Redis (`HTTP 200` in 0.6s):

```json
{"batch_id":"a97906ab-65e3-4067-a652-ba7dc5927b10","state":"activated","total_hospitals":20,"processed_hospitals":20,"failed_hospitals":0,"batch_activated":true}
```

What the run showed:

- **21.9s in total for 20 rows**, all created and activated, no retries. The service log has the
  creates landing in four waves of five, about 5.2s apart, which is the upstream's own time per
  create.
- **The upstream was already awake**: the wake-up check took 0.16s. A sleeping upstream adds its
  wake-up time on top. The function may run for 300s and the run deadline is 270s, so there is
  room for it.
- The upstream then listed 20 hospitals for the batch, all `active`, with `phone: null` for the
  four rows without one and the comma name intact.
- `POST /hospitals/bulk/validate` with [`samples/invalid.csv`](samples/invalid.csv) returned the
  four row errors shown above, the same file on `/hospitals/bulk` returned `422`, and
  `?background=true` returned `400`.
- `GET /health` returned `{"status":"ok","store":"redis"}`.

I rolled the batch back through `DELETE /hospitals/bulk/{batch_id}` afterwards. The service and
the upstream both answered `404` for it, so no test data was left behind.

### Locally, 22 December 2026

Run with [`samples/hospitals.csv`](samples/hospitals.csv) against
`https://hospital-directory.onrender.com`. This is the real, unedited response
(`HTTP 200` in 6.8s):

```json
{"batch_id":"9a1b7ae8-c697-4b6f-8f75-0292d460c250","total_hospitals":3,"processed_hospitals":3,"failed_hospitals":0,"processing_time_seconds":6.804,"batch_activated":true,"hospitals":[{"row":1,"hospital_id":1,"name":"Riverside General Hospital","status":"created_and_activated"},{"row":2,"hospital_id":3,"name":"Lakeview Medical Center","status":"created_and_activated"},{"row":3,"hospital_id":2,"name":"Hilltop Community Clinic","status":"created_and_activated"}]}
```

What the upstream held for that batch right after (`GET /hospitals/batch/{batch_id}` on the upstream):

```json
[{"id":1,"name":"Riverside General Hospital","address":"120 River Road, Springfield","phone":"555-0101","creation_batch_id":"9a1b7ae8-c697-4b6f-8f75-0292d460c250","active":true,"created_at":"2026-12-22T16:11:54.004468"},{"id":2,"name":"Hilltop Community Clinic","address":"9 Summit Avenue, Ogdenville","phone":null,"creation_batch_id":"9a1b7ae8-c697-4b6f-8f75-0292d460c250","active":true,"created_at":"2026-12-22T16:11:54.058151"},{"id":3,"name":"Lakeview Medical Center","address":"45 Lake Street, Shelbyville","phone":"555-0102","creation_batch_id":"9a1b7ae8-c697-4b6f-8f75-0292d460c250","active":true,"created_at":"2026-12-22T16:11:54.714058"}]
```

I then rolled the batch back through `DELETE /hospitals/bulk/{batch_id}` and the upstream answered
`404` for it, so no test data was left behind.

Two more things measured the same day, through the Docker image:

- **20 rows took 22.8s**, all created and activated, zero retries. The upstream takes about 5s per
  create, and the service log shows the rows landing in four waves of five, about 5.3s apart.
  One at a time that would be roughly 20 x 5.3s = 106s (estimated, not run).
- **Background mode**: `202` came back in 8 ms, and polling showed `processing` and then `activated`.

The service logs one JSON object per line, with `batch_id` on every batch event:

```json
{"ts": "2026-12-22T16:14:50.384+00:00", "level": "INFO", "logger": "app.processor", "message": "upstream is up", "batch_id": "ea1bb96e-b83c-4dc2-8ec8-ec96578d261f", "seconds": 0.363}
{"ts": "2026-12-22T16:14:55.664+00:00", "level": "INFO", "logger": "app.client", "message": "hospital created", "batch_id": "ea1bb96e-b83c-4dc2-8ec8-ec96578d261f", "row": 1, "hospital_id": 4, "attempt": 1}
{"ts": "2026-12-22T16:14:56.087+00:00", "level": "INFO", "logger": "app.processor", "message": "batch run finished", "batch_id": "ea1bb96e-b83c-4dc2-8ec8-ec96578d261f", "state": "activated", "processed": 3, "failed": 0, "seconds": 6.066}
```

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `UPSTREAM_BASE_URL` | `https://hospital-directory.onrender.com` | Hospital Directory API |
| `CONCURRENCY` | `5` | Max concurrent create calls, for the whole process |
| `CONNECT_TIMEOUT_SECONDS` | `5` | TCP/TLS connect timeout |
| `READ_TIMEOUT_SECONDS` | `30` | Wait for a response |
| `MAX_ATTEMPTS` | `3` | Attempts per upstream call |
| `BACKOFF_BASE_SECONDS` | `0.5` | First backoff ceiling; doubles each attempt |
| `BACKOFF_MAX_SECONDS` | `8` | Cap for backoff and for `Retry-After` |
| `MAX_ROWS` | `20` | Max data rows per CSV |
| `MAX_FILE_BYTES` | `102400` | Max upload size |
| `MAX_STORED_BATCHES` | `1000` | Batches kept in memory before the oldest finished ones are dropped |
| `LOG_LEVEL` | `INFO` | Log level |
| `UPSTASH_REDIS_REST_URL` or `KV_REST_API_URL` | unset | Upstash Redis REST URL. With the token set too, state lives in Redis |
| `UPSTASH_REDIS_REST_TOKEN` or `KV_REST_API_TOKEN` | unset | Upstash Redis REST token |
| `BATCH_TTL_SECONDS` | `604800` | How long Redis keeps a batch (7 days) |
| `ALLOW_BACKGROUND` | `true`, `false` on Vercel | Whether `?background=true` is accepted |
| `RUN_DEADLINE_SECONDS` | unset, `270` on Vercel | Stop a run after this long and return what is done |

## Project layout

```
app/
  main.py        routes and wiring (lifespan, dependencies, error handlers)
  csv_parser.py  CSV validation, pure functions
  client.py      upstream client: retry, backoff, duplicate-safe create
  processor.py   orchestration: wake, create concurrently, activate
  store.py       the store interface, the batch rules, and the in-memory store
  redis_store.py the same store on Redis (Upstash REST API)
  models.py      Pydantic models
  config.py      settings from env, JSON logging
tests/           parser, client, store, processor, config and API tests
samples/         example CSV files
vercel.json      Vercel function settings
```

Upstream field names (`name`, `address`, `phone`, `creation_batch_id`, `id`, `active`, `created_at`)
come from the upstream `/openapi.json`. Things the spec does not say were checked by hand:
an unknown or empty batch answers `404` on list, activate and delete; `POST /hospitals` without
the trailing slash answers `307`; create answers `200`, not `201`.

## Design decisions

### Validate everything before the first upstream call

A bad file should cost nothing. The parser reports every problem in one pass, each with its row
number, so the user fixes the file once instead of once per error. The dry-run endpoint runs the
same function.

### Concurrency: 5, for the whole process

Creates run concurrently under one `asyncio.Semaphore(5)`. The upstream takes about 5s per create,
so this is the difference between 23s and well over a minute for 20 rows. Five keeps a small
free-tier instance from being flooded.

The semaphore lives in the client, not in the request, so two uploads at the same time still send
at most five creates between them. A row holds its slot through its retries and backoff, so when
the upstream is struggling the service slows down with it instead of piling on.

### Wake the upstream with a GET before sending any POST

The upstream is on Render's free tier and may be asleep. Before any create, the service calls the
upstream health check, with retries. A GET is safe to repeat; a POST that times out during a cold
start is not, because we cannot tell whether it landed. If the upstream never comes up, every row
fails with `upstream unavailable` and not a single create is sent.

### Retry policy

Three attempts per call, exponential backoff with full jitter (a random delay up to 0.5s, then up
to 1s, capped at 8s).

- **Retried:** timeouts, 5xx and 429. Dropped connections are treated like timeouts, since in both
  cases no response came back.
- **Never retried:** any other 4xx. The same request would be rejected again, so the row fails at
  once with the upstream's message.
- `Retry-After` on a 429 is honoured, up to the cap, so one bad header cannot stall a batch.
- Jitter matters because rows fail together: without it, five workers would all retry at the same
  instant against an instance that is trying to recover.

### Idempotency: never create a duplicate

The upstream POST has no idempotency key, so a timed-out create is ambiguous: it may have landed.
The rules:

1. After a timeout, dropped connection or 5xx, and before sending another POST, list the batch
   upstream and look for a hospital with the same name and address. If it is there, the row counts
   as created with that id and no second POST is sent.
2. A 429 skips the lookup. The request was rejected, so nothing was created.
3. If the lookup itself fails, the row is **not** retried. It is reported as failed with a reason
   that says the outcome could not be verified. Not knowing is not permission to POST again.
4. If the last attempt was ambiguous, one final lookup runs before the row is called failed.
5. Resume always looks before it posts, for the same reason.

Name plus address (trimmed, case-insensitive) is the identity of a row inside a batch. That is why
the parser rejects two rows with the same name and address: otherwise a lookup for row 5 could
match row 2 and row 5 would be silently dropped.

### No activation on partial failure

Activation is all or nothing. A batch is one unit of work: if 18 of 20 hospitals go live, anything
reading the directory sees a state the uploader never asked for, and somebody has to work out which
two are missing. Leaving the batch inactive keeps the failure invisible to consumers and gives the
uploader two clean choices: resume or roll back.

If every row is created but the activate call itself fails, the rows stay `created`, the state is
`completed`, and resume retries the activation without re-sending any row.

### Rollback is explicit

The service never deletes on its own. Most failures here are transient (timeouts, 5xx), and
deleting 18 good rows because two failed throws away work that a resume would have finished.
Deleting is also the one destructive action in the system, so it should be a decision by the
caller and not a side effect of an error.

The rollback endpoint goes straight to the upstream delete for that batch id, so it still works
after this service has restarted and lost its own state.

### Where batch state lives

The routes and the processor talk to one small interface, `BatchStore`. Two stores implement it,
and the rules for starting and finishing a run live on the batch itself, so both stores share them.

**In memory** is the default, for local and Docker runs. It is a dict. Its methods never await, so
each one runs to completion on the event loop and needs no lock. Callers get copies. It is simple
and fast, with real costs:

- State is lost on restart. A batch that was mid-flight cannot be resumed afterwards (it can still
  be rolled back, since that only needs the batch id).
- The service must run as a single process and a single instance. With two workers, a status call
  could land on a process that has never heard of the batch. The Dockerfile runs one worker for
  this reason.
- Memory is bounded by keeping the newest 1000 batches and dropping the oldest finished ones.

**Redis** is used when a Redis URL and token are configured. Each batch is one hash: a `meta`
field, a `row:<n>` field per CSV row and a `result:<n>` field per outcome.

- A row's outcome is a single `HSET` on its own field. Rows that finish at the same moment cannot
  overwrite each other, and there is no read-modify-write to get wrong.
- A run is claimed with `SET NX` on a lock key, so of two resume calls that reach two different
  instances only one gets to work.
- The lock expires by itself after 15 minutes, longer than any run can last. If a process dies
  mid-run, the batch is not stuck: once the lock is gone, resume takes the batch over. Resume
  always looks upstream before it posts, so taking over cannot create duplicates.
- Batches expire after 7 days instead of being dropped by count.

#### Why Redis on Vercel

Vercel runs the app as serverless functions, which changes three things:

1. **No memory is shared between requests.** The status call can reach a different instance than
   the one that ran the batch, and idle instances are thrown away. So state has to live outside
   the process. I used Upstash Redis because it speaks HTTP, one POST per command. There is no
   connection pool to keep alive across short-lived instances, and the client is about 20 lines
   on the httpx library the service already uses, so there is no new dependency. The state is
   small, read by key and short-lived, which is what a hash with a TTL is for.
2. **Nothing runs after the response is sent.** So `?background=true` is refused with `400` there
   instead of accepting a batch that would be cut off halfway.
3. **A function has a time limit** (300s on the Hobby plan). Runs get a deadline of 270s. A run
   that reaches it stops, marks the unfinished rows as failed and still answers with the
   `batch_id`, so the caller can resume. Without the deadline the caller would get a platform
   timeout, no `batch_id`, and rows left behind upstream.

The Redis store's steps are single commands, or a few commands under the run lock, and not one
transaction. A reader can catch a batch a few milliseconds mid-update. Nothing depends on that.

#### What I would use in production

- Keep batches and rows in **Postgres** once they need history or queries: one row per hospital
  with its status, upstream id, attempt count and last error, and the original file in object
  storage.
- Put the work on a **job queue** (Celery, RQ or arq on Redis, or SQS). The POST would return `202`
  with the batch id, and workers would process rows with the same retry and lookup rules. A crashed
  worker's rows get picked up again instead of being lost.
- Keep the **concurrency limit in Redis** so it is shared by every worker.
- Ask the upstream team for an **idempotency key** on create. It removes the lookup and the race
  described below.

### Smaller choices

- **Sync by default, `?background=true` as an option.** The bulk call has one fixed response body,
  so the default call returns it. Background mode exists so that `pending` and `processing` are
  reachable and a slow batch does not depend on one long HTTP request.
- **`200` for a partial failure.** The request was valid and was processed; the body says what
  happened. `422` is only for a rejected file.
- **`/health` calls neither the upstream nor Redis.** Otherwise a sleeping upstream would make the
  platform restart a healthy service. It does report which store is configured, which is how to
  tell that a deployment is really using Redis.
- **A Redis failure is a `503`**, and it happens before anything is sent upstream, because the
  batch is stored first.
- **One error shape for every `422`**, including FastAPI's own (missing file, bad batch id).
- **`processing_time_seconds`** is the duration of the most recent run (first run or resume).

## Known limitations

- **The lookup and the retry are not atomic.** If a create is still in flight upstream when the
  lookup runs, the lookup sees nothing and the retry creates a duplicate. The 30s read timeout
  against a roughly 5s create makes this unlikely, not impossible. The real fix is an idempotency
  key on the upstream.
- **No authentication or rate limiting** on this service.
- **The run deadline is off by default.** Locally, in the worst case (every call timing out) a
  20-row batch can take several minutes. Set `RUN_DEADLINE_SECONDS`, or use background mode. On
  Vercel the deadline is 270s.
- **On Vercel the limit of five concurrent creates is per instance.** Two uploads served by two
  instances can send ten creates at once. A shared limit needs a counter in Redis.
- **A batch-level problem has no field in the response.** If activation fails, the body shows
  `created` rows with `batch_activated: false`, and the reason is in the logs. The response shape
  is a fixed contract with no room for it.
- **Background runs are in-process.** They use FastAPI background tasks, so a restart mid-run loses
  them, and they are not available on Vercel.
- **All-failed is reported as `partially_failed`** with `failed_hospitals` equal to the total. The
  state list has no separate value for it.
- **The file type is not checked** beyond being valid UTF-8 CSV with the right header.

## Deploy on Render

[`render.yaml`](render.yaml) is a Render Blueprint (Docker runtime, free plan, health check on `/health`).

1. Push this repository to GitHub.
2. In Render: **New > Blueprint**, pick the repository, **Apply**.
   Or open https://render.com/deploy?repo=https://github.com/sahil-m416/hospital-bulk-processor for the one-click flow.
3. Render builds the Dockerfile and injects `PORT`; the container listens on it.

Keep it at one instance (see the in-memory trade-off above). On the free plan the service sleeps
when idle, and waking it resets its in-memory state.

## Deploy on Vercel

[`vercel.json`](vercel.json) selects the FastAPI preset, sets `maxDuration` to 300 seconds and keeps
tests and samples out of the function. Vercel finds the app in `app/main.py` by itself.

1. Import the repository in Vercel, or run `vercel link` and `vercel deploy --prod`.
2. Add **Upstash for Redis** from the Vercel Marketplace (free plan) and connect it to the project.
   It sets `KV_REST_API_URL` and `KV_REST_API_TOKEN`, which the service reads.
3. Redeploy. `GET /health` answers `{"status":"ok","store":"redis"}` once Redis is in use.

`maxDuration` is 300 seconds because that is the most the Hobby plan allows. A normal 20-row batch
takes about 22 seconds, so the rest is room for a sleeping upstream and for retries.
