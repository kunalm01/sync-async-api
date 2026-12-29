# Sync vs async API

**For backend developers: the same job served two ways, "wait for the answer" and "call me back", with a load test that compares them.**

<img src="docs/retries.png" width="450" alt="The stored record of one request, listing three callback attempts with status codes 500, 500 and 200">

A receiver that fails twice: the callback gets 500, 500, then 200, and every try is kept.

## How it works

```mermaid
flowchart LR
    C([Client]) -- "/sync" --> S["Do the work<br/>while you wait"] --> A([Answer in<br/>the reply])
    C -- "/async" --> Q["Save it, queue it,<br/>reply 'accepted'"] --> W["A worker does<br/>the same work"] --> D["Send a signed<br/>callback,<br/>retry if it fails"] --> R([Your server])
```

**The one design decision that matters:** a job is written to the database before the client is told "accepted". Tested: 100 jobs accepted, server force-killed after the first delivery and restarted, all 100 delivered.

## What it shows

**Many failures at once.** The receiver rejected 30% of callbacks: 999 of 1,000 jobs were delivered, and 1 ran out of tries and was marked failed.

```text
=== ASYNC ===  sent=1000  ok=1000  fail=0  wall=10.49s  throughput=95 req/s
  status codes: {202: 1000}
  ack latency: p50=639.5ms p95=3060.1ms p99=4646.6ms max=5074.2ms mean=965.7ms
  callbacks received: 999/1000  missing=1  duplicates=0
  time-to-callback: p50=1425.1ms p95=4319.1ms p99=5274.0ms max=7708.6ms mean=1680.0ms
  ordering: 393 out-of-order arrivals of 999 (seq lets receivers reorder)

server /healthz: {'ok': True, 'queue_depth': 0, 'pending_retries': 0, 'counts': [{'mode': 'async', 'status': 'delivered', 'c': 999}, {'mode': 'async', 'status': 'failed', 'c': 1}]}
```

**The whole API**, from its built-in docs page.

![The five endpoints: POST /sync, POST /async, GET /requests, GET /requests/{rid} and GET /healthz](docs/endpoints.png)

## Limits

- No login. Anyone who can reach the server can read every request, including its text and callback address.
- The defaults are for a local demo: callbacks to private addresses are allowed and the signing key is `dev-secret`. Change both before exposing it.
- If a burst fills the queue, some jobs can be accepted and then wait until a restart. If more jobs are unfinished than the queue holds, the restart fails.
- Callbacks can arrive out of order or more than once. Each carries a sequence number and an idempotency key.
- One process and one SQLite file. A power cut can lose the last writes.
- The load test does not show which endpoint is faster. `--mode both` runs `/sync` first and `/async` second over the same open connections, and the one that goes second looks much faster in the slow requests. Reverse the order and the result flips.

## Run it

Needs Python 3.10 or newer (tested on 3.12).

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --port 8000
```

Then open `http://localhost:8000/docs`.

<details>
<summary>Examples, load test, rules and settings</summary>

```bash
curl -s localhost:8000/sync -H 'content-type: application/json' -d '{"text":"hello world","rounds":1000}'
curl -s localhost:8000/async -H 'content-type: application/json' \
  -d '{"text":"hello world","rounds":1000,"callback_url":"http://127.0.0.1:9000/cb"}'
curl -s 'localhost:8000/requests?mode=async&limit=5'
curl -s localhost:8000/requests/<id>     # one request with every callback attempt
```

**Load test.** It runs its own callback receiver.

```bash
python loadgen.py --mode both -n 2000 -c 200                    # one after the other
python loadgen.py --mode async -n 1000 -c 100 --fail-rate 0.3   # failing receiver
```

**The work** is repeated SHA-256 hashing plus a few text counts, the same function for both endpoints.

**Callback rules**

- Network errors, 5xx, 408 and 429 are retried with growing, randomised delays, 5 tries in all. Other 4xx replies are not retried.
- Retries wait outside the workers, so a dead receiver does not hold them up.
- Each callback is signed with HMAC-SHA256 (`X-Signature`) over the timestamp and body. Redirects are not followed.
- Sending the same `Idempotency-Key` to `/async` again returns the original job.
- `ALLOW_PRIVATE_CALLBACKS=false` blocks private, loopback and cloud metadata addresses. The address is checked when the job is submitted.

**Settings** (environment variables)

| Variable | Default | What it sets |
|---|---|---|
| `WORKERS` | 32 | background workers |
| `QUEUE_MAX` | 10000 | queue size; `429` when full |
| `SYNC_CONCURRENCY` | 256 | `/sync` requests at once; `503` beyond |
| `CALLBACK_MAX_ATTEMPTS` | 5 | tries before a job is marked failed |
| `CALLBACK_TIMEOUT_S` | 5 | seconds per try |
| `CALLBACK_BACKOFF_BASE_S`, `CALLBACK_BACKOFF_MAX_S` | 0.5, 30 | retry delays in seconds |
| `CALLBACK_SECRET` | `dev-secret` | signing key |
| `ALLOW_PRIVATE_CALLBACKS` | `true` | set `false` outside local use |
| `CALLBACK_HOST_ALLOWLIST` | empty | allowed callback hosts, comma separated |
| `RATE_LIMIT_RPS`, `RATE_LIMIT_BURST` | 2000, 4000 | per client IP |
| `DB_PATH` | `data.db` | database file |

**Tests:** `pytest -q` (11 tests)

</details>

Built with Claude Code; the design decisions are mine.
