# grpc-streams-checker

Synthetic monitoring for gRPC **streams** (server-side, bidirectional and client-side) and
[unary calls](#unary-checks): opens every stream like a real client, demands real frames with valid
payloads, and exports rich Prometheus metrics you can page on.

[![CI](https://github.com/youngpabl0/grpc-streams-checker/actions/workflows/ci.yml/badge.svg)](https://github.com/youngpabl0/grpc-streams-checker/actions)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Node >= 22](https://img.shields.io/badge/node-%3E%3D22-brightgreen)](package.json)

## The problem

Uptime checks are solved for request/response APIs: hit the endpoint, read the status code, done.
Server-side streaming RPCs break that model. A stream is a channel the server holds open and pushes
messages into over time. So **the socket can be up, the handshake can succeed, the health endpoint
can be green, and yet no data is flowing.**

It gets worse in real production topologies, where a stream crosses several hops before a browser or
service consumes it:

```
client ──▶ LB ──▶ Envoy (grpc-web / HTTP/2) ──▶ backend service ──▶ upstream feed
```

Every hop is a place where the stream can silently die while everything still looks healthy:

- an **idle-timeout on the LB or proxy** quietly kills long-lived connections;
- **Envoy / grpc-web translation** can buffer or drop frames while the TCP session stays up;
- the backend keeps the stream open but its **upstream feed went quiet**, so it has nothing to push;
- the stream produces frames, but they're **garbage** (empty payloads, missing fields) after a bad deploy.

None of these are visible to an HTTP 200 probe or a gRPC health check. The only probe that answers
"is this stream actually serving valid data?" is a client that **opens the stream, reads several
frames, and checks what's inside them.** That's exactly what this checker is.

## What a check does

For every stream in your config, on every run, the checker:

1. **loads the `.proto` at runtime** (no codegen, no stale stubs: add a stream by pointing at a file);
   or, with `"reflection": true`, **fetches the schema from the server** through gRPC server reflection;
2. **opens the streaming RPC** as a real client (TLS or plaintext, optional auth metadata), natively
   or [over grpc-web](#grpc-web-checks) like a browser; a
   [bidirectional or client-side stream](#bidirectional-and-client-streaming-checks) also gets the
   request frames you configure; a [unary method](#unary-checks) gets one request and its one
   response is checked like a frame; a [scenario check](#scenario-checks) also makes a unary call
   once the stream is open and waits for the frame about what that call made;
3. **collects `minFrames` frames** (default 1; set 3 to 5 to verify *sustained* flow, not just a first burp)
   within the time budget, measuring time-to-first-frame and the largest inter-frame gap, and
   [enforcing limits on both](#timing-and-content-assertions) if you set them;
4. **validates every frame's payload** against your rules: required fields, exact matches, regexes,
   numeric ranges, fields that must change from frame to frame; with a `freshness` rule it also
   checks that the timestamp inside each frame is recent;
5. **cancels the stream** (a bidirectional stream gets its teardown frames and a half-close instead)
   and writes the outcome to Prometheus metrics.

One bad stream never fails the run; every failure mode gets its own result label:
`ok` · `timeout` · `insufficient_frames` · `slow_first_frame` · `frame_gap` · `validation_failed` ·
`stale` · `error` (with the gRPC status code).

## What it looks like

The bundled Grafana dashboard, captured from the [demo stack](#demo-stack-one-command): ten
streams, four of them healthy (two server streams, a bidirectional one and one over grpc-web through
Envoy), a slow one, one with invalid payloads, one that never sends a frame, one that serves stale
data, a flaky one that fails and recovers in turn, and one that stalls after 20 seconds. The bottom
row shows the [held subscriptions](#long-lived-subscription-hold): resets by reason, how long held
streams lived before a reset, and invalid frames on a held stream. Every panel is built on the
checker's own metrics; the dashboard ships in
[`deploy/grafana/`](deploy/grafana/grpc-streams-checker-dashboard.json).

![Grafana dashboard of the demo stack, driven by grpc-streams-checker metrics](docs/dashboard.png)

## Quick start (60 seconds, no infrastructure)

```bash
git clone https://github.com/youngpabl0/grpc-streams-checker.git
cd grpc-streams-checker && npm ci

# terminal 1: demo gRPC server with a PriceStream
node examples/demo-server.js

# terminal 2: run the checker against it
cp streams.example.json streams.json
node src/index.js --once
#  → {"stream":"price_stream",...,"result":"ok","code":null,"frames":3,"firstFrameMs":223,...}
```

Now break it and watch the checker notice:

```bash
node examples/demo-server.js --silent    # stream opens, no frames  → result: timeout
node examples/demo-server.js --broken    # frames with empty fields → result: validation_failed
node examples/demo-server.js --slow=2000 # sluggish producer        → max_inter_frame_gap_seconds grows
node examples/demo-server.js --stale     # same cached tick forever → result: stale
node examples/demo-server.js --error=UNAVAILABLE # stream fails with a status → result: error
node examples/demo-server.js --stall=20  # frames for 20 s, then silent → checks pass, a held stream resets
```

`--once` exits non-zero if any stream failed, so it works directly as a CI gate or cron probe.

## Demo stack (one command)

The whole picture with Docker only: demo gRPC servers in several states, an Envoy grpc-web proxy,
the checker, Prometheus with the bundled alert rules, and Grafana with the bundled dashboard
already provisioned.

```bash
cd deploy/docker-compose
docker compose up --build
```

| What | URL |
|---|---|
| Grafana dashboard | <http://localhost:3000> (opens on the dashboard; anonymous viewer, `admin` / `admin` to edit) |
| Prometheus, alert rules | <http://localhost:9090/alerts> |
| Checker metrics | <http://localhost:4777/metrics> |
| Metrics of the checker with short-lived tokens | <http://localhost:4778/metrics> |

The stack checks sixteen streams: four healthy (`btc_quotes` and `eth_quotes`, the bidirectional
`btc_watch`, and `btc_quotes_web` over grpc-web through Envoy), two [unary](#unary-checks) calls of
`GetPrice` (`btc_price` passes, `broken_price` gets an empty answer: `validation_failed`), one quiet but healthy
(`quiet_quotes`: a frame every 2 seconds, configured with [`expectedGapMs`](#timing-and-content-assertions)
alone), one slow (`slow_quotes`: big
inter-frame gaps, the occasional `insufficient_frames`), one with empty payloads (`broken_quotes`:
`validation_failed`), one that opens and never sends a frame (`silent_quotes`: `slow_first_frame`
after 1 second, from `"maxFirstFrameMs": 1000`; its held subscription never gets a frame, so
`GrpcStreamHoldNotDelivering` fires), one that
keeps re-sending one cached, ever older tick (`stale_quotes`: `stale` under a 10-second freshness
rule), and one flaky server (`flaky_quotes`, three probes per run) that cycles through normal, slow,
broken, silent and `UNAVAILABLE` every 3 minutes, so failures and recoveries show up on the graphs.
`pool_quotes` checks three replicas behind one name, `demo-pool`, with
[`perEndpoint`](#every-replica-on-its-own-perendpoint): two pass, the silent one fails every run and
fires `GrpcStreamDown` for its `endpoint` alone; its
[`infoLabels`](#custom-labels) export the host name of the replica behind each endpoint in
`grpc_stream_last_frame_info`. `btc_quotes` and `silent_quotes` carry the
[custom label](#custom-labels) `team="pricing"`, which reaches the `GrpcStreamDown` alert of
`silent_quotes`.
Two [scenario checks](#scenario-checks) create an alert with `CreateAlert` and wait for its event
on `WatchAlerts`, then delete it: `alert_scenario` passes; `lost_alerts` runs against a server that
drops the events, so every check ends with `timeout` while its cleanup still deletes the alert
(the `demo-broken` log shows `alert alert-N deleted, 0 held`).
Two more streams also hold a subscription open ([`hold`](#long-lived-subscription-hold)): `stalling_quotes`, whose server
sends frames for 20 seconds and then keeps every stream open and silent, so each check passes while
the held stream is reset by `silence` about every 26 seconds and `GrpcStreamHoldResetting` fires
within a few minutes; and `broken_quotes`, whose held frames all fail its `expect` rule, so
`grpc_stream_hold_invalid_frames_total` grows and `GrpcStreamHoldInvalidFrames` fires after 5
minutes. A second checker, `checker-auth`, checks `auth_quotes` on a server that accepts only a
valid token, with [short-lived tokens](#short-lived-tokens) it fetches itself from a token
endpoint (60-second JWTs, requests signed with AWS SigV4). Stop it with `docker compose down -v`.

To have [Grafana Alloy](#grafana-alloy) scrape the checker instead of Prometheus, start the stack with
`docker compose -f docker-compose.yml -f docker-compose.alloy.yml up --build`.

The dashboard JSON lives in
[`deploy/grafana/grpc-streams-checker-dashboard.json`](deploy/grafana/grpc-streams-checker-dashboard.json)
and imports into any Grafana as is (Dashboards > New > Import; pick your Prometheus data source in
the variable at the top).

## Configuration

```jsonc
{
  "addr": "localhost:50051",        // default target for all streams
  "dc": "dev",                      // datacenter label on every metric
  "tls": false,                     // TLS on by default; false = plaintext
  "intervalSeconds": 30,            // how often to re-check (daemon mode)
  "firstFrameTimeoutMs": 5000,      // budget for collecting minFrames
  "minFrames": 3,                   // frames to demand per check (sustained flow)
  "protoIncludeDirs": ["protos"],   // resolve `import` statements inside protos
  "labels": { "env": "prod" },      // optional: custom labels of every stream, see "Custom labels"

  "auth": {                         // optional; ${VARS} expand from the environment
    "token": "${GRPC_TOKEN}",       // → authorization: Bearer <token>
    // "tokenSource": { "url": "https://..." }, // instead of "token": fetch and refresh it, see "Short-lived tokens"
    // "header": "accesstoken",     // header for the token (default "authorization")
    // "scheme": "",                // word before the token (default "Bearer"; "" sends the bare token)
    "metadata": { "x-tenant": "${TENANT_ID}" }
  },

  "webhook": {                      // optional; POST when a stream turns failing or ok again
    "url": "${STATE_WEBHOOK_URL}",  // http or https; ${VARS} expand from the environment
    "headers": { "authorization": "Bearer ${WEBHOOK_TOKEN}" }
  },

  "streams": [
    {
      "name": "price_stream",              // metric label + --only key
      "proto": "protos/price.proto",       // path to the .proto file
      "package": "example.v1",
      "service": "PriceService",
      "method": "PriceStream",             // any RPC: server-side, bidirectional, client-side, unary
      "request": { "symbol": "BTCUSD" },   // request message for the call
      // "requests": [{...}, {...}],       // instead of "request": frames for a bidirectional or client stream
      // "requestDelayMs": 500,            // pause between the "requests" frames
      // "teardown": [{...}],              // bidirectional: frames sent before the half-close
      // "trigger": { "method": "CreateAlert", "request": {...} }, // a call that must cause a frame, see "Scenario checks"
      // "cleanup": { "method": "DeleteAlert", "request": { "id": "${trigger.id}" } }, // undoes it after the check
      // "transport": "grpc-web",          // call through a grpc-web proxy over HTTP (default "grpc")
      "minFrames": 3,                      // per-stream override
      "timeoutMs": 10000,                  // per-stream override
      "maxFirstFrameMs": 2000,             // no first frame within this -> result: slow_first_frame
      // "maxGapMs": 3000,                 // no next frame within this -> result: frame_gap
      // "expectedGapMs": 2000,            // normal time between frames: derives the three above
      "intervalSeconds": 300,              // per-stream override: check this stream every 5 minutes
      // "probesPerRun": 3,                // calls per run at once, each on its own connection (1 to 100)
      // "perEndpoint": true,              // check every address of the addr's host name on its own
      // "hold": { "maxSilenceSeconds": 10 }, // also keep one subscription open, see "Long-lived subscription"
      // "labels": { "team": "payments" },    // custom labels of this stream's series, over the top-level ones
      // "infoLabels": { "version": "meta.version" }, // labels of grpc_stream_last_frame_info from the last frame
      "addr": "other-host:443",            // per-stream override
      "tls": true,                         // per-stream override
      "expect": {                          // payload validation, per frame
        "fields": ["symbol", "price", "ts"],      // must exist & be non-empty
        "match": { "symbol": "BTCUSD" }           // exact match…
        // "match": { "symbol": "/^BTC/" }        // …or /regex/ (a broken one: exit code 2)
        // "range": { "price": { "min": 0 } },    // numeric bounds
        // "changes": ["ts"]                      // must change within a check
      },
      "freshness": {                       // optional: data must be recent
        "field": "ts",                     // dotted path to the frame's timestamp
        "maxAgeSeconds": 10                // older than this -> result: stale
        // "maxFutureSeconds": 5           // further ahead -> validation_failed (invalid_timestamp)
        // "unit": "ms"                    // only for epoch numbers; guessed if omitted
      }
    }
  ]
}
```

`firstFrameTimeoutMs` (per stream: `timeoutMs`) is the budget for the whole check: it covers all
`minFrames` frames, not only the first one. Set it above the expected time to the first frame plus
(`minFrames` - 1) times the longest normal gap between frames, with margin. A quiet but healthy
stream that sends a frame every 2 seconds needs more than 8 seconds plus the first-frame time for
`minFrames: 5`; with `timeoutMs: 3000` it fails every check with `insufficient_frames`.

A stream whose budget is raised for a quiet cadence must also bound the first frame and the gaps:
with `timeoutMs: 18000` alone, a first frame 15 seconds late or a 10-second gap still passes, and
a silent stream fails only after 18 seconds. [`maxFirstFrameMs` and
`maxGapMs`](#timing-and-content-assertions) bound them; `expectedGapMs` sets all three from one
number, the normal time between two frames:

```json
{ "name": "quiet_stream", "minFrames": 5, "expectedGapMs": 2000 }
```

gives `maxGapMs` 3000 (1.5 x 2000), `maxFirstFrameMs` 5000 (the global `firstFrameTimeoutMs`) and
`timeoutMs` 18000 (5000 + 4 x 3000 + 1000). The stream passes at its normal pace, a silent stream
fails with `slow_first_frame` after 5 seconds, a first frame later than that or a gap over 3
seconds fails at once. The checker logs a [config warning](#timing-and-content-assertions) for a
budget that is too short for the stream's own limits and for a long budget with no first-frame
limit.

### Bidirectional and client-streaming checks

The checker reads the kind of call from the method in the schema (the `.proto` file or server
reflection); the config only says what to send.

- **Bidirectional** (`rpc M(stream A) returns (stream B)`): once the stream is open the checker
  sends the frames in `requests` in order, `requestDelayMs` apart (back to back if unset). Every
  response frame gets the usual checks: `minFrames`, time to first frame, the largest inter-frame
  gap, `expect` and `freshness`. The check passes when `minFrames` valid frames have arrived **and**
  every request frame has been sent, so a later frame (a filter update, say) goes out mid-stream
  while the responses are still being checked. Then the checker leaves like a real client: it sends
  the `teardown` frames, if any, half-closes its side and waits for the server to end the call. A
  server that keeps the call open is cut off at the call deadline (`timeoutMs` plus 1 second); the
  result is already decided by then. The teardown frames also go out when a check fails while the
  stream is still open.
- **Client-side streaming** (`rpc M(stream A) returns (B)`): the checker sends the `requests`
  frames, half-closes and checks the single response with `expect` and `freshness`. The global
  `minFrames` does not apply (there is one response), and a per-stream `minFrames` above 1 is an
  error; no response within `timeoutMs` gives `result="timeout"`.
- A single `request` works as a one-frame `requests` list. `requests` on a server-streaming or
  unary method, or `teardown` on anything but a bidirectional one, stops the checker with exit code
  2 when the stream's `proto` file declares the method, and ends the check with `result="error"`
  and a message that says why when the method comes through server reflection.
- At startup `requests` and `teardown` must be non-empty arrays of objects, `request` and
  `requests` are not allowed together, and sending all `requests` frames must fit in the check
  budget: (frames - 1) x `requestDelayMs` below `timeoutMs`. A bad value stops the checker with exit
  code 2 and names the setting.

Example: a delivery tracker with
`rpc WatchDeliveries(stream WatchRequest) returns (stream DeliveryEvent)`. Open the stream and
subscribe to two zones, expect at least 3 `DeliveryEvent` frames within 5 s with `status` and
`updated_at` set, then unsubscribe and close:

```json
{
  "name": "deliveries_watch",
  "proto": "protos/dispatch.proto",
  "package": "dispatch.v1",
  "service": "DispatchTracker",
  "method": "WatchDeliveries",
  "requests": [{ "action": "subscribe", "zone_ids": ["eu-central-1", "eu-west-2"] }],
  "teardown": [{ "action": "unsubscribe", "zone_ids": ["eu-central-1", "eu-west-2"] }],
  "minFrames": 3,
  "timeoutMs": 5000,
  "expect": { "fields": ["status", "updated_at"] }
}
```

To also require recent data, add `"freshness": { "field": "updated_at", "maxAgeSeconds": 30 }`. To
change the subscription mid-stream, put the second frame in `requests` and set `requestDelayMs`.

Try it: the demo server also serves `WatchPrices` (bidirectional: subscribe, ticks, unsubscribe) and
`RecordTicks` (client stream: send ticks, get a count), and `streams.example.json` checks both
(`price_watch`, `tick_recorder`).

### Unary checks

A unary method (`rpc M(A) returns (B)`) is checked as one call: the checker sends `request`, waits
for the one response within `timeoutMs` and checks it the way it checks a frame. The kind comes from
the method in the schema (the `.proto` file or server reflection); nothing in the config says it.

```json
{
  "name": "btc_price",
  "proto": "examples/price.proto",
  "package": "example.v1",
  "service": "PriceService",
  "method": "GetPrice",
  "request": { "symbol": "BTCUSD" },
  "maxFirstFrameMs": 2000,
  "expect": { "fields": ["symbol", "price", "ts"], "match": { "symbol": "BTCUSD" } },
  "freshness": { "field": "ts", "maxAgeSeconds": 10 }
}
```

- The results are those of a stream: `ok`, `timeout` (no answer within `timeoutMs`), `error` with
  the gRPC status the server answered, `validation_failed`, `stale`, and `slow_first_frame` when
  `maxFirstFrameMs` is set: it limits the response time and ends the check when it runs out. The
  metrics, alerts, dashboard, check log and webhook are the same; the response time is the time to
  first frame (`grpc_stream_first_frame_duration_seconds`), and `frames` is 1.
- What applies: `request`, `timeoutMs`, `maxFirstFrameMs`, `expect` (`fields`, `match`, `range`),
  `freshness`, `probesPerRun` (K calls at once, each on its own connection), `perEndpoint` (one
  call per address), `"transport": "grpc-web"` (one response frame, then the trailers), `auth`
  with `tokenSource`, `intervalSeconds`, `addr`, `tls`.
- The global `minFrames` is for streamed responses and does not apply. The settings that need a
  stream are errors: a per-stream `minFrames` above 1, `maxGapMs`, `expectedGapMs`,
  `expect.changes`, `requests`, `teardown` and `hold`. When the stream names a `proto` file the
  checker reads the method from it at startup and on every reload and stops with exit code 2,
  naming the stream and the setting. With `"reflection": true` the method is known only once the
  server answers, so such a check ends with `result="error"` and the same message (and `hold`
  logs `stream cannot be held`).
- A client-streaming method also returns one response, so the same rules hold for it: a per-stream
  `minFrames` above 1 is an error there too.

Try it: the demo server serves `GetPrice`, and `streams.example.json` checks it (`price_quote`).

### Scenario checks

A notification stream is quiet until something happens: a check that only waits for frames
cannot tell a healthy stream from a broken one. A scenario check makes it happen and waits for the
result. With a `trigger`, once the stream is open the checker makes one unary call (create an
alert, place a test order) and passes when the frame about what that call made arrives on the
stream within the budget. A `cleanup` call undoes it after the check.

```json
{
  "name": "alert_scenario",
  "proto": "examples/price.proto",
  "package": "example.v1",
  "service": "PriceService",
  "method": "WatchAlerts",
  "trigger": {
    "method": "CreateAlert",
    "request": { "symbol": "BTCUSD", "above": 100000, "note": "check ${CHECK_ID}", "expires_at": "${NOW_SECONDS+180}" }
  },
  "cleanup": { "method": "DeleteAlert", "request": { "id": "${trigger.id}" } },
  "maxFirstFrameMs": 1000,
  "expect": {
    "fields": ["ts"],
    "match": { "type": "created", "alert.id": "${trigger.id}", "alert.note": "check ${CHECK_ID}" }
  }
}
```

- `trigger` and `cleanup` are unary calls: `method` (required), `request`, and optionally
  `service`, `package` (default: the stream's), `addr` (default: the stream's target, and with
  [`perEndpoint`](#every-replica-on-its-own-perendpoint) the stream's endpoint, so each replica both
  takes the call and delivers the frame; with its own `addr` the call goes there, for example
  through a balancer while the stream is checked replica by replica) and `proto` (default: the
  stream's `proto`; without one, [server reflection](#server-reflection-no-proto-files) of the
  call's target). The stream's TLS setting and [`auth`](#short-lived-tokens), a token source
  included, apply to both calls.
- Placeholders: `${CHECK_ID}` is a random id the checker makes for each check (each probe with
  `probesPerRun`); `${trigger.<field>}` is a field of the trigger's response, a dotted path such as
  `${trigger.alert.id}`; any other `${NAME}` in a request, except the time placeholders below, is an
  environment variable, as in `auth`.
  `trigger.request` takes `${CHECK_ID}` and environment variables, `cleanup.request` all three,
  and `expect.match` `${CHECK_ID}` and trigger fields. A value that is only `${trigger.<field>}`
  keeps the field's type (a number, a boolean, a message); inside text it is put in as text. A
  trigger field that is missing or empty in the response fails the check with `result="error"`
  (in a cleanup request: the cleanup fails).
- Time placeholders: `${NOW_SECONDS}`, `${NOW_MS}` and `${NOW_RFC3339}` are the time at which the
  call is made, as Unix seconds, Unix milliseconds and an RFC 3339 UTC timestamp with milliseconds
  (`2026-12-21T12:03:00.250Z`), each with an optional signed offset in whole seconds:
  `${NOW_SECONDS+180}` is three minutes after the call, `${NOW_MS-5}` five seconds before it,
  `${NOW_RFC3339+180}` three minutes after it. They are filled anew for every trigger and cleanup
  call, so the value moves from check to check. A value that is only `${NOW_SECONDS...}` or
  `${NOW_MS...}` becomes a number, which fits an `int64` field and the `seconds` of a
  `google.protobuf.Timestamp` (`"expires": { "seconds": "${NOW_SECONDS+180}" }`); inside text it
  is put in as text. They work only in `trigger.request` and `cleanup.request`; anywhere else in
  the config (the stream's own `request` or `requests`, `expect.match`, a `/regex/`, `auth`) they
  are a config error, as is a malformed offset (`${NOW_SECONDS + 180}`, `${NOW_MS+1.5}`) or one
  above about 100 years. In these two requests the names are never environment variables: an
  environment variable `NOW_SECONDS`, `NOW_MS` or `NOW_RFC3339` is not used there, and the config
  load logs a warning when one is set. Longer names such as `${NOW_SECONDS_LATE}` stay
  environment variables.
- When the stream is open: when the server sends its response headers, or the first frame, or
  `trigger.delayMs` after the call starts (default 1000 ms), whichever comes first. A server that
  sends its headers once it has registered the subscription (`call.sendMetadata()` in grpc-js,
  `SendHeader` in Go) lets the trigger go out at once. Without that, set `trigger.delayMs` to the
  time the server needs to register a new subscriber; it must be below the check budget.
- Which frame counts: the `expect.match` entries with `${CHECK_ID}` or a trigger field recognise
  the frame about what the trigger made; at least one is required. Every other frame (heartbeats,
  events of other clients) is ignored, not a validation failure. The frame that matches them must
  then pass the rest of `expect` (`fields`, the other `match` entries, `range`) and `freshness`,
  else `result="validation_failed"` or `stale`. Frames before the trigger went out are never
  counted; a frame that comes while the trigger is in flight is kept and judged once it answers.
  `/regex/` values cannot hold placeholders.
- Results: `ok`; `error` when the trigger fails, with its gRPC status in `code` and a message
  like `trigger PriceService/CreateAlert failed: 14 UNAVAILABLE: ...`, or does not answer within
  the budget (`DEADLINE_EXCEEDED`); `timeout` when no matching frame comes within `timeoutMs`,
  with a message that says whether the stream sent nothing after the trigger
  (`... the stream sent no frame after the trigger (check id ...)`) or sent other frames only
  (`... none of the 4 frames after the trigger matched (check id ...)`); `slow_first_frame`
  with `maxFirstFrameMs`, which here limits the time from the trigger's answer to the matching
  frame. The time to first frame (`grpc_stream_first_frame_duration_seconds`, `firstFrameMs` in
  the log) is that time too, 0 for a frame that came before the answer. `frames` is 1 for a passed
  check; ignored frames are not counted in `frames` or `grpc_stream_frames_total`.
- Cleanup: made after every check whose trigger answered, pass or fail, timeouts included, with
  the same placeholders, and only then does the check end. A check that ends while the trigger is
  still in flight waits for its answer and cleans up if it answered. `cleanup.timeoutMs` (default
  5000) bounds the call. A failed cleanup does not change the result: it is logged at level 40
  (`cleanup call failed, the object made by the trigger may be left`, with `code` and `error`),
  counted in `grpc_stream_cleanup_total{result="error"}` and fires `GrpcStreamCleanupFailing`.
  A trigger that runs out of time may still have made its object, and the checker never learns
  its id: put `${CHECK_ID}` in the trigger request to find such leftovers. On SIGTERM or SIGINT
  the checker ends the scenario checks in progress and makes their cleanups before it exits
  (a trigger still in flight is waited for, within the check budget); keep the shutdown grace
  period, 30 seconds by default in Kubernetes, above the budget plus `cleanup.timeoutMs`.
- What works with a trigger: `maxFirstFrameMs`, `expect` (`fields`, `match`, `range`),
  `freshness`, `infoLabels` (from the matching frame), `labels`, `probesPerRun` (every probe its
  own trigger, check id and cleanup), `perEndpoint`, `reflection`, `auth`, `intervalSeconds`,
  `timeoutMs`. The global `minFrames` does not apply. Config errors (exit code 2, naming the
  stream and the setting): a stream method that is not server-streaming, a trigger or cleanup
  method that is not unary (both caught at startup when the `proto` file names them, else at the
  check), `hold`, `"transport": "grpc-web"`, `requests`, `teardown`, a per-stream `minFrames` above
  1, `maxGapMs`, `expectedGapMs`, `expect.changes`, an unknown setting in `trigger` or `cleanup`,
  `cleanup` without `trigger`, `${trigger.<field>}` in `trigger.request`, `${CHECK_ID}` or a
  trigger field in the stream's own `request` or in `expect.match` of a stream without a trigger,
  a time placeholder outside `trigger.request` and `cleanup.request` or with a malformed offset.

Try it: the demo server serves `CreateAlert`, `DeleteAlert` and `WatchAlerts` (a `created` event per
new alert, a `heartbeat` every second), and `streams.example.json` checks them (`alert_scenario`).
`CreateAlert` refuses an alert whose `expires_at` is missing or not in the future
(`INVALID_ARGUMENT`), so the check passes only because `${NOW_SECONDS+180}` is filled at each call;
the server logs every alert with its expiry, like
`alert alert-7 created, 1 held, expires_at 1797854580 (in 180 s)`.
`node examples/demo-server.js --drop-alerts` answers `CreateAlert` but sends no event: the check
ends with `slow_first_frame` (`timeout` without `maxFirstFrameMs`), and the server's log shows
every alert deleted again.

### grpc-web checks

Browsers cannot speak native gRPC, so web clients call streams over
[grpc-web](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-WEB.md) through a proxy, usually
Envoy with the `grpc_web` filter. That proxy is one more hop where a stream can break while the
backend is fine: a missing route, a route timeout that cuts long streams, a filter that buffers
frames. A native check against the backend does not see it. A stream with
`"transport": "grpc-web"` takes the browser's path instead:

```json
{
  "name": "btc_quotes_web",
  "addr": "envoy:8080",
  "transport": "grpc-web",
  "tls": false,
  "proto": "examples/price.proto",
  "package": "example.v1",
  "service": "PriceService",
  "method": "PriceStream",
  "request": { "symbol": "BTCUSD" },
  "expect": { "fields": ["symbol", "price", "ts"] }
}
```

- The checker POSTs the request to `http(s)://<addr>/<package>.<service>/<method>` with
  `content-type: application/grpc-web+proto` (binary framing) and reads the response frames as they
  arrive. `addr` is the proxy's host and port; `tls` (per stream or top level) picks `https` (`true`,
  the default) or `http` (`false`). `auth` goes out as HTTP headers, the call deadline as
  `grpc-timeout`.
- Every assertion works as on a native stream: `minFrames`, time to first frame, the largest
  inter-frame gap, `expect`, `freshness`, and the same results and metrics. The status comes from
  the trailers frame (or the headers of a trailers-only response); a non-zero status gives
  `result="error"` with its code. An HTTP error from the proxy maps to a gRPC code as gRPC maps it
  (502, 503, 504 and 429 to `UNAVAILABLE`, 401 to `UNAUTHENTICATED`, 403 to `PERMISSION_DENIED`,
  404 to `UNIMPLEMENTED`, 400 to `INTERNAL`, others to `UNKNOWN`); a connection failure is
  `UNAVAILABLE`.
- Unary methods work too: the response is one frame before the trailers.
- Not supported: client-side streaming and bidirectional calls (grpc-web has none), so `requests`
  and `teardown` with grpc-web, and a `proto` file that declares such a method, stop the checker at
  startup with exit code 2; server reflection (it is a bidirectional call), so a grpc-web stream needs a
  `proto` file; the text format `application/grpc-web-text` and compressed frames.

The [demo stack](#demo-stack-one-command) runs Envoy
([`deploy/docker-compose/envoy.yaml`](deploy/docker-compose/envoy.yaml)) in front of the healthy
demo server and checks `btc_quotes_web` through it.

### Per-stream check interval

In daemon mode every stream runs on its own timer. A stream with `intervalSeconds` is checked that
often; the others use the top-level `intervalSeconds` (default 30). A heavy or rate-limited stream
can be checked every 5 minutes while the rest stay at 30 seconds, with one line in its stream
definition:

```json
"intervalSeconds": 300
```

- If a stream's previous check is still running when its timer fires, that stream skips the tick
  and logs a warning; other streams are not held up.
- `--once` checks every stream once, whatever its interval.
- The value must be a positive number of seconds; a bad one stops the checker with exit code 2 and
  names the stream.
- The bundled alert rules are tuned for checks every 30 seconds; see [Alerting](#alerting) for
  streams checked much less often.

### Several probes per run

A stream behind a balancer is often served by several replicas. If one replica accepts the stream
and never sends a frame, the clients that land on it get nothing, but a check that opens one
stream per run reaches one replica per run and fails only now and then: with one silent replica of
three, about one run in three. `GrpcStreamDown` needs 2 minutes of failed checks in a row, so it
may never fire. With `probesPerRun` one run makes that many calls of the stream at the same time:

```json
"probesPerRun": 3
```

- Each probe opens its own connection (the tests count the client connections at the server), so
  a balancer that picks a backend per connection, such as a TCP load balancer or a Kubernetes
  Service through kube-proxy, can send each probe to another replica, and one that picks per call
  sees K separate calls. grpc-web probes are separate HTTP requests, each on its own connection
  too.
- The run is one check: it is `ok` only if every probe is `ok`. Otherwise the run takes the result,
  code, error and failed rule of the first failed probe. `grpc_stream_up`,
  `grpc_stream_check_total`, the error budget alerts, the state webhook and `--once` (with `--only`
  as well) count the run once.
- The measurements of the run are the worst of its probes: the longest time to first frame, the
  largest gap and data age, the fewest frames. The first-frame histogram gets one observation per
  run, the slowest probe's, and only when every probe got a frame; the gap gauge, likewise, only
  when every probe measured a gap. `grpc_stream_frames_total` counts the frames of all probes.
- `grpc_stream_probe_success_ratio` is the share of probes that passed in the last check, from 0
  to 1, exported only for streams with `probesPerRun` above 1. A value between 0 and 1 while the
  stream fails says that some replicas answer and some do not; 0 says that none answers. The check
  log line carries `probes` and `probesOk` (`null` with one probe).
- How many: with a strict round robin over N replicas and no other client in between, N probes
  reach every replica on every run. When the pick is random, or other traffic moves the rotation,
  one run misses one broken replica of N with a chance of ((N-1)/N)^K for K probes: for one broken
  replica of 3, K = 3 misses it in about 30% of runs (8/27) and K = 6 in about 9% (64/729),
  against 67% with one probe. The share of failed runs is 1 - (1 - 1/N)^K, so with K = N it is
  still only about 63% to 70% (N from 3 up), and `grpc_stream_up` flaps: `GrpcStreamDown` needs
  2 minutes of failed runs in a row. Make K a few times N, and watch
  `grpc_stream_probe_success_ratio` rather than `grpc_stream_up`: with one silent replica of N it
  stays near (N-1)/N on every run, for example
  `max_over_time(grpc_stream_probe_success_ratio[10m]) < 1` (no run in 10 minutes had every probe
  pass).
- The cost: every run opens K streams at once, on K connections, and K times the server work. The
  value must be an integer from 1 to 100 (default 1, one probe, the behaviour without the
  setting); a bad value stops the checker with exit code 2 and names the stream.
- A bidirectional or client-streaming probe sends its `requests` and `teardown` like a single check
  does, once per probe.
- The probes still see the service from where the checker runs: one network path, one zone, one
  balancer in front. Replicas that this balancer does not route to stay unchecked.
- Where the replicas have addresses of their own, a headless Kubernetes Service or a DNS name with
  several A or AAAA records, [`perEndpoint`](#every-replica-on-its-own-perendpoint) checks each of
  them on every run instead of hoping that the probes reach it.

### Every replica on its own (perEndpoint)

When one name resolves to the address of every replica, the checker can check each address itself:

```json
{ "name": "price_stream", "addr": "price-headless.prod.svc.cluster.local:50051", "perEndpoint": true }
```

- On every run the checker resolves the host of `addr` (the stream's or the global one) to all its
  IPv4 and IPv6 addresses, with the same lookup as gRPC itself (`dns.lookup`, so `/etc/hosts` and
  the search domains count), and checks every address at once, each on its own connection. A
  silent replica of N fails on every run, not in one run of N.
- Every address gets its own series: the per-stream check metrics (`grpc_stream_up`,
  `grpc_stream_check_total` and the others of the [check](#metrics), not the hold metrics) carry
  the label `endpoint`, `ip:port` (`[ip]:port` for IPv6), and every check writes its own log line
  with `endpoint`. Streams without `perEndpoint` have no `endpoint` label, as before.
- TLS and the HTTP/2 authority still use the host name: the checker connects to the address and
  names the host in TLS (server name and certificate check, `grpc.ssl_target_name_override`) and
  in `:authority` (`grpc.default_authority`), so a certificate issued for the name and a proxy or
  server that routes by virtual host work as they do through the name.
- An address that leaves DNS (a pod scaled down or replaced) loses its series at the next run; a
  new one starts with its counters at 0. `GrpcStreamDown` and the other alerts fire per
  endpoint and name it; `GrpcStreamSeriesAbsent` stays quiet while the stream has series left, so
  a rolling deploy that replaces every pod IP is no alert.
- A failed lookup (the name is gone, DNS is down) is a failed check of the stream: result `error`
  with the error `cannot resolve <host>: <code>` (for example `ENOTFOUND`), recorded on the
  stream's series without `endpoint`. The series of the known endpoints stay as they were until a
  lookup succeeds again, which removes that series. If the lookup keeps failing,
  `GrpcStreamDown` fires for the stream without an endpoint.
- The outcome of the run for `--once` and the state webhook is the stream's: failing if any
  endpoint failed, with the error of the first failed one prefixed by its address.
- When it cannot help: replicas hidden behind one address (a Kubernetes ClusterIP Service, a load
  balancer, a proxy) give one endpoint. Use [`probesPerRun`](#several-probes-per-run) there.
- Cardinality: every per-stream series exists once per address, so the series of the stream times
  the number of replicas. A rollout that replaces the pods replaces the series too.
- Cost: every run opens one stream per address at once.
- Kubernetes: a headless Service (`clusterIP: None`) with the pods' port gives one A record per
  ready pod:

  ```yaml
  apiVersion: v1
  kind: Service
  metadata: { name: price-headless, namespace: prod }
  spec:
    clusterIP: None
    selector: { app: price }
    ports: [{ name: grpc, port: 50051 }]
  ```

  with `"addr": "price-headless.prod.svc.cluster.local:50051"` in the stream. Pods that are not
  ready are left out of the records, so the checker sees the replicas that clients are sent to.
- Limits, as config errors (exit code 2): `perEndpoint` must be `true` or `false`; `addr` must be
  `host:port` or `host` (a name or an IP address, no scheme such as `dns:///` or `unix:`);
  `"transport": "grpc-web"` cannot be used with it, because the grpc-web client connects by URL and
  cannot pin one address while keeping the host name for TLS and the `Host` header; neither can
  `probesPerRun` above 1, since every address is checked on every run already. A stream with
  [`hold`](#long-lived-subscription-hold) keeps one subscription through the name, and its hold
  metrics have no `endpoint`.

### Long-lived subscription (hold)

A check opens a fresh stream, reads `minFrames` frames and cancels it, usually within a second. Two
failures of long-lived streams never show up in such a check, whatever its settings:

- **a stall after the check window**: the server sends frames for a few seconds, then the stream
  stays open and silent. Every fresh stream looks healthy, and every client that stays subscribed
  stops getting data;
- **a cut at a fixed age**: a proxy or balancer resets every stream after its route timeout, idle
  timeout or maximum stream duration (seconds to minutes), while the replicas are healthy. A check
  that ends in under a second never reaches that age.

With `hold` on a stream the checker also keeps one subscription of that stream open, next to the
periodic checks, and reports what happens to it:

```json
"hold": { "maxSilenceSeconds": 10 }
```

- The held stream opens at startup (and after a config reload, for a new or changed stream) with
  the target, TLS, auth metadata, request and schema (`proto` or `reflection`) of the check, on its
  own connection and with no deadline. It is read until it ends; the periodic check of the stream,
  its metrics, alerts, log line and webhook stay exactly as they are.
- It ends in one of three ways, a reset with a `reason`: `silence` (no frame for
  `maxSilenceSeconds` since the last one; the checker cancels the call), `ended` (the server closed
  the stream with status OK) or `error` (any other status, such as `UNAVAILABLE` from a proxy that
  reset it; Envoy's route `max_stream_duration` ends the stream mostly as `INTERNAL`, an HTTP/2
  `RST_STREAM`, and sometimes as `DEADLINE_EXCEEDED`, its `stream_idle_timeout` as `INTERNAL`). Then
  it is opened again after a backoff: 1 s, doubling up to 30 s, back to 1 s once a frame arrives.
- A reset counts only if the held stream delivered at least one frame since it was opened. An
  attempt that gets no frame (target down, a stream that never sends) is retried with the same
  backoff and logged, but it is no reset: the reset metrics mean "a working subscription was cut or
  went silent". Such attempts count in the gauge `grpc_stream_hold_consecutive_failures`, attempts
  in a row that got no frame, back to 0 on the first frame; `GrpcStreamHoldNotDelivering` fires on
  it, so the hold reports a subscription that never delivers on its own, also for a stream
  checked rarely. An attempt on a stream that opens and stays silent lasts `maxSilenceSeconds`, so
  with `maxSilenceSeconds: 10` the gauge reaches 3 after about 33 seconds (10 s, then 1 s and 2 s
  of backoff between the attempts).
- With `expect` on the stream, every held frame is also checked against its `fields`, `match` and
  `range` rules, the same rules and wording as in a check. An invalid frame does not end or reset
  the held stream; it counts in `grpc_stream_hold_invalid_frames_total{rule}` (`missing_field`,
  `mismatch`, `out_of_range`). This catches a subscription that starts to deliver bad data after a
  while, while every fresh stream of a check is still valid. `expect.changes` and `freshness` stay
  with the check: they compare the frames of one check, and the held stream already resets by
  `silence` when it delivers nothing.
- Metrics (labels `stream`, `method`, `addr`, `dc`): `grpc_stream_hold_resets_total{reason}`
  (all three reasons start at 0), the histogram `grpc_stream_hold_duration_seconds` of how long a
  held stream lived before its reset (buckets 0.5 s, 1 s, 2 s, 5 s, 15 s, 30 s, 1 min, 5 min,
  15 min, 1 h, 6 h, 1 d: a proxy that cuts streams at one fixed age puts every observation in one
  bucket), `grpc_stream_hold_last_frame_timestamp_seconds` (absent until the first frame),
  `grpc_stream_hold_frames_total` (its rate is the cadence a subscribed client sees, invalid frames
  included), `grpc_stream_hold_consecutive_failures` (starts at 0) and, for a stream with `expect`,
  `grpc_stream_hold_invalid_frames_total{rule}` (the rules its `expect` sets start at 0). The last
  frame time and the two frame counters are read from memory at scrape time, so a fast stream
  costs no metric update per frame.

  ```promql
  # age of the data a subscribed client has, in seconds
  time() - grpc_stream_hold_last_frame_timestamp_seconds
  # resets of the held subscription in the last 15 minutes, by reason
  sum by (stream, reason) (increase(grpc_stream_hold_resets_total[15m]))
  ```

- The alert `GrpcStreamHoldResetting` (warning) fires when the held subscription of a stream was
  reset 3 times or more in 30 minutes, `GrpcStreamHoldInvalidFrames` (warning) when its frames kept
  failing the `expect` rules for 5 minutes, `GrpcStreamHoldNotDelivering` (warning) when 3 or more
  attempts in a row got no frame for 2 minutes; see [Alerting](#alerting).
- Resets at one fixed age usually come from a proxy. Envoy's route `timeout` defaults to 15 seconds
  and covers the whole response, a stream included: behind a route with no `timeout` field every
  held stream is cut about 15 seconds after it opens, with reason `error`, and
  `grpc_stream_hold_duration_seconds` puts every reset into the bucket from 15 to 30 seconds. Set
  `timeout: 0s` on routes that carry long-lived streams (and bound them with `max_stream_duration`
  if needed). There is no alert on the age of
  the last frame: after a `silence` reset the stream is opened again and the age drops, so the age
  alone flaps. Use the expression above on dashboards.
- Log lines: `held stream reset` (level 40) for every reset, with the stream labels and `reason`,
  `code` (gRPC status, `OK` for `ended`, `null` for `silence`), `ageSeconds`, `frames` and
  `error`; `held stream delivering` (level 30) on the first frame after every open, with the
  number of `resets` so far; `held stream got no frame, opening it again after a backoff` at level
  40 for the first failed attempt in a row and at debug level for the next ones; `held stream frame
  failed validation` (level 40) on the first invalid frame after a valid one, with the `rule` and
  `error` of that frame, so a run of invalid frames logs one line.
- Choosing `maxSilenceSeconds`: above the longest normal gap between frames of the stream, with
  margin, the same reasoning as for the check budget. A stream that is quiet for a minute at night
  needs more than 60; a value below its normal gaps counts `silence` resets on a healthy stream.
- Server-streaming methods only. `hold` together with `requests`, `teardown` or
  `"transport": "grpc-web"`, an unknown key in the block or a `maxSilenceSeconds` that is not a
  positive number (at most 2147483.647) stops the checker with exit code 2, and so does a method
  that the stream's `proto` file declares as unary, client-streaming or bidirectional. With server
  reflection such a method is logged once when the schema loads (`stream cannot be held`, level
  50) and not held.
- Limits: one held stream sees one replica and one network path. A restart of the checker,
  or a deploy of the server that closes the stream, causes a reset by design, which the alert's
  threshold allows for. `--once` holds nothing; `--only` holds only the streams it names. A config
  reload leaves the hold of an unchanged stream running; a removed or changed stream's hold is
  cancelled and its series removed, and no reset is counted for a cancel by the checker itself
  (reload or shutdown).

### Custom labels

One checker often watches the streams of several teams. `labels` adds labels of your own to every
series of a stream, so Alertmanager can route its alerts and dashboards can filter by them;
`infoLabels` exports which backend object answered the last check.

```json
{
  "labels": { "env": "prod" },
  "streams": [
    { "name": "btc_quotes", "...": "...", "labels": { "team": "pricing" } },
    { "name": "pool_quotes", "...": "...", "perEndpoint": true, "infoLabels": { "server": "server" } }
  ]
}
```

- The top-level `labels` apply to every stream; a stream's own `labels` win name by name. An empty
  value (`"team": ""`) leaves a default out for one stream: Prometheus treats an empty label as no
  label.
- They are on every per-stream series of the stream: the check metrics, the
  [hold](#long-lived-subscription-hold) metrics, the series of every
  [endpoint](#every-replica-on-its-own-perendpoint) and the info series below. The series that are
  not per stream (`grpc_stream_last_run_timestamp_seconds`, `grpc_streams_checker_*`) have none.
- A metric has one set of label names, so every per-stream metric carries the names used anywhere
  in the config, and a stream without one of them leaves it out, as a stream without
  `perEndpoint` leaves out `endpoint`.
- Names are Prometheus label names (letters, digits and `_`, not starting with a digit or `__`) and
  cannot be a label the checker sets or a usual scrape label: `stream`, `method`, `addr`, `dc`,
  `endpoint`, `result`, `code`, `rule`, `reason`, `le`, `job`, `instance`. Values are strings. At
  most 10 names over all streams for `labels`, and 10 for `infoLabels`; an `infoLabels` name cannot
  also be a `labels` name. A bad one stops the checker with exit code 2 and names the stream.
- The [check log line and the webhook body](#check-log-and-state-webhook) carry them under
  `labels`.
- Alerts: the shipped rules that look at one series (`GrpcStreamDown`, `GrpcStreamPayloadInvalid`,
  `GrpcStreamDataStale`, `GrpcStreamErrors`, `GrpcStreamCleanupFailing`, `GrpcStreamStuttering`, `GrpcStreamHoldNotDelivering`,
  `GrpcStreamNoRecentSuccess`, `GrpcStreamSeriesAbsent`) keep every label as it is. The rules that
  sum series by stream (`GrpcStreamFirstFrameSlow`, `GrpcStreamHoldResetting`,
  `GrpcStreamHoldInvalidFrames`, the error budget recording rules and alerts) keep only the labels
  they group by: list yours in the chart value `prometheusRule.extraLabels` (for example `[team]`),
  which adds them to every `by (stream, method, addr, dc` of the rules, or add them to those `by`
  clauses yourself when you load the file as is. `GrpcStreamsCheckerDead` and
  `GrpcStreamsCheckerAuthTokenRefreshFailing` watch the checker, not a stream, and carry no custom
  label. `GrpcStreamSeriesAbsent` compares streams by `stream`, `method`, `addr` and `dc` only, so
  a changed label value does not fire it.
- The bundled dashboard does not know your label names. To filter it by `team`, add a variable in
  the dashboard settings (Variables > New variable, type Query, query
  `label_values(grpc_stream_up, team)`, Multi-value and Include All on) and add `team=~"$team"` to
  the selectors of the panels next to `stream=~"$stream"`.

With `infoLabels` (`{ "label": "dotted.path" }`) every passed check of the stream also sets
`grpc_stream_last_frame_info{stream, method, addr, dc, <labels>, <infoLabels>} 1`, the values taken
from the last frame of the check. The demo stack's `pool_quotes` exports the host name of the
replica that sent the frame, one series per endpoint:

```text
grpc_stream_last_frame_info{stream="pool_quotes",method="PriceStream",addr="demo-pool:50051",dc="demo",endpoint="172.18.0.5:50051",server="a1b2c3d4e5f6"} 1
```

- The stream has exactly one info series at any time (one per endpoint with `perEndpoint`): when a
  value changes, the series with the old value is removed in the same check. A failed check leaves
  the last one as it is; it is set again on the next passed check.
- A value is the field's value as a string, cut to 100 characters; a missing field gives an empty
  value, a message or a list its JSON, bytes their base64. Same names and limits as `labels`.
- It is for identifiers that change seldom: a version, an instance, a node, a build. Each new value
  is a new series in Prometheus, kept there until its retention ends, so a price, a timestamp or a
  request ID would fill the database with series. The checker itself keeps only one per stream.
- Join it to another metric by the stream's labels, for example the failing endpoints with the
  server that answered their last passed check:
  `(grpc_stream_up == 0) * on (stream, method, addr, dc, endpoint) group_left (server) grpc_stream_last_frame_info`.
- Only the periodic check sets it, not the held subscription.

On a [config reload](#reloading-the-config) a stream whose label values change is a new stream:
its series with the old values are removed, its counters start at 0, its hold opens again and the
webhook forgets its state. A reload that changes the set of label names (a name added or removed
anywhere in the config) starts every per-stream series anew, since a metric's label names are
fixed: every counter restarts at 0 (`rate()` and `increase()` treat it as a counter reset), every
hold opens again, and no series with the old names is left. A reload that changes only
`infoLabels` names or paths drops the info series, which come back with the next passed check.

### Reloading the config

In daemon mode the checker picks up a changed config without a restart: on `SIGHUP`
(`kill -HUP <pid>`) and when the config file changes on disk. The file is polled every second and
read once it has stayed unchanged for one more second, so one save means one reload; the poll
follows symlinks, so a file replaced by rename and a Kubernetes ConfigMap update both count.

- The new file goes through the same validation as at startup. If it is invalid, the checker logs
  `config reload rejected` with every problem and keeps running on the previous config; it does
  not exit.
- A valid file replaces the running stream set: every stream is checked right away and then on its
  interval. Cached `.proto` files and reflection descriptors are dropped, so changed schemas take
  effect. After a change to a `.proto` file alone, send `SIGHUP`.
- The series of a stream that is gone, or whose `stream`, `method`, `addr` or `dc` label changed,
  are removed from every metric, so `/metrics` does not keep them, its endpoint series too. A
  stream that turns `perEndpoint` on loses its series without `endpoint`; one that turns it off
  loses its endpoint series. A check that was running for such a stream records nothing.
- A changed value of a [custom label](#custom-labels) replaces the stream's series like a changed
  `stream` label; a changed set of custom label names starts every per-stream series anew, its
  counters at 0.
- Environment variables (`PORT`, `ADDR`, `DC` and the other overrides) and the `--only` flag are
  read at startup; changing them needs a restart. `--once` does not watch the file.

### Check log and state webhook

Every completed check writes one JSON line to stdout (`msg` `stream ok` at level 30, or
`stream check failed` at level 40), so a log shipper turns the output into a record of every
check. Besides pino's own `level`, `time`, `pid`, `hostname` and `msg`, the line always carries the
same fields, `null` where the check measured nothing:

| Field | Meaning |
|---|---|
| `stream`, `method`, `addr`, `dc` | the metric labels of the stream |
| `endpoint` | the address checked, `ip:port`, only for streams with [`perEndpoint`](#every-replica-on-its-own-perendpoint) |
| `result` | `ok`/`timeout`/`insufficient_frames`/`slow_first_frame`/`frame_gap`/`validation_failed`/`stale`/`error` |
| `code` | gRPC status code of a failed call (`UNAVAILABLE`, ...) |
| `frames` | frames received |
| `firstFrameMs`, `maxGapMs` | time to first frame and largest gap between frames, ms |
| `dataAgeSeconds` | largest data age seen (streams with `freshness`) |
| `durationMs` | wall time of the check |
| `failedRule`, `error` | the failed payload rule and the error message |
| `probes`, `probesOk` | probes in the check and how many passed ([`probesPerRun`](#several-probes-per-run) above 1) |
| `labels` | the stream's [custom labels](#custom-labels), only for a stream that has any |

A [scenario check](#scenario-checks) whose cleanup call fails also writes a line at level 40,
`msg` `cleanup call failed, the object made by the trigger may be left`, with the stream's labels,
`code` and `error`.

With a top-level `webhook` the checker also POSTs a JSON body when a stream changes state, so a
chat or paging tool hears about it without Prometheus in the path:

```json
{"stream":"price_stream","method":"PriceStream","addr":"localhost:50051","dc":"dev",
 "previousState":"ok","state":"failing","result":"timeout","code":null,
 "error":"no frame within 5000ms","time":"2026-12-14T10:00:00.000Z"}
```

A stream with [custom labels](#custom-labels) also gets them in `labels`, for example
`"labels":{"team":"payments"}`, and `endpoint` stays out of the body: it notifies per stream.

- States are `ok` and `failing` (any result but `ok`). A notification goes out on `ok` to
  `failing` and on `failing` to `ok`; the first check of a stream notifies only if it fails
  (`previousState` is then `null`).
- State lives in memory: after a restart a stream that is still failing is notified again. A
  config reload keeps the state of streams that stay and forgets the removed ones; a changed
  `webhook` applies from the next notification.
- `url` must be `http` or `https`; `headers` maps header names to strings. Both expand
  `${ENV_VAR}`, so tokens stay out of the config file. A bad value stops the checker at startup
  with exit code 2 (a reload keeps the previous config).
- The POST has a 5 second timeout and is not retried. A timeout, an error or a non-2xx answer is
  logged as a warning with the receiver's host only (never the URL or headers) and does not touch
  the check, its metrics or the schedule.
- `--once` sends no webhook: its exit code already says whether every stream passed.

### Data freshness

A stream can stay open, deliver frames on time and pass payload validation while serving data that
stopped changing: a producer that replays its cache, or a backend whose upstream feed froze and
keeps re-sending the last value. A `freshness` rule compares the timestamp inside each frame with
the checker's clock:

```json
"freshness": { "field": "ts", "maxAgeSeconds": 10 }
```

- `field` is a dotted path into the frame (`"ts"`, `"meta.updated_at"`). Accepted values: epoch
  numbers or numeric strings in seconds, milliseconds, microseconds or nanoseconds (the unit is
  guessed from the magnitude, or set `"unit": "s" | "ms" | "us" | "ns"`), RFC 3339 strings
  (`"2026-11-23T10:00:00.123Z"`, `"...+07:00"`) and `google.protobuf.Timestamp` messages.
- A frame older than `maxAgeSeconds` ends the check with `result="stale"` (and `grpc_stream_up` 0).
- A missing or unparsable timestamp ends it with `result="validation_failed"` and
  `rule="invalid_timestamp"`.
- `maxFutureSeconds` (optional, 0 or more) bounds timestamps ahead of the checker's clock: a frame
  stamped further in the future ends the check with `result="validation_failed"` and
  `rule="invalid_timestamp"` (error `data in "ts" is 60.0s in the future, limit 5s`). Without it a
  timestamp of any size in the future passes, so a producer whose clock runs ahead, or a field in
  milliseconds read as seconds, is never caught.
- `grpc_stream_data_age_seconds` reports the largest data age seen in the last check, so you can
  graph how far behind a stream is even while it is still under the limit. A check that measures no
  data age (no frame, or a frame that failed `expect` first) removes the series until the next
  check that measures one.
- The age is measured against the checker's clock: keep NTP running on both sides and leave a few
  seconds of slack in `maxAgeSeconds`. A timestamp in the future gives a negative age and passes
  unless `maxFutureSeconds` is set; leave a few seconds of slack there too.

Try it: `node examples/demo-server.js --stale` keeps sending one cached tick stamped a minute before
the server started; the `price_stream` in `streams.example.json` has a 10-second freshness rule and
reports `stale`. The alert `GrpcStreamDataStale` fires on repeated stale checks.

### Timing and content assertions

Four optional per-stream settings turn what a check measures into pass or fail, and
`expectedGapMs` sets the timing ones from one number. All are off unless set:

```json
{
  "name": "price_stream",
  "minFrames": 5,
  "timeoutMs": 3000,
  "maxFirstFrameMs": 1000,
  "maxGapMs": 1500,
  "expect": {
    "changes": ["seq", "ts"],
    "range": { "price": { "min": 0, "max": 1000000 } }
  }
}
```

- `maxFirstFrameMs`: the first frame must arrive within this many ms, else `result="slow_first_frame"`.
  The check ends when the limit runs out, not when a late frame comes, so a stream with no frame at
  all also ends with `slow_first_frame` after `maxFirstFrameMs` (error `no frame within 1000ms,
  limit 1000ms`), not with `timeout` at the end of the budget. Must be below `timeoutMs`.
- `maxGapMs`: no two consecutive frames may be further apart, else `result="frame_gap"`. While the
  check still waits for frames, it ends `maxGapMs` after the last frame if no next one came (error
  `no frame within 1500ms after frame 2, limit 1500ms`), so a stream that stalls after a few frames
  fails at once with `frame_gap`, not with `insufficient_frames` at the end of the budget. Use it
  for streams with a steady cadence.
- `expectedGapMs`: the normal time between two frames of the stream. It sets what the stream does
  not set itself: `maxGapMs` = 1.5 x `expectedGapMs`, `maxFirstFrameMs` = the global
  `firstFrameTimeoutMs`, `timeoutMs` = `maxFirstFrameMs` + (`minFrames` - 1) x `maxGapMs` + 1000.
  Values set on the stream win. It needs `minFrames` of 2 or more. `expectedGapMs` alone does not
  bound the first frame below `firstFrameTimeoutMs` (5000 ms by default): set `maxFirstFrameMs` too
  if a first frame slower than normal but under that limit matters.
- `expect.changes`: each listed field (dotted path) must take at least two different values among
  the frames of one check, else `result="validation_failed"` with `rule="frozen"`. Use it for
  sequence numbers, timestamps and other fields that change with every frame: a field that may
  legitimately stay the same for the length of a check (a price in a quiet market) raises a false
  alarm. It asks for one change within the check, not for a change between every two consecutive
  frames: frames sent twice each (1, 1, 2, 2) pass.
- `expect.range`: each listed field must be a number within `min` and `max` (either may be left
  out), else `result="validation_failed"` with `rule="out_of_range"`; a value that is not a number
  fails too. int64 fields, which arrive as strings, are compared as numbers.

`maxGapMs` and `expect.changes` compare frames, so they need `minFrames` of 2 or more; a unary or
client-streaming call has one response, so there they stop the checker at startup when the `proto`
file declares the method (with server reflection they end the check with `result="error"`), while
`maxFirstFrameMs` and `expect.range` apply to its response. The measured time to first frame and
gap stay in the metrics and the check log for `slow_first_frame` and `frame_gap` checks. A bad
value stops the checker with exit code 2 and names the setting.

Two settings load but cannot work as meant; the checker logs them as `config warning` (level 40,
the text in `warning`) at startup and on every reload, and runs on with the same exit codes:

- the budget is below `maxFirstFrameMs` + (`minFrames` - 1) x `maxGapMs` (below (`minFrames` - 1)
  x `maxGapMs` when only the gap is set): a healthy stream at its limits cannot pass;
- a per-stream `timeoutMs` above 5000 with no `maxFirstFrameMs`: a first frame that late passes
  unnoticed.

### Server reflection (no `.proto` files)

If the server exposes the [gRPC server reflection API](https://github.com/grpc/grpc/blob/master/doc/server-reflection.md),
a stream can drop `proto` and ask the server for its schema instead:

```json
{
  "name": "price_stream",
  "reflection": true,
  "package": "example.v1",
  "service": "PriceService",
  "method": "PriceStream",
  "request": { "symbol": "BTCUSD" }
}
```

- The checker asks for the file that declares `package.service`, then for every file it imports,
  over `grpc.reflection.v1`; servers that only implement the older `grpc.reflection.v1alpha` are
  handled by a fallback. Well-known types (`google/protobuf/*.proto`) the server does not serve are
  taken from the bundled copies.
- The reflection call uses the stream's own target, TLS setting and `auth` metadata.
- Descriptors are cached per address (target, TLS on/off, service), so reflection runs once, not on
  every check. After a check that ends in `error` the entry is dropped and the next run asks the
  server again, which picks up a redeployed server with a changed schema.
- If the server has no reflection service the check ends with `result="error"`, `code="UNIMPLEMENTED"`
  and a message naming both API versions it tried; a service the server does not know ends with
  `result="error"` and the service name in the message.
- Set either `proto` or `"reflection": true` on a stream, not both. Reflection needs native gRPC:
  a [grpc-web](#grpc-web-checks) stream needs `proto`.

Try it against the demo server:

```bash
node examples/demo-server.js --reflection   # PriceService + reflection (v1 and v1alpha)
```

Environment overrides: `CONFIG`, `ADDR`, `DC`, `PORT` (default 4777), `TIMEOUT_MS`,
`INTERVAL_SECONDS`, `MIN_FRAMES`, `LOG_LEVEL`. Numbers must be positive (`MIN_FRAMES` and `PORT`
whole numbers); a bad value stops the checker at startup with exit code 2 and names the setting.

Logs are JSON lines; every check writes one record (see
[Check log and state webhook](#check-log-and-state-webhook)). For readable logs locally, pipe them through
[`pino-pretty`](https://github.com/pinojs/pino-pretty): `node src/index.js | npx pino-pretty`.

### Short-lived tokens

`auth.token` is read from the environment once, at startup and on a config reload: a token that
lives an hour stops working an hour later. With `auth.tokenSource` instead of `auth.token` the
checker gets the token itself and gets a new one before the old one expires. `auth` applies to
every stream of the config; streams that need another token go into a config, and a checker, of
their own.

The token goes into the header `auth.header` (default `authorization`) as `<auth.scheme> <token>`
(default scheme `Bearer`). `"scheme": ""` sends the bare token, so
`"header": "accesstoken", "scheme": ""` sends `accesstoken: <token>`. Both settings work with
`auth.token` too. The token goes everywhere the auth metadata goes: the periodic checks, held
subscriptions ([`hold`](#long-lived-subscription-hold)), [server reflection](#server-reflection-no-proto-files)
and [grpc-web](#grpc-web-checks) calls. A held subscription keeps the token it was opened with; when
the server ends it, the stream is opened again with the current token.

A file that a sidecar or a mounted Kubernetes Secret keeps up to date:

```json
"auth": { "tokenSource": { "file": "/var/run/secrets/api/token" } }
```

The token is the trimmed content of the file. The checker looks at the file's modification time
and size before every call and reads it again when either changed, so the next check after a
rotation sends the new token.

An HTTP(S) endpoint that hands out tokens:

```json
"auth": {
  "tokenSource": {
    "url": "https://auth.example.com/v1/token",
    "method": "POST",
    "headers": { "x-client-id": "${TOKEN_CLIENT_ID}" },
    "body": { "clientSecret": "${TOKEN_CLIENT_SECRET}" },
    "tokenPath": "data.accessToken"
  },
  "header": "accesstoken",
  "scheme": ""
}
```

The same endpoint behind AWS IAM auth, a Lambda function URL or API Gateway with IAM
authorization; the checker signs the request with AWS Signature Version 4 (header-based, payload
hash included):

```json
"auth": {
  "tokenSource": {
    "url": "https://abcdefgh.lambda-url.us-east-1.on.aws/token",
    "method": "POST",
    "body": { "audience": "price-api" },
    "tokenPath": "data.accessToken",
    "awsSigV4": {
      "region": "us-east-1",
      "service": "lambda",
      "accessKeyId": "${AWS_ACCESS_KEY_ID}",
      "secretAccessKey": "${AWS_SECRET_ACCESS_KEY}",
      "sessionToken": "${AWS_SESSION_TOKEN}"
    }
  }
}
```

| Setting | Meaning |
|---|---|
| `url` | `http` or `https` URL of the token endpoint |
| `method` | HTTP method; default `POST` with a `body`, `GET` without |
| `headers` | extra request headers |
| `body` | request body: a JSON object (sent as `application/json`) or a string |
| `tokenPath` | dot path to the token in a JSON answer, such as `data.accessToken`; without it the whole answer, trimmed, is the token |
| `refreshSeconds` | fetch a new token this often; without it the token must be a JWT with `exp` and the next fetch comes at 80% of its remaining life |
| `timeoutSeconds` | time limit of one fetch, default 15 |
| `awsSigV4` | sign the request: `region`, `service` (`lambda` for a function URL, `execute-api` for API Gateway), `accessKeyId`, `secretAccessKey`, optional `sessionToken` (left out when it expands to nothing) |

Secrets come from the environment only: `${VARS}` expand in `url`, `headers`, every string of
`body` and the `awsSigV4` keys, so the config file holds no secret. In Kubernetes, put them into a
Secret and pass it as environment variables (see [Kubernetes](#kubernetes)). A token, a key, a
request body or an answer never appears in a log line, an error, a metric or the landing page;
errors name the endpoint's host and what went wrong (`answered HTTP 403`, `ECONNREFUSED`,
`the answer has no string at "data.accessToken"`). A redirect is an error: the request and its
headers go to the configured host only.

When the source fails:

- The first token is fetched before the first check. If that fails, the failure is logged and
  retried, the checks start anyway and fail with result `error` and
  `auth: no token yet: <reason>`. The process keeps running.
- A failed refresh keeps the last good token and is retried after 5 seconds, doubling up to 60
  seconds, each failure logged as `auth token refresh failed, keeping the last good token`. The
  checks keep passing while that token is valid.
- Once a JWT's `exp` has passed with no new token, every check fails with
  `auth: the token expired <N>s ago and no new one could be fetched: <reason>`, without calling the
  server. A token that is not a JWT has no known expiry and is sent until a new one replaces it.
- The first successful retry brings the checks back, no restart needed.
- A config reload restarts the source when its settings changed; the running one serves until the
  new one has made its first fetch.

Metrics, exported only when a token source is configured:
`grpc_streams_checker_auth_token_refresh_total{result="ok|error"}` (both start at 0; for a file, a
read of a changed file or a failed read) and
`grpc_streams_checker_auth_token_last_refresh_timestamp_seconds` (0 before the first success). The
alert `GrpcStreamsCheckerAuthTokenRefreshFailing` fires when every fetch of the last 10 minutes
failed, for 5 minutes. Time left before a one-hour token refreshed at 80% expires, for a panel:

```promql
3600 - (time() - grpc_streams_checker_auth_token_last_refresh_timestamp_seconds)
```

The [demo stack](#demo-stack-one-command) runs this: `checker-auth` checks `auth_quotes` on a server
that accepts only a valid token in `accesstoken`, with tokens valid 60 seconds from a SigV4-signed
endpoint. `docker compose stop demo-tokens` shows the last token used until it expires, then failed
checks; `docker compose start demo-tokens` brings them back.

For other auth (mTLS, other signing schemes) extend the single seam in [`src/auth.js`](src/auth.js).

## Supplying your `.proto` files

The checker consumes plain `.proto` **source files at runtime**: you never compile stubs. Three
common ways to get them next to the checker:

1. **Copy them in**: drop the files into `protos/` in your deployment and reference
   `"proto": "protos/your_service.proto"`. If your protos `import` shared definitions, list the
   roots in `"protoIncludeDirs"` so imports resolve.
2. **Git submodule / subtree**: if your org keeps a proto monorepo (the usual case), pin it:
   `git submodule add <proto-repo-url> protos`. The checker then always tests against the exact
   contract version you pinned; bump the submodule to test a new contract.
3. **Bake into the image**: in your own Dockerfile layer, `COPY protos/ /app/protos/`, or at
   runtime mount them: `-v $PWD/protos:/app/protos:ro`.

Google well-known types (`google/protobuf/*.proto`) ship with `protobufjs` and resolve
automatically; you only need `protoIncludeDirs` for *your* shared imports.

## Metrics

Served at `:4777/metrics` (`/healthz` for liveness; `/` is a small page that links both). Labels on
every per-stream metric: `stream`, `method` (the RPC method, which powers per-method dashboards),
`addr`, `dc`; the check metrics of a stream with [`perEndpoint`](#every-replica-on-its-own-perendpoint)
also carry `endpoint`, one series per address, and every per-stream metric carries the
[custom labels](#custom-labels) of the config. Durations and ages are in seconds, except the deprecated
`grpc_stream_max_inter_frame_ms`, which is in milliseconds; timestamps are Unix seconds. The
Node.js client also exports the standard `process_*` and `nodejs_*` metrics of the checker process.

When a stream is scheduled (at startup, or added by a config reload), its counters start at 0:
`grpc_stream_check_total` for every result its config can produce (`ok`, `timeout`,
`insufficient_frames` and `error` always; `slow_first_frame` with `maxFirstFrameMs`, `frame_gap`
with `maxGapMs`, `validation_failed` with `expect` or `freshness`, `stale` with `freshness`),
`grpc_stream_validation_fail_total` for every rule it can fail (`missing_field` with
`expect.fields`, `mismatch` with `expect.match`, `out_of_range` with `expect.range`, `frozen` with
`expect.changes`, `invalid_timestamp` with `freshness`), `grpc_stream_frames_total`, and for a
[scenario check](#scenario-checks) with a `cleanup` `grpc_stream_cleanup_total` for `ok` and
`error`. A scrape
sees the 0 before the first event, so `increase()` and the alerts built on it count the first stale
or invalid check after a restart. The only event this cannot cover is one in the very first check,
if it ends before the first scrape. `grpc_stream_error_total{code}` does not start at 0: gRPC has 17
status codes, and 17 zero series per stream would cost more than the first error is worth to
`GrpcStreamErrors`, which needs more than 2 errors in 10 minutes anyway.

The `dc` label comes from the config. If your scrape config also gives the target a `dc` label
(service discovery, `relabel_configs`, `static_configs` labels), Prometheus keeps the target's
value as `dc` and renames the checker's to `exported_dc`, unless the scrape config sets
`honor_labels: true`. Either set `dc` in the checker config and leave it out of the scrape config,
or set `honor_labels: true` for the checker's scrape job so the checker's `dc` wins.

Success rate by method, the query behind the dashboard panels above:

```promql
sum by (method) (rate(grpc_stream_check_total{result="ok"}[5m]))
/
sum by (method) (rate(grpc_stream_check_total[5m]))
```

| Metric | Type | Meaning |
|---|---|---|
| `grpc_stream_up` | gauge | 1 = last check passed (frames arrived **and** payloads valid) |
| `grpc_stream_check_total{result}` | counter | checks by outcome: `ok`/`timeout`/`insufficient_frames`/`slow_first_frame`/`frame_gap`/`validation_failed`/`stale`/`error`; the results the stream's config can produce start at 0 |
| `grpc_stream_error_total{code}` | counter | failures by gRPC status code (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, …) |
| `grpc_stream_first_frame_duration_seconds` | histogram | time to first frame of every check that got a frame (percentiles over time); with several probes the slowest, when every probe got one |
| `grpc_stream_max_inter_frame_gap_seconds` | gauge | worst gap between frames within the last check, in seconds (sustained-flow health); absent after a check with fewer than two frames |
| `grpc_stream_max_inter_frame_ms` | gauge | **deprecated, will be removed in 3.0.0**: the same gap in milliseconds; set and removed together with `grpc_stream_max_inter_frame_gap_seconds`, use that one |
| `grpc_stream_frames_last_check` | gauge | frames received in the last check |
| `grpc_stream_frames_total` | counter | frames received, ever (all probes of a check); starts at 0 |
| `grpc_stream_validation_fail_total{rule}` | counter | checks that failed payload validation, by the rule that failed: `missing_field`/`mismatch`/`out_of_range`/`frozen`/`invalid_timestamp`; the rules the stream's config sets start at 0 |
| `grpc_stream_data_age_seconds` | gauge | largest age of the data in the frames of the last check (streams with a `freshness` rule); absent after a check that measured no data age |
| `grpc_stream_cleanup_total{result}` | counter | cleanup calls after [scenario checks](#scenario-checks), `ok`/`error`; an error can leave the object the trigger made; both start at 0; only for streams with a `cleanup` |
| `grpc_stream_probe_success_ratio` | gauge | share of the probes of the last check that passed, 0 to 1; only for streams with [`probesPerRun`](#several-probes-per-run) above 1 |
| `grpc_stream_hold_resets_total{reason}` | counter | resets of the [held subscription](#long-lived-subscription-hold) after it delivered frames: `silence`/`ended`/`error`; all three start at 0 |
| `grpc_stream_hold_duration_seconds` | histogram | how long the held subscription lived before each reset |
| `grpc_stream_hold_last_frame_timestamp_seconds` | gauge | when the held subscription last got a frame; absent until the first frame |
| `grpc_stream_hold_frames_total` | counter | frames received on the held subscription |
| `grpc_stream_hold_consecutive_failures` | gauge | attempts in a row to open the held subscription that got no frame; 0 once a frame arrives; starts at 0 |
| `grpc_stream_hold_invalid_frames_total{rule}` | counter | held frames that failed the stream's `expect` rules: `missing_field`/`mismatch`/`out_of_range`; only for streams with `expect` |
| `grpc_stream_last_success_timestamp_seconds` | gauge | when this stream last fully passed |
| `grpc_stream_last_frame_info` | gauge | always 1; one series per stream (per endpoint), its [`infoLabels`](#custom-labels) carry values from the last frame of the last passed check; only for streams with `infoLabels` |
| `grpc_stream_last_run_timestamp_seconds` | gauge | when the checker last completed a check of any stream |
| `grpc_streams_checker_build_info{version}` | gauge | always 1; `version` is the version of the running checker, for example `count by (version) (grpc_streams_checker_build_info)` |
| `grpc_streams_checker_auth_token_refresh_total{result}` | counter | fetches of the auth token from [`auth.tokenSource`](#short-lived-tokens), `ok`/`error`; both start at 0; only with a token source |
| `grpc_streams_checker_auth_token_last_refresh_timestamp_seconds` | gauge | when the last fetch of the auth token succeeded, 0 before the first; only with a token source |

## Alerting

Ready-made Prometheus rules ship in
[`deploy/helm/grpc-streams-checker/files/grpc-streams-checker.rules.yml`](deploy/helm/grpc-streams-checker/files/grpc-streams-checker.rules.yml): fourteen threshold
alerts with severities, `for:` windows, and runbook-style descriptions, plus two error budget alerts
and the recording rules they use, copy-paste compatible with plain Prometheus `rule_files:` and with
a prometheus-operator `PrometheusRule`.

The two kinds of alerts answer different questions:

- **Threshold alerts** (`GrpcStreamDown`, `GrpcStreamFirstFrameSlow`, `GrpcStreamStuttering`,
  `GrpcStreamPayloadInvalid`, `GrpcStreamDataStale`, `GrpcStreamErrors`, `GrpcStreamCleanupFailing`,
  `GrpcStreamHoldResetting`, `GrpcStreamHoldInvalidFrames`, `GrpcStreamHoldNotDelivering`,
  `GrpcStreamNoRecentSuccess`,
  `GrpcStreamsCheckerDead`, `GrpcStreamsCheckerAuthTokenRefreshFailing`,
  `GrpcStreamSeriesAbsent`): a stream or the checker is broken now.
- **Error budget alerts** (`GrpcStreamErrorBudgetBurnFast`, `GrpcStreamErrorBudgetBurnSlow`): failed
  checks are spending the error budget of an SLO, even when no single failure lasts long enough for
  a threshold alert, for example a stream that passes one check and fails the next.

`GrpcStreamDown` (`last_over_time(grpc_stream_up[2m]) == 0` for 2 minutes) fires after at least 5
failed checks in a row at the default 30-second interval, 6 when the first failure falls between two
rule evaluations. The last value of the past 2 minutes carries the state through a short gap in the
series: a restarted checker publishes `grpc_stream_up` only when its first check ends, and a failed
scrape marks every series stale, so with the plain `grpc_stream_up == 0` a firing alert resolved and
started its 2 minutes again. After a stop of the checker it keeps firing for 2 minutes, until
`GrpcStreamsCheckerDead` takes over. `GrpcStreamSeriesAbsent` counts a series as there while it
had a sample in the past 2 minutes, so a restart does not fire it either.
Per-stream limits in the config ([`maxFirstFrameMs`, `maxGapMs`](#timing-and-content-assertions))
fail the check itself, as soon as the limit runs out, so `GrpcStreamDown` and the error budget
alerts react to a slow first frame or a gap on that stream; `GrpcStreamFirstFrameSlow` and `GrpcStreamStuttering` keep one global
threshold for all streams. A stream with [`probesPerRun`](#several-probes-per-run) fails a check when
any probe fails; if `GrpcStreamDown` fires while `grpc_stream_probe_success_ratio` of that stream is
between 0 and 1, some replicas behind the balancer answer and some do not. For a stream with
[`perEndpoint`](#every-replica-on-its-own-perendpoint) every rule that groups or matches by stream
also groups by `endpoint`: one bad replica fires one `GrpcStreamDown` with its `endpoint` label,
named in the summary, and its error budget is its own.

`GrpcStreamHoldResetting` (warning) watches streams with [`hold`](#long-lived-subscription-hold):
`sum by (stream, method, addr, dc) (increase(grpc_stream_hold_resets_total[30m])) >= 3`. One reset,
for example a deploy of the server, does not fire it. A held stream that stalls every 14 seconds or
is cut every 2 or 15 seconds fires it at the first rule evaluation after its third reset, within
about a minute or two with a 15 to 30 second scrape; one cut every 5 minutes fires it at the third
cut, about 15 minutes after the first, and keeps it firing while the cuts go on. Once the resets
stop, it resolves when 30 minutes hold fewer than 3. Two or three resets in 30 minutes from
separate deploys or restarts can fire it too; raise the threshold if your deploys come that often.
The description points to the counter by `reason` and the duration histogram.

Time to alert for a stall: a held stream that stalls T seconds after it opens is reset once per
T + `maxSilenceSeconds` (plus the 1-second backoff), and the alert needs 3 resets, so it fires
roughly 3 x (T + `maxSilenceSeconds`) after the stall begins: about 80 seconds for the demo's
`stalling_quotes` (T = 20, `maxSilenceSeconds` = 5), about 15 minutes for a stream that stalls
after 5 minutes. For streams whose stall is the main risk, a faster rule of your own:

```yaml
- alert: GrpcStreamHoldStalling
  expr: increase(grpc_stream_hold_resets_total{reason="silence"}[5m]) >= 2
  labels:
    severity: warning
```

`increase()` extrapolates the samples it has to the edges of its window. Shortly after a start,
with the reset counters at 0 in the first samples, 2 resets in the samples can count as 3 or more,
so `GrpcStreamHoldResetting` can fire with 2 resets seen; the threshold is on the extrapolated
value.

`GrpcStreamHoldInvalidFrames` (warning) watches streams with both `hold` and `expect`:
`sum by (stream, method, addr, dc) (increase(grpc_stream_hold_invalid_frames_total[5m])) > 0` for 5
minutes, so it fires when invalid frames keep arriving on the held subscription for about 5
minutes, and a single bad frame does not fire it. Fresh streams may pass every check meanwhile;
when they fail too, the periodic check with the same `expect` reports the fault at once: the first
failed check fires `GrpcStreamPayloadInvalid`, and `GrpcStreamDown` follows after 2 minutes.

`GrpcStreamHoldNotDelivering` (warning) watches streams with `hold`:
`grpc_stream_hold_consecutive_failures >= 3` for 2 minutes. Attempts that get no frame are no
resets, so `GrpcStreamHoldResetting` never fires for a subscription that never delivers; this alert
does. With a silent stream and `maxSilenceSeconds: 10` the gauge reaches 3 after about 33 seconds
and the alert fires 2 minutes after the first rule evaluation that sees it; with a target that refuses connections the attempts fail at once and the
backoff (1, 2, 4 s) reaches 3 within seconds. The periodic check of the same stream usually fires
`GrpcStreamDown` too.

`GrpcStreamCleanupFailing` (warning) watches [scenario checks](#scenario-checks) with a `cleanup`:
`increase(grpc_stream_cleanup_total{result="error"}[10m]) > 0`, so it fires at the first rule
evaluation after a failed cleanup and resolves 10 minutes after the last one. A failed cleanup
does not fail the check, so this alert is where an object left on the server shows. The counters
start at 0, but the first check of a new checker often ends before the first scrape, and
`increase()` sees no change in a counter first seen at 1. So this alert and
`GrpcStreamPayloadInvalid` also fire on a count above 0 while the checker started less than 10
minutes ago (`process_start_time_seconds` of the same `job` and `instance`), when every count is
inside the window; a checker that runs longer, first scraped by a new Prometheus with older
counts, does not fire them.

`GrpcStreamsCheckerAuthTokenRefreshFailing` (warning) watches the
[token source](#short-lived-tokens): fetches failed in the last 10 minutes and none succeeded, for
5 minutes. A single failed fetch that the next retry repairs does not fire it. The checks keep the
last good token until it expires, so this alert can come before `GrpcStreamDown`.

### Error budget alerts

The SLI is the share of a stream's completed checks whose `result` is not `ok`, from
`grpc_stream_check_total`. Recording rules `stream:grpc_stream_check_failures:ratio_rate<window>`
keep it per stream (by `stream`, `method`, `addr`, `dc`, and `endpoint` for streams with
`perEndpoint`) for the windows 5m, 30m, 1h, 2h, 6h, 1d and
3d. A window in which a stream had no completed check gives no ratio, so it neither alerts nor
yields NaN; a stream that never failed gets a ratio of 0.

The alerts follow the multiwindow, multi-burn-rate method of the Google SRE Workbook (chapter
"Alerting on SLOs"). A burn rate of 1 spends exactly the budget in 30 days.

| Alert | Severity | Share of failed checks above | Long window | Short window |
|---|---|---|---|---|
| `GrpcStreamErrorBudgetBurnFast` | `critical` (page) | 14.4 x budget | 1h | 5m |
| | | 6 x budget | 6h | 30m |
| `GrpcStreamErrorBudgetBurnSlow` | `warning` (ticket) | 3 x budget | 1d | 2h |
| | | 1 x budget | 3d | 6h |

Both windows must be above the threshold. The long window decides that enough budget is gone, so a
short burst of failures does not page; the short window makes the alert resolve soon after the
failures stop.

`GrpcStreamErrorBudgetBurnSlow` also needs at least 1 / budget checks in its long window, 100 at
the default 99% target (`sum by (stream, method, addr, dc) (increase(grpc_stream_check_total[1d]))
>= 1 / scalar(grpc_stream:slo_error_budget:ratio)`, the same over 3d): with fewer checks one failed
check alone is the whole budget. Without it, a checker started during an outage, with no history in
Prometheus, fired the ticket alert within seconds: the 1d and 3d windows held only its few failed
checks, a ratio of 1. With a check every 30 seconds the guard holds for the first 50 minutes. A
stream checked less often than about every 15 minutes (fewer than 100 checks a day) can fire it
only through the 3d window, and one checked less often than about every 43 minutes not at all;
lower the guard in your copy of the rules if you need the ticket alert for such streams. After a restart with history in Prometheus the windows still hold the older checks,
and nothing changes.

The default SLO target is **99% of checks pass**, so the budget is 1% of checks: about 7 hours of
failed checks in 30 days. For a stream checked every 30 seconds (120 checks an hour) that means:

| Alert condition | Failed checks needed |
|---|---|
| fast, 1h and 5m | 18 of the last 120 (9 minutes of failures) and 2 of the last 10 |
| fast, 6h and 30m | 44 of the last 720 (22 minutes) and 4 of the last 60 |
| slow, 1d and 2h | 87 of the last 2,880 (about 44 minutes) and 8 of the last 240 |
| slow, 3d and 6h | 87 of the last 8,640 (about 44 minutes) and 8 of the last 720 |

The target is one number in the rules file: edit `0.99` in the recording rule
`grpc_stream:slo_error_budget:ratio` (`expr: vector(1 - 0.99)`); every burn-rate alert follows it.
At 99.9% the fast alert would page on 2 failed checks in an hour, which is noise for a check every
30 seconds. The Helm chart ships the file as it is (`prometheusRule.extraLabels` only adds labels
to its `by` clauses); to run another target with the chart, turn
`prometheusRule.enabled` off and load your edited copy of the file.

The shares do not depend on the check interval, but the counts do: a stream with
`intervalSeconds: 300` has 12 checks an hour, so 2 failed checks in an hour, 1 of them in the last
5 minutes, already page.

To avoid a double page, `GrpcStreamErrorBudgetBurnFast` stays quiet while the stream's last check
failed (`last_over_time(grpc_stream_up[30m]) == 0`): a stream that is down pages through
`GrpcStreamDown`. After a long outage ends, the fast burn alert can still fire while the 5m or 30m
window holds the last failures (up to 30 minutes); if that is a second page for you, inhibit it in
Alertmanager while `GrpcStreamDown` fires for the same `stream`, or route it by `alertname`.

A restart of the checker during an outage changes nothing while the stream is down: until its first
check ends, the new checker has no `grpc_stream_up`, and the last value seen, 0, keeps the fast burn
alert quiet. The same holds after a stop of the checker for the 30 minutes in which the 5m and 30m
windows still hold its failed checks. (Before 2.15.0 the alert tested the current sample only and
fired for one evaluation, a few seconds after the stop, in both cases.) With no history in
Prometheus (a new checker), its windows hold only the checks since the start, so a short outage
right after the start weighs more: 6 failed checks at a 30-second interval, then passes, page within
minutes of the recovery and until the failures leave the 30m window, about 30 minutes after they
began, where a day of passed checks before would have kept the 6h share at 0.8%. Silence the
burn-rate alerts for the first hour of a new checker if that matters to you.

### Streams checked less often

The threshold alerts' windows assume checks every 30 seconds. For a stream with a long per-stream
`intervalSeconds`:

- `GrpcStreamNoRecentSuccess` fires only when the last check failed, so a stream that passes every
  10 minutes does not page.
- `GrpcStreamErrors` needs more than 2 errors in 10 minutes: a stream checked every 5 minutes or
  less often never gets there. `GrpcStreamFirstFrameSlow` and `GrpcStreamDataStale` look at 5-minute
  windows, which hold one check or none of such a stream. Raise those windows if you rely on them.
- `GrpcStreamsCheckerDead` expects some check to complete every 2 minutes: keep at least one stream
  checked more often than that, or raise its threshold.

## Grafana Alloy

[`deploy/alloy/config.alloy`](deploy/alloy/config.alloy) is a Grafana Alloy config that scrapes the
checker every 15 seconds (`prometheus.scrape`) and sends the samples to one remote write endpoint
(`prometheus.remote_write`). The series carry `job="grpc-streams-checker"`, as with the bundled
Prometheus config, so the alert rules and the dashboard work without changes.

To use it, copy the file and change two values: the target address (`checker:4777`) to where your
checker listens, and the `url` to your remote write endpoint. If the endpoint needs credentials, add a
`basic_auth` block or `bearer_token` to the `endpoint` block; see the
[`prometheus.remote_write` reference](https://grafana.com/docs/alloy/latest/reference/components/prometheus/prometheus.remote_write/).
A Prometheus server accepts remote write only when started with `--web.enable-remote-write-receiver`.
In Kubernetes, Alloy can scrape the chart's ServiceMonitor (`serviceMonitor.enabled=true`) with the
[`prometheus.operator.servicemonitors`](https://grafana.com/docs/alloy/latest/reference/components/prometheus/prometheus.operator.servicemonitors/)
component instead of a static target.

The demo stack runs the same file:

```bash
cd deploy/docker-compose
docker compose -f docker-compose.yml -f docker-compose.alloy.yml up --build
docker compose -f docker-compose.yml -f docker-compose.alloy.yml down -v   # stop
```

In this variant Alloy scrapes the checker and Prometheus does not, so every sample is stored once.
Prometheus receives remote write, evaluates the alert rules and serves Grafana as before. Its
Targets page is empty; the `up` series for the checker comes from Alloy.

## Docker

```bash
docker build -t grpc-streams-checker .
docker run -p 4777:4777 \
  -v "$PWD/streams.json:/app/streams.json:ro" \
  -v "$PWD/protos:/app/protos:ro" \
  -e GRPC_TOKEN \
  grpc-streams-checker
```

## Kubernetes

Deploy with the Helm chart in [`deploy/helm/grpc-streams-checker/`](deploy/helm/grpc-streams-checker/).
It renders ConfigMaps for `streams.json` and the `.proto` files, a Deployment with liveness and
readiness probes, conservative resources (`25m/96Mi` requests, `200m/256Mi` limits; the checker
idles between runs) and a hardened securityContext (non-root, read-only rootfs, no capabilities), a
Service exposing `/metrics`, and optionally a ServiceMonitor and a PrometheusRule carrying the
shipped rules from
[`files/grpc-streams-checker.rules.yml`](deploy/helm/grpc-streams-checker/files/grpc-streams-checker.rules.yml).

```bash
helm install streams-checker deploy/helm/grpc-streams-checker \
  --namespace monitoring --create-namespace \
  --set image.repository=registry.example.com/grpc-streams-checker \
  -f my-values.yaml
```

Every release publishes the image `ghcr.io/youngpabl0/grpc-streams-checker` (linux/amd64, linux/arm64)
and the chart as an OCI artifact; the chart defaults to the image of its `appVersion`:
`helm install streams-checker oci://ghcr.io/youngpabl0/charts/grpc-streams-checker --version 0.17.0 -f my-values.yaml`.

To apply plain manifests with kubectl instead of a Helm release:
`helm template streams-checker deploy/helm/grpc-streams-checker -f my-values.yaml | kubectl apply -f -`.

To run your own build instead of the published image, build it from the repo `Dockerfile` and push it to your registry first. Auth tokens belong
in a `Secret` exposed as an env var (`GRPC_TOKEN`); the config references it as `${GRPC_TOKEN}`, so
no credentials live in the ConfigMap. A minimal `my-values.yaml`:

```yaml
config:                       # rendered as streams.json, same schema as streams.example.json
  addr: my-backend.prod.svc.cluster.local:443
  dc: prod
  streams:
    - name: price_stream
      proto: protos/price.proto
      package: example.v1
      service: PriceService
      method: PriceStream
      request: { symbol: BTCUSD }
      freshness: { field: ts, maxAgeSeconds: 10 }

protos:                       # mounted at /app/protos; --set protos=null if all streams use reflection
  price.proto: |
    syntax = "proto3";
    ...

env:                          # secrets from a Secret, referenced as ${GRPC_TOKEN} in config.auth
  - name: GRPC_TOKEN
    valueFrom:
      secretKeyRef: { name: grpc-streams-checker-auth, key: token }

serviceMonitor:               # prometheus-operator
  enabled: true
  labels: { release: kube-prometheus-stack }
prometheusRule:
  enabled: true
  labels: { release: kube-prometheus-stack }
```

Other values: `existingConfigMap` / `existingProtosConfigMap` to bring your own ConfigMaps,
`prometheusRule.additionalGroups` to append your own rule groups, `prometheusRule.extraLabels` to
keep your [custom labels](#custom-labels) in the alerts that sum series, `scrapeAnnotations` for
annotation-based scraping, plus the usual `resources`, `nodeSelector`, `tolerations`, `affinity`,
`podAnnotations`, `imagePullSecrets`. Pods roll automatically on `helm upgrade` when the config or
the protos change (a checksum annotation). A ConfigMap changed outside Helm, for example with
`existingConfigMap`, does not roll the pod: the kubelet updates the mounted `streams.json`, usually
within a minute, and the checker [reloads it](#reloading-the-config).
See [`values.yaml`](deploy/helm/grpc-streams-checker/values.yaml) for every key.

## Built on

This tool is a thin, opinionated layer over excellent open-source work:

- [`@grpc/grpc-js`](https://github.com/grpc/grpc-node): the pure-JS gRPC client that carries every check.
- [`@grpc/proto-loader`](https://github.com/grpc/grpc-node/tree/master/packages/proto-loader): runtime
  `.proto` loading (via [`protobufjs`](https://github.com/protobufjs/protobuf.js)); the reason there is no codegen step.
- [`@prometheus-io/client`](https://github.com/prometheus/client_js): Prometheus metrics for Node.
- [`pino`](https://github.com/pinojs/pino): fast structured JSON logging.

## License

[Apache License 2.0](LICENSE): free to use, modify, and distribute; keep the copyright and
`NOTICE`. Copyright 2026 Daniil Romashov.
