# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow SemVer.

## [Unreleased]

## [2.15.0] - 2026-12-23

### Fixed
- `GrpcStreamErrorBudgetBurnFast` (critical) fired when the checker was
  restarted or stopped during an outage. Measured with Prometheus scraping
  and evaluating every 5 seconds and a silent stream checked every 30
  seconds: once `GrpcStreamDown` fired, a restart of the checker fired the
  fast burn alert for one evaluation, 3 to 10 seconds after the stop, in
  every run, and a stop without a restart fired it about 4 seconds after
  the stop and kept it firing while the windows held the failed checks,
  up to 30 minutes. The alert is meant to stay quiet while the stream is down, but a
  restarted checker publishes `grpc_stream_up` only when its first check
  ends, and Prometheus marks the old series stale at its first scrape of
  the new process, so for about 10 seconds `unless ... grpc_stream_up == 0`
  had nothing to match while the failure ratios were still 1. The alert
  now stays quiet while the last value of `grpc_stream_up` in the past 30
  minutes (the longest short window of the alert) is 0. A stream that
  answers again and keeps failing a share of its checks pages as before.
- `GrpcStreamDown` resolved on the same restart and went back to pending
  for 2 more minutes (measured: resolved within 12 seconds of the stop). It
  now takes the last value of `grpc_stream_up` in the past 2 minutes, so a
  restart or a failed scrape does not end it; after a stop of the checker
  it fires on for those 2 minutes, until `GrpcStreamsCheckerDead` takes
  over.
- `GrpcStreamSeriesAbsent` (info) fired on a restart of the checker: the
  series had no current sample. A series now counts as there while it had
  a sample in the past 2 minutes.
- `GrpcStreamCleanupFailing` and `GrpcStreamPayloadInvalid` missed a
  failure that came before the first scrape of a new checker: the counter
  was first seen at 1, and `increase()` saw no change, so the alert needed
  a second failure. They now also fire on a count above 0 while
  `process_start_time_seconds` of the same `job` and `instance` says the
  checker started less than 10 minutes ago.
- Users who copied `grpc-streams-checker.rules.yml` into their own
  Prometheus must take the new file; the Helm chart and the demo stack
  load it as shipped.

### Added
- `freshness.maxFutureSeconds`: an optional bound on frame timestamps
  ahead of the checker's clock. A frame stamped further in the future ends
  the check with `result="validation_failed"` and
  `rule="invalid_timestamp"` (error `data in "ts" is 60.0s in the future,
  limit 5s`). Without it, as before, a timestamp of any size in the future
  passes. It applies wherever `freshness` does: streams, unary and
  client-streaming calls, scenario checks. A value that is not a number of
  0 or more stops the checker with exit code 2 and names the stream.

### Changed
- README: `expectedGapMs` alone does not bound the first frame below
  `firstFrameTimeoutMs`; `expect.changes` asks for one change within a
  check, not between every two consecutive frames; the alerting section
  describes the new expressions.
- Helm chart 0.17.0 with appVersion 2.15.0.

### Upgrading
- Nothing is renamed or removed: no metric, label, alert or log field,
  and no port. A config without `maxFutureSeconds` checks as before.
- Take the new rules file if you copied it (see Fixed). The new clause of
  `GrpcStreamCleanupFailing` and `GrpcStreamPayloadInvalid` reads
  `process_start_time_seconds`, which the checker exports by default; it
  needs the same `job` and `instance` labels on that series as on the
  stream counters, which a plain scrape gives.

## [2.14.0] - 2026-12-21

### Added
- Time placeholders in `trigger.request` and `cleanup.request` of a
  scenario check: `${NOW_SECONDS}`, `${NOW_MS}` and `${NOW_RFC3339}`, the
  time at which the call is made as Unix seconds, Unix milliseconds and an
  RFC 3339 UTC timestamp with milliseconds, each with an optional signed
  offset in whole seconds (`${NOW_SECONDS+180}`, `${NOW_MS-5}`,
  `${NOW_RFC3339+180}`). They are filled at every trigger and cleanup
  call, so the value moves from check to check. A value that is only
  `${NOW_SECONDS...}` or `${NOW_MS...}` becomes a number, which fits an
  `int64` field and the `seconds` of a `google.protobuf.Timestamp`;
  inside text it is put in as text.
- Demo: `CreateAlertRequest` and `Alert` in `examples/price.proto` have
  an `expires_at` (Unix seconds). The demo server refuses an alert whose
  `expires_at` is missing or not in the future (`INVALID_ARGUMENT`) and
  logs the expiry of every alert it creates; `alert_scenario` and
  `lost_alerts` set it with `${NOW_SECONDS+180}`.

### Changed
- Config validation: a time placeholder anywhere but `trigger.request`
  and `cleanup.request` (the stream's own `request` or `requests`,
  `expect.match`, a `/regex/`, `auth` and every other setting), a
  malformed offset (`${NOW_SECONDS + 180}`, `${NOW_MS+1.5}`) or an
  offset above about 100 years stops the checker with exit code 2 and
  names the stream and the setting. Keys that start with `_` (notes) are
  not checked.
- In `trigger.request` and `cleanup.request` the names `NOW_SECONDS`,
  `NOW_MS` and `NOW_RFC3339` are never environment variables; when the
  environment sets one of them and a request uses it, the config load logs
  a warning. Longer names such as `${NOW_SECONDS_LATE}` stay environment
  variables.
- Helm chart 0.16.0 with appVersion 2.14.0.

### Upgrading
- Nothing changes for a config without these placeholders: no metric,
  label, alert or log field is renamed or removed and no port changed.
- A request of a trigger or cleanup that used `${NOW_SECONDS}`,
  `${NOW_MS}` or `${NOW_RFC3339}` for an environment variable of that name
  now gets the time instead; rename the variable. Such a placeholder in
  the stream's own `request` was sent as literal text before and is now a
  config error.
- The demo `CreateAlert` now needs `expires_at` in the future: a config
  of your own against the demo server adds
  `"expires_at": "${NOW_SECONDS+180}"` to its trigger request.

## [2.13.0] - 2026-12-21

### Added
- Scenario checks: a server-streaming stream with a `"trigger"` makes one
  unary call once the stream is open (`{ "method", "request" }`, optional
  `"service"`, `"package"`, `"addr"`, `"proto"` and `"delayMs"`) and
  passes when the frame about what that call made arrives within the
  budget. "Open" means the server sent its response headers or a first
  frame, or `trigger.delayMs` (default 1000 ms) passed since the call
  started, whichever comes first.
- Placeholders: `${CHECK_ID}`, a random id per check (per probe), and
  `${trigger.<field>}`, a field of the trigger's response, in
  `trigger.request` (`${CHECK_ID}` and environment variables),
  `cleanup.request` and `expect.match`. The `expect.match` entries with
  them recognise the check's frame; every other frame on the stream is
  ignored, and the matching frame must pass the rest of `expect` and
  `freshness`. A value that is only `${trigger.<field>}` keeps the field's
  type.
- `"cleanup"`: one unary call of the same shape after every check whose
  trigger answered, pass or fail, timeouts included (a check that ends
  while the trigger is in flight waits for its answer), with
  `cleanup.timeoutMs` (default 5000). A failed cleanup does not change the
  result: it is logged at warn level (`cleanup call failed, the object
  made by the trigger may be left`) and counted in the new
  `grpc_stream_cleanup_total{result="ok|error"}`, which starts at 0 for
  streams with a cleanup. On SIGTERM or SIGINT the checker ends the
  scenario checks in progress and makes their cleanups before it exits.
- Alert `GrpcStreamCleanupFailing` (warning): a cleanup failed in the
  last 10 minutes.
- Results of a scenario check use the existing values: `error` when the
  trigger fails, with its gRPC status in `code` and the message
  `trigger <Service>/<Method> failed: ...`; `timeout` when no matching
  frame comes, with a message that tells a stream that sent nothing after
  the trigger from one that sent only other frames, and the check id;
  `slow_first_frame` with `maxFirstFrameMs`, which limits the time from
  the trigger's answer to the matching frame. That time is the time to
  first frame of the check (`grpc_stream_first_frame_duration_seconds`).
- `probesPerRun` (every probe its own trigger, check id and cleanup),
  `perEndpoint` (trigger and cleanup go to the stream's endpoint unless
  they set their own `addr`), server reflection, `auth` with
  `tokenSource`, `labels` and `infoLabels` work with a trigger.
- Demo: `CreateAlert`, `DeleteAlert` and `WatchAlerts` (a `created`
  event per new alert, a heartbeat every second) in
  `examples/price.proto` and the demo server, whose new flag
  `--drop-alerts` answers `CreateAlert` without sending the event. The
  quick start config checks `alert_scenario`; the compose demo also
  checks `lost_alerts` against a server that drops the events. README
  section "Scenario checks".

### Changed
- Config validation: `trigger` needs a server-streaming method and
  `trigger` and `cleanup` unary ones (checked at startup when the proto
  file names them, else at the check); `hold`, `"transport": "grpc-web"`,
  `requests`, `teardown`, a per-stream `minFrames` above 1, `maxGapMs`,
  `expectedGapMs` and `expect.changes` cannot be used with a trigger; an
  unknown setting in `trigger` or `cleanup`, `cleanup` without `trigger`,
  a trigger without an `expect.match` entry that recognises its frame,
  `trigger.delayMs` not below the budget, `${trigger.<field>}` in
  `trigger.request`, a placeholder in a `/regex/` match, in the stream's
  own `request`, or in `expect.match` of a stream without a trigger stop
  the checker with exit code 2 and name the stream.
- Helm chart 0.15.0 with appVersion 2.13.0; the chart README now names
  its 0.15.x line (it still said 0.13.x).

### Upgrading
- Nothing changes for a config without `trigger`: no metric, label, alert
  or log field is renamed or removed and no port changed.
- An `expect.match` value that contains `${CHECK_ID}` or
  `${trigger.<field>}` was compared literally before; it is now a config
  error on a stream without a trigger.

## [2.12.0] - 2026-12-21

### Added
- Custom labels: `"labels": { "team": "payments" }` on a stream, and a
  top-level `"labels"` as the default of every stream (the stream's own
  win name by name; `""` leaves a default out). They are on every
  per-stream series of the stream: the check metrics, the hold metrics,
  the series of every endpoint with `perEndpoint` and the info series.
  Every per-stream metric carries the label names used anywhere in the
  config; a stream without one of them leaves it out, like `endpoint`.
- `grpc_stream_last_frame_info`, opt-in per stream with
  `"infoLabels": { "server": "meta.server" }`: after each passed check it
  is 1 with labels whose values come from the check's last frame (as
  strings, cut to 100 characters; a missing field gives an empty value).
  A stream has exactly one such series at any time (one per endpoint
  with `perEndpoint`): a changed value replaces the series in the same
  check, a failed check leaves the last one. Meant for identifiers that
  change seldom (version, instance, node), since each new value is a new
  series in Prometheus.
- The check log line and the webhook body carry a stream's custom labels
  under `labels`.
- Helm chart value `prometheusRule.extraLabels` (for example `[team]`):
  adds the labels to every `by (stream, method, addr, dc` of the alert
  and recording rules, so `GrpcStreamFirstFrameSlow`,
  `GrpcStreamHoldResetting`, `GrpcStreamHoldInvalidFrames` and the error
  budget alerts keep them and Alertmanager can route by them. The rules
  on single series keep every label without it. Covered by a second
  promtool test file.
- Demo: `btc_quotes` and `silent_quotes` carry `team="pricing"`;
  `pool_quotes` exports the host name of each replica with `infoLabels`
  (new field `server` in `PriceTick` of `examples/price.proto`, sent by
  the demo server). README section "Custom labels".

### Changed
- Config validation: a label name must be a Prometheus label name, not
  start with `__`, and not be `stream`, `method`, `addr`, `dc`,
  `endpoint`, `result`, `code`, `rule`, `reason`, `le`, `job` or
  `instance`; values are strings (`infoLabels` paths non-empty); at most
  10 names over all streams for `labels` and 10 for `infoLabels`; an
  `infoLabels` name cannot also be a `labels` name. A bad one stops the
  checker with exit code 2 and names the stream.
- Config reload: a stream whose label values change is replaced like a
  renamed stream (series with the old values removed, counters at 0, hold
  reopened, webhook state forgotten). A reload that changes the set of
  label names starts every per-stream series anew with the new names:
  counters restart at 0 and holds reopen, and no series with the old
  names is left. A reload that changes only `infoLabels` drops the
  affected info series until the next passed check.
- Helm chart 0.14.0 with appVersion 2.12.0.

### Upgrading
- Nothing changes for a config without `labels` or `infoLabels`: no
  metric, label, alert or log field is renamed or removed and no port
  changed.
- Log and webhook consumers see a new field `labels` only for streams
  with custom labels.
- After you add labels, an alert built on a `sum by (stream, method,
  addr, dc)` of your own drops them: add them to its `by` clause.

## [2.11.0] - 2026-12-21

### Added
- Unary methods (`rpc M(A) returns (B)`) are checked: the checker sends
  `request`, waits for the one response within `timeoutMs` and checks it
  like a frame. The kind comes from the method in the `.proto` file or
  from server reflection; no new setting. The results, metrics, alerts,
  dashboard, check log and webhook are those of a stream: `ok`, `timeout`
  (no answer), `error` with the gRPC status, `validation_failed`, `stale`,
  and `slow_first_frame`, as `maxFirstFrameMs` limits the response time.
  `frames` is 1 and the response time is the time to first frame.
- `expect` (`fields`, `match`, `range`), `freshness`, `probesPerRun`,
  `perEndpoint`, `auth` with `tokenSource` and `"transport": "grpc-web"`
  work for unary methods.
- Demo: `GetPrice` (unary) in `examples/price.proto` and the demo server
  (it answers in each demo mode: empty in `--broken`, old in `--stale`,
  never in `--silent`, a status in `--error`); `price_quote` in
  `streams.example.json`; `btc_price` (passes) and `broken_price`
  (`validation_failed`) in the demo stack, which now checks fourteen
  streams.
- README section "Unary checks".

### Changed
- When a stream's `proto` file declares the method, the checker reads its
  kind at startup and on every reload and stops with exit code 2 for a
  setting the method cannot honour: on a unary or client-streaming method
  a per-stream `minFrames` above 1, `maxGapMs`, `expectedGapMs`,
  `expect.changes` and `hold`; `requests` on a server-streaming or unary
  method; `teardown` on anything but a bidirectional method; `hold` on
  any method that is not server-streaming; a client-streaming or
  bidirectional method over grpc-web. Before, these ended every check
  with `result="error"` (or, for `hold`, logged `stream cannot be held`).
  Streams with server reflection still learn the method at run time and
  end the check with `result="error"` and the same message.
- A per-stream `minFrames` above 1 on a client-streaming method is an
  error; before, it was ignored. The global `minFrames` still applies only
  to streamed responses.
- The messages name the kind of the method, for example `"maxGapMs"
  compares response frames; RecordTicks is client-streaming and returns one
  response`.
- Helm chart 0.13.0 with appVersion 2.11.0.

### Upgrading
- A unary method used to end every check with `result="error"` and "<method>
  is a unary method; the checker calls streaming methods only"; it is now
  checked. A stream that pointed at a unary method on purpose to get a
  failing check now passes when the server answers.
- A config whose streams set one of the settings above on a method that
  cannot use it now stops the checker with exit code 2 (a reload with it is
  rejected and the running config stays). Such a stream failed every check
  before; remove the setting. No metric was renamed or removed and no port
  changed.

## [2.10.0] - 2026-12-21

### Added
- `auth.tokenSource`: the checker gets short-lived tokens itself and gets
  a new one before the old one expires, instead of `auth.token`, which is
  read from the environment once. Two kinds:
  - `{ "file": "/path" }`: the trimmed content of a file, read again when
    its modification time or size changes, so a sidecar or a mounted
    Secret can rotate it and the next check sends the new token.
  - `{ "url": "https://..." }`: an HTTP(S) request (`method`, `headers`,
    `body`, `timeoutSeconds`) whose JSON answer holds the token at
    `tokenPath` (a dot path such as `data.accessToken`), or whose whole
    answer is the token without `tokenPath`. It is fetched again every
    `refreshSeconds`, or at 80% of the remaining life of a JWT with `exp`.
    Optional `awsSigV4` signs the request with AWS Signature Version 4
    (header-based, payload hash included) for Lambda function URLs and
    API Gateway with IAM auth.
  `${VARS}` expand in the URL, headers, body strings and keys, so secrets
  stay in the environment.
- `auth.header` (default `authorization`) and `auth.scheme` (default
  `Bearer`; `""` sends the bare token), for servers that expect, for
  example, `accesstoken: <token>`. They work with `auth.token` too.
- The token goes to the periodic checks, held subscriptions, server
  reflection and grpc-web calls. A held subscription keeps the token it was
  opened with and takes the current one when it is opened again.
- When the source fails: the first token is fetched before the first
  check; a failed first fetch is logged and retried while the checks run
  and fail with `auth: no token yet: <reason>`. A failed refresh keeps the
  last good token and is retried after 5 s, doubling up to 60 s. Once a
  JWT has expired with no new one, checks fail with result `error` and
  `auth: the token expired <N>s ago and no new one could be fetched:
  <reason>`. The first successful retry brings the checks back without a
  restart. A config reload restarts the source when its settings changed.
- Metrics `grpc_streams_checker_auth_token_refresh_total{result="ok|error"}`
  (both start at 0) and
  `grpc_streams_checker_auth_token_last_refresh_timestamp_seconds`,
  exported only with a token source.
- Alert `GrpcStreamsCheckerAuthTokenRefreshFailing` (warning): every fetch
  of the token in the last 10 minutes failed, for 5 minutes.
- Config errors (exit code 2): `token` and `tokenSource` together, a
  `tokenSource` without exactly one of `file` and `url`, an unknown
  setting, a URL that is not http or https, an empty `tokenPath`, a
  `refreshSeconds` or `timeoutSeconds` that is not a positive number, an
  `awsSigV4` without `region`, `service` or a key (also when the key's
  environment variable is unset), a `header` that is not a gRPC header
  name. The messages never print a value.
- No token, key, request body or answer of the token endpoint appears in a
  log line, an error, a metric or the landing page; errors name the
  endpoint's host and the HTTP status or network error. A redirect from the
  token endpoint is an error.
- Demo stack: a second checker, `checker-auth` (metrics on port 4778),
  checks `auth_quotes` on a server that accepts only a valid token in the
  header `accesstoken`, with 60-second JWTs from a token endpoint that
  checks the AWS SigV4 signature of every request
  (`examples/demo-token-server.js`, `demo-server.js --require-token`).
- README section "Short-lived tokens".

### Changed
- Helm chart 0.12.0 with appVersion 2.10.0.

### Upgrading
- Nothing changes for configs without `auth.tokenSource`, `auth.header`
  and `auth.scheme`: `auth.token` is still sent as `authorization: Bearer
  <token>`. No metric was renamed or removed and no port changed.

## [2.9.0] - 2026-12-21

### Added
- Per-stream `"perEndpoint": true`: on every run the checker resolves the
  host of `addr` to all its IPv4 and IPv6 addresses and checks each address
  on its own connection, at the same time. One silent replica of N behind a
  headless Kubernetes Service or a DNS name with several records now fails
  on every run, where a check through the name, even with `probesPerRun`,
  reached it only in some runs.
- Label `endpoint` (`ip:port`, `[ip]:port` for IPv6) on the per-stream
  check metrics of such streams, one series per address, and the field
  `endpoint` in their check log lines. An address that leaves DNS loses its
  series at the next run; a new one starts its counters at 0.
- TLS and the HTTP/2 authority keep the host name when the checker
  connects to an address, so certificates issued for the name and routing
  by virtual host work as through the name.
- A failed lookup is a failed check (result `error`, error `cannot resolve
  <host>: <code>`) on the stream's series without `endpoint`; the series
  of the known endpoints stay until a lookup succeeds.
- Config errors (exit code 2): `perEndpoint` that is not a boolean, an
  `addr` that is not `host:port` or `host` (a scheme such as `dns:///`),
  `perEndpoint` with `"transport": "grpc-web"` (that client connects by
  URL and cannot pin an address) or with `probesPerRun` above 1 (every
  address is checked on every run already). `hold` stays on the name.
- Demo stack: `pool_quotes` checks three replicas behind the name
  `demo-pool`, one of them silent; `GrpcStreamDown` fires for that
  endpoint alone.
- README section "Every replica on its own (perEndpoint)": when it helps,
  when it cannot (replicas behind one address: use `probesPerRun`), the
  label and its cardinality, a headless Service example, DNS failures.

### Changed
- Alert and recording rules group and match by `endpoint` as well
  (`GrpcStreamFirstFrameSlow`, the error budget recording rules,
  `GrpcStreamErrorBudgetBurnFast` and `GrpcStreamErrorBudgetBurnSlow`), so
  one bad endpoint fires one alert with its `endpoint` label and has an
  error budget of its own. `GrpcStreamDown`, `GrpcStreamDataStale` and the
  burn rate alerts name the endpoint in their annotations when there is
  one.
- `GrpcStreamSeriesAbsent` fires only when no series of the stream is
  left (`unless on (stream, method, addr, dc)`), so an endpoint that leaves
  DNS, such as a pod replaced by a rollout, is no alert.
- Dashboard: the per-stream panels and the firing alerts table group by
  `endpoint` too and show it next to the stream name.
- Helm chart 0.11.0 with appVersion 2.9.0.

### Upgrading
- Nothing changes for streams without `perEndpoint`: their series carry
  no `endpoint` label, exactly as before. Prometheus treats a missing label
  and an empty one alike, so `{endpoint=""}` selects these series,
  `by (..., endpoint)` keeps one row per stream, and the shipped alerts
  fire with the same labels and annotations as in 2.8.0.
- Rules or recording rules of your own that aggregate the check metrics
  `by (stream, method, addr, dc)` merge the endpoints of a `perEndpoint`
  stream into one row; add `endpoint` where you want one per replica.
- A copy of the rules file of your own: take the new one, or the rows of a
  `perEndpoint` stream merge as above.

No metric was renamed or removed and no port changed.

## [2.8.0] - 2026-12-21

### Added
- Per-stream `expectedGapMs`, the normal time between two frames. It sets
  what the stream does not set itself: `maxGapMs` = 1.5 x `expectedGapMs`,
  `maxFirstFrameMs` = the global `firstFrameTimeoutMs`, `timeoutMs` =
  `maxFirstFrameMs` + (`minFrames` - 1) x `maxGapMs` + 1000. A quiet stream
  (a frame every 2 seconds, `minFrames: 5`) is configured with one number,
  passes at its pace, and still fails at once on a late first frame, a
  long gap or no frame at all. Needs `minFrames` of 2 or more.
- Config warnings, logged as `config warning` (level 40, the text in
  `warning`) at startup and on every reload: a check budget below
  `maxFirstFrameMs` + (`minFrames` - 1) x `maxGapMs`, where a healthy stream
  at its limits cannot pass, and a per-stream `timeoutMs` above 5000 with no
  `maxFirstFrameMs`, where a late first frame passes unnoticed. The config
  still loads and the exit codes stay the same.
- Gauge `grpc_stream_hold_consecutive_failures`: attempts in a row to open
  the held subscription that got no frame, 0 once a frame arrives. Such
  attempts are retries, not resets, so before no hold metric moved for a
  held stream that never delivers.
- Alert `GrpcStreamHoldNotDelivering` (warning): 3 or more such attempts in
  a row for 2 minutes. The rules file now has twelve threshold alerts.
- Demo stack: `quiet_quotes`, a frame every 2 seconds, configured with
  `expectedGapMs` alone; `silent_quotes` sets `"maxFirstFrameMs": 1000` and
  holds a subscription, so it fails after 1 second and fires
  `GrpcStreamHoldNotDelivering`.
- README: how `probesPerRun` relates to the number of replicas, time to
  alert of `GrpcStreamHoldResetting` with a faster rule for stalls,
  Envoy's default 15-second route timeout as a cause of resets at a fixed
  age, and what `increase()` extrapolation does to the reset threshold.

### Changed
- `maxFirstFrameMs` and `maxGapMs` end the check when the limit runs out,
  not when a late frame arrives. A stream with `maxFirstFrameMs` that sends
  no frame ends with `slow_first_frame` after `maxFirstFrameMs` instead of
  `timeout` at the end of the budget; a stream with `maxGapMs` that stalls
  before `minFrames` frames ends with `frame_gap` `maxGapMs` after its last
  frame instead of `insufficient_frames` at the end of the budget. The
  error reads `no frame within 1000ms, limit 1000ms` or `no frame within
  1500ms after frame 2, limit 1500ms`. Streams without these settings
  behave as before.
- `streams.example.json`: `eth_price_stream` with `"timeoutMs": 10000`
  also sets `"maxFirstFrameMs": 2000`, so the example loads with no
  warning.
- Helm chart 0.10.0 with appVersion 2.8.0.

### Fixed
- `GrpcStreamErrorBudgetBurnSlow` needs at least 1 / budget checks (100 at
  the default 99% target) in its 1d or 3d window. A checker started during
  an outage, with no history in Prometheus, fired it within seconds: its
  windows held only a few failed checks, a ratio of 1. With a check every
  30 seconds it now waits about 50 minutes in that case; with history in
  Prometheus nothing changes. `GrpcStreamErrorBudgetBurnFast` is
  unchanged: it stays quiet while the stream is down, and the README says
  what it does after a short outage right after a fresh start.

### Upgrading
- For streams with `maxFirstFrameMs` the result label of a silent stream
  changes from `timeout` to `slow_first_frame`; for streams with
  `maxGapMs` a stall changes from `insufficient_frames` to `frame_gap`.
  `GrpcStreamDown`, the error budget alerts and the dashboard count every
  result other than `ok` and need no change, and both results already
  start at 0 for such streams. Queries or alerts of your own on
  `grpc_stream_check_total{result="timeout"}` or
  `{result="insufficient_frames"}` for these streams should add
  `slow_first_frame` and `frame_gap`. Such checks also end sooner.
- A config that loads may now log `config warning` lines; they change
  nothing at run time.

No metric was renamed or removed and no label or port changed.

## [2.7.1] - 2026-12-20

### Fixed
- Dashboard: the panels "gRPC error codes" and "Invalid held frames by
  rule" leave out zero rows, like "Checks by result", "Validation failures
  by rule" and "Held stream resets by reason". The invalid held frame
  counters start at 0 since 2.6.0, so a held stream with `expect` showed a
  legend row that stayed at 0. A test keeps every per-minute panel that
  way.
- New README screenshot from the demo stack.

### Changed
- Helm chart 0.9.1 with appVersion 2.7.1.

The checker itself is unchanged; only the dashboard file and the
screenshot differ from 2.7.0.

## [2.7.0] - 2026-12-20

### Added
- Gauge `grpc_stream_max_inter_frame_gap_seconds`: the largest gap between
  consecutive frames within the last check, in seconds, the base unit of
  the Prometheus naming guide. It is set and removed together with
  `grpc_stream_max_inter_frame_ms`.
- Gauge `grpc_streams_checker_build_info{version}`, always 1, with the
  version of the running checker.
- README "Metrics": which counters start at 0, and what happens to the
  `dc` label when the scrape config also sets a target label `dc` (it
  becomes `exported_dc` unless `honor_labels: true`), with what to do.

### Changed
- When a stream is scheduled (at startup or added by a config reload), its
  counters start at 0: `grpc_stream_check_total` for every result its
  config can produce, `grpc_stream_validation_fail_total` for every rule it
  can fail, and `grpc_stream_frames_total`. Before, a series appeared with
  its first event, and `increase()` does not count the first sample of a
  new series: `GrpcStreamPayloadInvalid` and `GrpcStreamDataStale` did
  not fire for the first invalid or stale check after a restart, and a
  single such check was missed entirely. A stream with every setting exports up to 14 counter series from
  its start (8 results, 5 rules, frames), all removed with the stream on a
  config reload. `grpc_stream_error_total{code}` does not start at 0: the
  set of gRPC codes is open (17 codes), see the README.
- Alert `GrpcStreamStuttering` uses `grpc_stream_max_inter_frame_gap_seconds > 5`
  (the same 5 seconds as before); its summary shows the gap as a duration,
  for example "6.011s". Rules that copied the old expression keep working until
  3.0.0.
- Dashboard: the panel "Max inter-frame gap" reads the seconds gauge; the
  panels "Checks by result" and "Validation failures by rule" leave out
  zero rows, so the counters that start at 0 do not fill their legends.
- Helm chart 0.9.0 with appVersion 2.7.0.

### Deprecated
- Gauge `grpc_stream_max_inter_frame_ms`: it will be removed in 3.0.0. Use
  `grpc_stream_max_inter_frame_gap_seconds` (divide old thresholds by
  1000). Until then both are exported, so queries on `_ms` keep working.

No metric was renamed or removed and no label or port changed.

## [2.6.1] - 2026-12-20

### Added
- A landing page on `/`: the name of the checker and links to `/metrics`
  and `/healthz`, as the Prometheus guide on writing exporters suggests.
  The links are relative, so they also work behind a path prefix. Before,
  `/` answered 404.

### Changed
- The `# HELP` texts name the unit of every metric that has one in its
  name: `grpc_stream_max_inter_frame_ms` says milliseconds,
  `grpc_stream_first_frame_duration_seconds`, `grpc_stream_data_age_seconds`
  and `grpc_stream_hold_duration_seconds` say seconds.
- The help text of `grpc_stream_validation_fail_total` says what it has
  always counted: checks that failed payload validation, one per check, by
  the rule that failed, and lists the five rules. It said "frames" before.
- README "Metrics": the units of durations, ages and timestamps, the
  landing page, and the `process_*` and `nodejs_*` metrics of the checker
  process.
- Helm chart 0.8.1 with appVersion 2.6.1.

No metric, label, unit or port changed: dashboards, alert rules and queries
work as before.

## [2.6.0] - 2026-12-19

### Added
- Validation of held frames: on a stream with both `hold` and `expect`,
  every frame of the held subscription is checked against the `fields`,
  `match` and `range` rules of `expect`, the same rules as in a check. An
  invalid frame does not end or reset the held stream. This catches a
  subscription that starts to deliver bad data after a while, while every
  fresh stream of a check is still valid. `expect.changes` and `freshness`
  stay with the check. README section "Long-lived subscription (hold)".
- Counter `grpc_stream_hold_invalid_frames_total{rule}` (`missing_field`,
  `mismatch`, `out_of_range`), only for streams with `hold` and `expect`;
  the rules the stream's `expect` sets start at 0. Removed with the stream
  on a config reload.
- Alert `GrpcStreamHoldInvalidFrames` (warning): invalid frames kept
  arriving on the held subscription for 5 minutes. A single bad frame does
  not fire it. The rules file now has eleven threshold alerts and two error
  budget alerts.
- Log line `held stream frame failed validation` (warning, with `rule` and
  `error`) on the first invalid held frame after a valid one, so a run of
  invalid frames logs one line.
- Dashboard panels for held subscriptions: resets by reason, lifetime at
  reset (from the duration histogram) and invalid held frames by rule.
- Demo server flag `--stall=N`: every stream sends frames for N seconds,
  then stays open and silent. The demo stack has a new stream
  `stalling_quotes` with `hold` on such a server: its checks pass, its held
  subscription is reset by `silence` about every 26 seconds and
  `GrpcStreamHoldResetting` fires. `broken_quotes` holds a subscription
  too, so the invalid held frames and their alert show in the demo, and
  `flaky_quotes` makes three probes per run, so the probe success ratio
  shows on the dashboard.
- New README screenshot with the held subscription panels.

### Changed
- `startHold()` reports `rule` and `error` with every `frame` event (both
  `null` for a valid frame or a stream without `expect`).
- A `match` regex is compiled once, not for every frame.
- Helm chart 0.8.0 with appVersion 2.6.0.

### Fixed
- A `/regex/` in `expect.match` that does not compile, such as `"/[/"`,
  stops the checker at startup with exit code 2 and names the stream and
  field; before, the first frame of a check threw and the process crashed.
- The description of the dashboard panel "Validation failures by rule"
  lists every rule; `out_of_range` and `frozen` were missing.

Streams without `hold` behave exactly as before, and so do held streams
without `expect`.

## [2.5.0] - 2026-12-19

### Added
- `hold`, an optional per-stream setting (`{ "maxSilenceSeconds": 10 }`):
  besides the periodic checks the checker keeps one subscription of the
  stream open, on its own connection and with no deadline, and reports
  what happens to it. This catches what a check of about a second cannot
  see: a stream that stalls after a few seconds, and a proxy that cuts
  every stream at a fixed age. A held stream ends by `silence` (no frame
  for `maxSilenceSeconds`), `ended` (the server closed it with OK) or
  `error` (any other status), and is opened again after a backoff of 1 s
  doubling up to 30 s. Only a stream that delivered a frame counts as a
  reset. Server-streaming methods over native gRPC only. README section
  "Long-lived subscription (hold)".
- Metrics `grpc_stream_hold_resets_total{reason}` (all reasons start at
  0), histogram `grpc_stream_hold_duration_seconds` (how long a held
  stream lived before its reset), `grpc_stream_hold_last_frame_timestamp_seconds`
  and `grpc_stream_hold_frames_total`, removed with the stream on a
  config reload.
- Alert `GrpcStreamHoldResetting` (warning): the held subscription of a
  stream was reset 3 times or more in 30 minutes. One reset, such as a
  deploy of the server, does not fire it. The rules file now has ten
  threshold alerts and two error budget alerts.
- Log lines `held stream reset` (warning, with reason, code, age and
  frames), `held stream delivering` and `held stream got no frame`.
- `startHold()` in `src/hold.js` holds a stream from other code, the way
  `checkStream()` checks one.

### Changed
- A failed server reflection lookup is no longer cached until the next
  check of the stream drops it; the next caller asks the server again.
  Checks behave as before.
- Helm chart 0.7.0 with appVersion 2.5.0.

Streams without `hold` behave exactly as before: their checks, metrics,
alerts, log lines and webhook are unchanged.

## [2.4.0] - 2026-12-19

### Added
- `probesPerRun`, an optional per-stream setting (an integer from 1 to
  100, default 1). With K above 1 every run makes K calls of the stream at
  the same time, each on its own connection, so a run reaches more than one
  replica behind a balancer, including one that picks a backend per
  connection. The run is one check and is `ok` only if every probe is `ok`;
  otherwise it carries the result, code, error and failed rule of the first
  failed probe. `grpc_stream_up`, `grpc_stream_check_total`, the error
  budget alerts, the state webhook and `--once` count it once. README
  section "Several probes per run".
- Gauge `grpc_stream_probe_success_ratio`: the share of the probes of the
  last check that passed, 0 to 1, exported only for streams with
  `probesPerRun` above 1 and removed with the stream's other series on a
  config reload.
- Check log fields `probes` and `probesOk` (`null` with one probe).
- The dashboard panel "Success rate by stream" shows the probe success
  ratio of streams with several probes.

### Changed
- With several probes the measurements of a check are the worst of its
  probes: the longest time to first frame, the largest gap and data age,
  the fewest frames. The first-frame histogram gets one observation per
  check (the slowest probe) when every probe got a frame;
  `grpc_stream_frames_total` counts the frames of all probes. Streams
  without `probesPerRun` behave exactly as before.
- The `GrpcStreamDown` description explains that a probe success ratio
  between 0 and 1 means some replicas answer and some do not. The alert
  expression and `for:` are unchanged.
- Helm chart 0.6.0 with appVersion 2.4.0.

## [2.3.0] - 2026-12-19

### Added
- Grafana Alloy example in `deploy/alloy/config.alloy`: Alloy scrapes the
  checker and sends the samples to a Prometheus remote write endpoint, with
  the same `job` label, so the alert rules and the dashboard work unchanged.
  The demo stack runs it with
  `docker compose -f docker-compose.yml -f docker-compose.alloy.yml up --build`,
  where Prometheus only receives remote write and no longer scrapes the
  checker itself. README section "Grafana Alloy".
- Per-stream timing limits, off unless set. `maxFirstFrameMs`: a first frame
  that arrives later ends the check with the new result `slow_first_frame`
  (a stream with no frame at all still ends with `timeout`). `maxGapMs`: a
  gap between two consecutive frames over the limit ends it with the new
  result `frame_gap`. Both results keep the measured time to first frame
  and gap in the metrics and in the check log.
- Payload rules that look beyond one frame's fields, off unless set.
  `expect.changes`: listed fields (sequence numbers, timestamps) must take at
  least two different values within one check, else `validation_failed`
  with rule `frozen`. `expect.range`: listed fields must be numbers within
  `min` and `max`, else `validation_failed` with rule `out_of_range`; int64
  fields, which arrive as strings, are compared as numbers.
- Config validation for the new settings: positive numbers,
  `maxFirstFrameMs` below `timeoutMs`, `min` not above `max`, and
  `maxGapMs` and `expect.changes` only with `minFrames` of 2 or more. On a
  client-streaming method (one response) `maxGapMs` and `expect.changes` end
  the check with `error`.
- README section "Timing and content assertions"; the Grafana dashboard
  colours the two new results in "Checks by result".

### Changed
- Helm chart 0.5.0 with appVersion 2.3.0.
- The `GrpcStreamDown` description lists a slow first frame and a gap
  over the stream's limits among the causes. The alert expression and
  `for:` are unchanged.

### Fixed
- The rules file header said the defaults page after about 2 to 3 failed
  checks. `GrpcStreamDown` needs 2 minutes of failed checks: at least 5 in a
  row at the default 30-second interval, 6 when the first failure falls
  between two rule evaluations. A promtool unit test pins this down, and the
  README says it in the Alerting section.
- The README now states that `timeoutMs` covers all `minFrames` frames and
  how to size it for a quiet stream (a frame every 2 seconds and
  `minFrames: 5` need more than 8 seconds plus the first-frame time).

## [2.2.0] - 2026-12-16

### Added
- Error budget alerts next to the threshold alerts, by the multiwindow,
  multi-burn-rate method of the Google SRE Workbook. The SLI is the share of
  a stream's completed checks whose result is not `ok`
  (`grpc_stream_check_total`). `GrpcStreamErrorBudgetBurnFast` (`critical`,
  page) fires at 14.4 times the budget over 1h and 5m or 6 times over 6h and
  30m; `GrpcStreamErrorBudgetBurnSlow` (`warning`, ticket) at 3 times over 1d
  and 2h or once over 3d and 6h. They catch a stream that passes some checks
  and fails others, which never stays down long enough for `GrpcStreamDown`.
- Recording rules `stream:grpc_stream_check_failures:ratio_rate<window>` for
  5m, 30m, 1h, 2h, 6h, 1d and 3d (by `stream`, `method`, `addr`, `dc`), and
  `grpc_stream:slo_error_budget:ratio`, which holds the SLO target. A window
  without completed checks gives no ratio, so it never alerts; a stream that
  never failed gets 0.
- The default SLO target is 99% of checks pass (a budget of about 7 hours of
  failed checks in 30 days). For a stream checked every 30 seconds the fast
  alert needs 18 failed checks in an hour, 2 of them in the last 5 minutes.
  To change the target, edit `0.99` in `grpc_stream:slo_error_budget:ratio`.
- README section "Error budget alerts": which alert fires for what, what the
  default target means in failed checks, and how a per-stream
  `intervalSeconds` changes it. promtool unit tests for the new rules.

### Changed
- Helm chart 0.4.0 with appVersion 2.2.0. The application itself is
  unchanged; the release ships the new rules in the chart's PrometheusRule.

### Upgrading from 2.1.0
No breaking changes. What you may notice:
1. With `prometheusRule.enabled`, the chart's PrometheusRule gains the two
   error budget alerts and eight recording rules. Prometheus evaluates the
   1d and 3d windows on every rule evaluation; with many streams, check the
   rule evaluation time after the upgrade.
2. If you copied the rules file into your own Prometheus, take the new one
   from `deploy/helm/grpc-streams-checker/files/grpc-streams-checker.rules.yml`;
   the threshold alerts are unchanged.
3. `GrpcStreamErrorBudgetBurnFast` stays quiet while `grpc_stream_up == 0`,
   so a stream that is down still pages once, through `GrpcStreamDown`. After
   a long outage the fast burn alert can fire for a while after recovery;
   inhibit it in Alertmanager if that is a second page for you.

## [2.1.0] - 2026-12-15

### Added
- Per-stream `intervalSeconds`: set it on a stream to check that stream on
  its own interval; streams without it keep the top-level `intervalSeconds`.
  Every stream now runs on its own timer, and a check that is still running
  skips only its own stream's next tick. The value is validated at startup (a
  positive number, otherwise exit code 2).
- Config reload without a restart: send `SIGHUP`, or change the config file on
  disk (the file is polled, so files replaced by rename and Kubernetes
  ConfigMap symlink swaps are seen). The new file is validated like at
  startup; an invalid one is logged and the checker keeps the running config.
  Series of streams that are removed or relabelled leave `/metrics`, and
  cached protos and reflection descriptors are dropped.
- A JSON record of every check: each completed check logs one line with a
  fixed set of fields (`stream`, `method`, `addr`, `dc`, `result`, `code`,
  `frames`, `firstFrameMs`, `maxGapMs`, `dataAgeSeconds`, `durationMs`,
  `failedRule`, `error`; `null` where nothing was measured). Nothing to turn
  on: it is the existing "stream ok" / "stream check failed" log line.
- State-change webhook: add a top-level `webhook` with `url` and optional
  `headers` (both expand `${ENV_VAR}`) to get a JSON POST in daemon mode when
  a stream goes from ok to failing or back, and on a first check that fails.
  A timeout, an error or a non-2xx answer is logged with the receiver's host
  only and never affects the check. The values are validated at startup (exit
  code 2) and on reload.
- Every release tag now publishes the container image
  `ghcr.io/youngpabl0/grpc-streams-checker:<version>` for linux/amd64 and
  linux/arm64 and the Helm chart `oci://ghcr.io/youngpabl0/charts/grpc-streams-checker`.
  The chart's default image is the published image of its `appVersion`.

### Changed
- `grpc_stream_last_run_timestamp_seconds` is set after every completed check
  instead of after a full pass over all streams.
- Helm chart 0.3.0 with appVersion 2.1.0.

### Fixed
- `GrpcStreamStuttering` printed the gap through `humanize`, so 8000 ms read
  as "8kms"; it now prints "8000ms".
- `GrpcStreamNoRecentSuccess` no longer fires for a stream whose last check
  passed, which a stream checked less often than every 5 minutes would hit.

### Upgrading from 2.0.0
No breaking changes. What you may notice:
1. The per-check log line has a fixed set of fields in a new order; fields
   that were left out before (`code`, `error`, `dataAgeSeconds`) are now
   present as `null`, and `method`, `addr`, `dc`, `durationMs` and
   `failedRule` are new. Log parsers that match on field order or on a missing
   key need a look.
2. `GrpcStreamNoRecentSuccess` has a new expression
   (`... > 300 unless grpc_stream_up == 1`): if you copied the rule, take the
   new one from
   `deploy/helm/grpc-streams-checker/files/grpc-streams-checker.rules.yml`.
3. `grpc_stream_last_run_timestamp_seconds` moves after every check, not once
   per pass, so it advances more often when streams have different intervals.

## [2.0.0] - 2026-12-08

### Breaking
- The gauge `grpc_stream_first_frame_ms` is removed. Use the histogram
  `grpc_stream_first_frame_duration_seconds` (in seconds), for example
  `histogram_quantile(0.9, sum by (stream, le) (rate(grpc_stream_first_frame_duration_seconds_bucket[5m])))`.
  The alert `GrpcStreamFirstFrameSlow` now fires when the 90th percentile of
  time to first frame over 5 minutes stays above 2 s for 5 minutes.
- The last-value gauges `grpc_stream_max_inter_frame_ms` and
  `grpc_stream_data_age_seconds` are no longer left at the last good value.
  A check that does not measure them (fewer than two frames for the gap, no
  data age for the age: a timeout, an error, a frame that failed `expect`)
  removes the stream's series, so it goes absent until a check measures it
  again. A `stale` check still reports the age it measured.
- Payload validation has no `empty_frame` rule and no `expect.nonEmpty` key
  any more (the key is ignored). With the proto-loader defaults a message with
  fields never decodes to an empty object, so the rule only ever failed
  messages without fields.
- `LOG_PRETTY` is removed: logs are always JSON lines. For readable logs pipe
  them through `npx pino-pretty`.
- `deploy/kubernetes/` is removed: the Helm chart in
  `deploy/helm/grpc-streams-checker/` is the only Kubernetes deploy
  (`helm template ... | kubectl apply -f -` gives plain manifests).
- The alert rules moved from `alerts/grpc-streams-checker.rules.yml` to
  `deploy/helm/grpc-streams-checker/files/grpc-streams-checker.rules.yml`,
  the only copy.
- Node.js 22 or later is required (`engines` `>=22`, was `>=18`); the Docker
  image runs on `node:26-alpine` (was `node:20-alpine`).
- The Prometheus client library `prom-client` is replaced by its renamed
  successor `@prometheus-io/client`. All `grpc_stream_*` metrics and the
  existing default process and Node.js metrics keep their names, and
  `/metrics` keeps its content type; the default metrics gain
  `nodejs_eventloop_utilization_histogram` and
  `nodejs_eventloop_utilization_summary`.
- Configuration is validated more strictly at startup (exit code 2 with the
  setting named): `TIMEOUT_MS`, `INTERVAL_SECONDS`, `MIN_FRAMES`, `PORT` and
  the per-stream `timeoutMs`, `minFrames` and `requestDelayMs` must be positive
  numbers (whole numbers for `MIN_FRAMES`, `minFrames` and `PORT`) within
  timer range, and `streams` and `protoIncludeDirs` must be arrays. Such
  values used to run the checker every millisecond or fail later with a
  `TypeError`.
- A unary method ends the check with `result="error"` and the message
  "<method> is a unary method; the checker calls streaming methods only", on
  both transports.

### Upgrading from 1.0.0
1. Run on Node.js 22 or later, or use the image built from the `Dockerfile`.
2. Replace queries and alerts on `grpc_stream_first_frame_ms` (milliseconds)
   with `histogram_quantile()` over
   `grpc_stream_first_frame_duration_seconds_bucket` (seconds).
3. Panels or alerts on `grpc_stream_max_inter_frame_ms` and
   `grpc_stream_data_age_seconds` see no series while a stream is down; use
   `grpc_stream_up` or `GrpcStreamDown` for the outage itself.
4. Take the alert rules from
   `deploy/helm/grpc-streams-checker/files/grpc-streams-checker.rules.yml`
   (or `prometheusRule.enabled=true` in the Helm chart) instead of `alerts/`.
5. Deploy to Kubernetes with the Helm chart instead of `deploy/kubernetes/`.
6. Drop `LOG_PRETTY` and `expect.nonEmpty` from your environment and configs;
   pipe logs through `npx pino-pretty` if you want readable output.
7. Start the checker once with your config: a value the stricter validation
   rejects stops it with exit code 2 and names the setting.

### Added
- Checks for **bidirectional** and **client-side streaming** RPCs (#1). The
  method's descriptor picks the call shape; new stream keys `requests` (frames
  sent after the stream opens), `requestDelayMs` (pause between them) and
  `teardown` (bidirectional: frames sent before the half-close). Response
  frames get the existing checks (`minFrames`, first frame, inter-frame gap,
  `expect`, `freshness`); a client stream's single response is checked with
  `expect` and `freshness`. A bidirectional check leaves like a real client:
  teardown frames, a half-close, then the server ends the call (bounded by the
  call deadline). Existing server-streaming configs work unchanged.
- **grpc-web** checks: a stream with `"transport": "grpc-web"` is called the
  way a browser client calls it, over HTTP with `application/grpc-web+proto`
  framing through a grpc-web proxy (Envoy's `grpc_web` filter), at the
  stream's `addr`; `tls` picks https or http. All assertions apply
  (`minFrames`, first frame, inter-frame gap, `expect`, `freshness`);
  grpc-status comes from the trailers frame or the headers of a trailers-only
  response, HTTP errors map to gRPC codes as in gRPC's HTTP mapping, `auth`
  goes out as HTTP headers. Server-streaming methods only and a `proto` file is
  required: `requests`, `teardown` or `reflection` with grpc-web stop the
  checker at startup. No new dependency.
- **Data freshness** check: an optional per-stream rule
  `{"field": "ts", "maxAgeSeconds": 10}` compares the timestamp inside each
  frame with the checker's clock (epoch numbers in s, ms, us or ns, RFC 3339
  strings, `google.protobuf.Timestamp`). A frame older than the limit ends the
  check with the new result `stale`; a missing or unparsable timestamp gives
  `validation_failed` with rule `invalid_timestamp`. New gauge
  `grpc_stream_data_age_seconds` and alert `GrpcStreamDataStale`.
- **Server reflection**: a stream with `"reflection": true` instead of
  `proto` fetches its schema from the server over `grpc.reflection.v1`, with a
  fallback to `grpc.reflection.v1alpha`; descriptors are cached per address and
  dropped after a check that ends in `error`.
- **Helm chart** in `deploy/helm/grpc-streams-checker/`: ConfigMaps for the
  config and the `.proto` files, a Deployment with probes and a hardened
  securityContext, a Service, and an optional ServiceMonitor and
  PrometheusRule carrying the bundled alert rules.
- **Demo stack** in `deploy/docker-compose/`: demo servers in healthy, slow,
  flaky, broken, silent and stale modes, an Envoy grpc-web proxy, the checker,
  Prometheus with the bundled alert rules and Grafana with the bundled
  dashboard, started with one `docker compose up`.
- **Grafana dashboard** in `deploy/grafana/`, importable as is, with panels
  for stream status, results (`stale` included), error codes, validation
  failures, time to first frame, inter-frame gaps, data age, frames per check,
  last success and firing alerts.
- Demo server flags `--stale`, `--reflection`, `--error=CODE`, `--cycle`,
  `--jitter`, `--port`, and the methods `WatchPrices` (bidirectional) and
  `RecordTicks` (client stream).
- New README screenshot taken from the demo stack.

### Changed
- `express` replaced by `node:http` for `/metrics` and `/healthz` (same paths,
  status codes and content types, 404 elsewhere).
- Dependencies updated: `@grpc/grpc-js` 1.14, `@grpc/proto-loader` 0.8,
  `pino` 10; `npm audit` reports no known vulnerabilities.
- Docker image: Alpine packages upgraded at build time and npm, npx and
  corepack removed from the final image (the checker runs on node alone).
- Helm chart 0.2.0 with appVersion 2.0.0.

### Fixed
- The quick start: `streams.example.json` works on a fresh clone and the test
  suite runs the quick start, so a broken example fails CI.
- `GrpcStreamSeriesAbsent` fired on new series instead of vanished ones; it now
  fires for a stream that reported 10 minutes ago and has no series now.
- `GrpcStreamsCheckerDead` never fired once the checker was gone; it now uses
  the last value of the past hour and `absent_over_time`.
- `grpc_stream_max_inter_frame_ms` and `grpc_stream_data_age_seconds` showed
  the last good value while a stream was down (see Breaking).
- A unary method over grpc-web passed or failed depending on how many frames
  were asked for, while native gRPC failed with "Incorrect arguments passed";
  both transports now refuse it with the same message (see Breaking).

## [1.0.0] - 2026-07-27

First public release.

### Added
- Synthetic checks for gRPC **server-side streams**: open each stream as a real client,
  demand `minFrames` frames within a time budget (sustained flow, not just the first frame).
- **Per-frame payload validation** (`expect`): required fields, exact matches, `/regex/` matches,
  empty-frame detection.
- Runtime `.proto` loading via `@grpc/proto-loader` (no codegen), with `protoIncludeDirs`
  for imports.
- **11 Prometheus metrics** labelled by `stream`/`method`/`addr`/`dc`: up, checks by result,
  errors by gRPC code, first-frame gauge + histogram, max inter-frame gap, frames per
  check/total, validation failures by rule, last-success/last-run timestamps.
- Ready-made **Prometheus alert rules** (`alerts/`): stream down, slow first frame,
  stuttering, invalid payloads, gRPC errors, no recent success, dead checker.
- **Kubernetes manifests** (`deploy/kubernetes/`): Deployment with probes/resources/hardened
  securityContext, ConfigMaps, Service, ServiceMonitor + PrometheusRule.
- Demo gRPC server (`examples/demo-server.js`) with `--silent` / `--broken` / `--slow`
  failure modes; 60-second quick start.
- Config validation at startup (fail fast, exit code 2), overlapping-run guard,
  graceful SIGTERM/SIGINT shutdown, `--once` CI-gate mode, `--only=` stream filter.
- Test suite (unit + integration against a real in-process gRPC server), CI on Node 18/20/22.
