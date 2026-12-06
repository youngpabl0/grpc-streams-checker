# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow SemVer.

## [Unreleased]

### Added
- Checks for **bidirectional** and **client-side streaming** RPCs (#1). The method's descriptor
  picks the call shape; new stream keys `requests` (frames sent after the stream opens),
  `requestDelayMs` (pause between them) and `teardown` (bidirectional: frames sent before the
  half-close). Response frames get the existing checks (`minFrames`, first frame, inter-frame gap,
  `expect`, `freshness`); a client stream's single response is checked with `expect` and
  `freshness`. Existing server-streaming configs work unchanged.
- Demo server methods `WatchPrices` (bidirectional) and `RecordTicks` (client stream), checked by
  `streams.example.json` and the docker-compose demo stack.
- **grpc-web** checks: a stream with `"transport": "grpc-web"` is called the way a browser client
  calls it, over HTTP with `application/grpc-web+proto` framing through a grpc-web proxy (Envoy's
  `grpc_web` filter), at the stream's `addr`; `tls` picks https or http. All assertions apply
  (`minFrames`, first frame, inter-frame gap, `expect`, `freshness`); grpc-status comes from the
  trailers frame or the headers of a trailers-only response, HTTP errors map to gRPC codes as in
  gRPC's HTTP mapping, `auth` goes out as HTTP headers. Server-streaming methods only and a
  `proto` file is required: `requests`, `teardown` or `reflection` with grpc-web stop the checker
  at startup, a bidirectional or client-streaming method ends the check with `result="error"`. No
  new dependency.
- Demo stack: an Envoy grpc-web proxy in front of `demo-healthy`, checked by the new stream
  `btc_quotes_web`.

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
