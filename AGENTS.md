# AGENTS.md

Instructions for AI coding agents and human contributors. [CONTRIBUTING.md](CONTRIBUTING.md) covers setup and pull requests; this file adds the rules for changing the code.

## Layout

- `src/`: the checker. `index.js` is the CLI entry; `checker.js`, `hold.js` (the long-lived subscription of streams with `hold`), `config.js`, `validate.js`, `freshness.js`, `reflection.js`, `grpcweb.js`, `auth.js` (auth metadata and token sources), `sigv4.js` (AWS Signature Version 4), `metrics.js`, `logger.js`; `src/proto/` holds the bundled gRPC reflection protos.
- `test/`: `node:test` suites (`*.integration.test.js` start a real in-process gRPC server), proto fixtures in `test/fixtures/`, promtool unit tests of the alert rules in `grpc-streams-checker.rules.test.yml`.
- `examples/`: `demo-server.js`, `demo-token-server.js` (short-lived tokens for the demo) and `price.proto`; `streams.example.json` in the root is the quick start config.
- `deploy/helm/grpc-streams-checker/`: the Helm chart; `files/grpc-streams-checker.rules.yml` holds the alert rules.
- `deploy/docker-compose/`: demo stack (demo servers, checker, Prometheus, Grafana; `streams.auth.demo.json` is the config of its second checker, with a token source); `docker-compose.alloy.yml` is the Grafana Alloy variant. `deploy/alloy/config.alloy`: Grafana Alloy example, mounted by that variant. `deploy/grafana/`: standalone dashboard JSON. `docs/`: README screenshot.

## Commands

```bash
npm ci
npm test            # node --test
npm run lint        # eslint src examples test
```

Quick start from a fresh clone (exits non-zero if any stream fails):

```bash
node examples/demo-server.js &
cp streams.example.json streams.json
node src/index.js --once
```

Demo stack: `cd deploy/docker-compose && docker compose up --build`; stop with `docker compose down -v`. Alloy variant: add `-f docker-compose.yml -f docker-compose.alloy.yml` to both commands.

Chart and alert rules, as CI runs them (CI takes `promtool` from the `prom/prometheus:v3.16.0` image; rendering needs `yq`; delete `rendered.rules.yml` and `rendered.labels.rules.yml` afterwards, git does not ignore them):

```bash
helm lint --strict deploy/helm/grpc-streams-checker
helm template ci deploy/helm/grpc-streams-checker \
  --set serviceMonitor.enabled=true,prometheusRule.enabled=true > /dev/null
helm template ci deploy/helm/grpc-streams-checker --set prometheusRule.enabled=true \
  --show-only templates/prometheusrule.yaml | yq '.spec' > rendered.rules.yml
promtool check rules rendered.rules.yml
helm template ci deploy/helm/grpc-streams-checker --set prometheusRule.enabled=true \
  --set 'prometheusRule.extraLabels={team}' \
  --show-only templates/prometheusrule.yaml | yq '.spec' > rendered.labels.rules.yml
promtool check rules rendered.labels.rules.yml
promtool test rules test/grpc-streams-checker.rules.test.yml test/grpc-streams-checker.rules.labels.test.yml
```

The Alloy example, as CI checks it:

```bash
docker run --rm -v "$PWD":/w -w /w grafana/alloy:v1.23.0 validate deploy/alloy/config.alloy
```

## Keep green before a push

- CI job `build` on Node 22, 24 and 26: `npm ci`, `npm run lint`, `npm test`. `npm test` also runs the fresh-clone quick start (`test/example-configs.test.js`), so a broken example fails it.
- CI job `helm`: the chart and alert rule commands above, and `alloy validate` of the Alloy example.

## Conventions

- Smallest complete change: do what the task needs and nothing around it.
- Reuse existing helpers (for example `dig()` in `src/validate.js`, `LOADER_OPTS` in `src/reflection.js`) instead of writing new copies.
- No new dependency for something a few lines of code can do.
- No options, flags or abstractions nobody asked for.
- Never cut validation or error handling: a bad config exits with code 2 and names the setting.
- Non-trivial logic gets a test in `test/`.
- Alert rules live only in `deploy/helm/grpc-streams-checker/files/grpc-streams-checker.rules.yml`. The chart and the compose demo load that file; nothing duplicates it.
- A change to metrics or config updates the README (metrics table, configuration and environment overrides) and `CHANGELOG.md`. New per-stream metrics keep the label set `stream`, `method`, `addr`, `dc`; per-stream check metrics also take `endpoint` (set only for streams with `perEndpoint`), and alert rules that group or match by stream include it. Every per-stream family gets the custom label names of the config (`useLabelNames()` in `src/metrics.js`): register a new one in `PER_STREAM_FAMILIES`. A `sum by` over streams in the rules starts with `by (stream, method, addr, dc`, which the chart extends with `prometheusRule.extraLabels`.
- Flag a breaking change as breaking, in the commit message and in `CHANGELOG.md`.
- New source files carry the SPDX header (`Apache-2.0`) like the existing ones.

## Commit style

From `git log`: one logical change per commit. A short capitalized subject without a trailing period, either imperative ("Fix alerts and config validation") or a feature name and a colon ("Server reflection: streams can resolve their schema from the server"). Then a blank line and a body that says what changed and why, as `- ` bullets or short paragraphs wrapped at about 72 columns. No trailers.
