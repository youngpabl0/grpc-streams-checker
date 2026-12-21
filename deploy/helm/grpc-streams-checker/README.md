# grpc-streams-checker Helm chart

Deploys [grpc-streams-checker](https://github.com/youngpabl0/grpc-streams-checker): synthetic
monitoring for gRPC streams (server-side, bidirectional and client-side, natively or over
grpc-web) and unary calls. It opens every stream like a real client, demands real frames with
valid payloads, and exports Prometheus metrics you can page on.

Chart version 0.16.x is versioned separately from the application; this chart runs application
version 2.14.0 (`appVersion`).

## What the chart installs

- a ConfigMap with `streams.json`, rendered from `config`, mounted at `/config/streams.json`;
- a ConfigMap with your `.proto` files, mounted at `/app/protos`;
- a Deployment with liveness (`/healthz`) and readiness (`/metrics`) probes, `25m/96Mi` requests,
  `200m/256Mi` limits and a hardened securityContext (non-root, read-only rootfs, no capabilities);
- a Service exposing `/metrics` on port 4777;
- optionally a ServiceMonitor and a PrometheusRule with the shipped alert rules: fourteen
  threshold alerts and two error budget alerts (prometheus-operator).

Pods roll on `helm upgrade` when the config or the protos change (a checksum annotation).

## Prerequisites

- Kubernetes and Helm 3.8 or later (OCI charts).
- A Prometheus that scrapes the pod: annotation-based scraping (on by default) or the
  prometheus-operator ServiceMonitor.

## Install

```bash
helm install streams-checker oci://ghcr.io/youngpabl0/charts/grpc-streams-checker --version 0.16.0 \
  --namespace monitoring --create-namespace \
  -f my-values.yaml
```

The default image is `ghcr.io/youngpabl0/grpc-streams-checker:2.14.0` (linux/amd64, linux/arm64).
The image and the chart are published to ghcr.io on every release.
To run your own build, set `image.repository` and `image.tag`.

## Configuring streams

`config` is rendered as `streams.json`, with the same schema as
[`streams.example.json`](https://github.com/youngpabl0/grpc-streams-checker/blob/v2.14.0/streams.example.json);
every key is described in the
[Configuration](https://github.com/youngpabl0/grpc-streams-checker/blob/v2.14.0/README.md#configuration)
section of the README. A minimal `my-values.yaml`:

```yaml
config:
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

protos:
  price.proto: |
    syntax = "proto3";
    ...

env:
  - name: GRPC_TOKEN
    valueFrom:
      secretKeyRef: { name: grpc-streams-checker-auth, key: token }
```

Auth tokens belong in a `Secret` exposed as an env var; the config references it as
`${GRPC_TOKEN}`, so no credentials live in the ConfigMap. When every stream uses
`"reflection": true`, drop the example proto with `--set protos=null`.

To check every pod behind a service on its own, point a stream at a headless Service
(`clusterIP: None`) and set `perEndpoint: true`: the checker resolves the name on every run and
checks each pod address, with one series per address (label `endpoint`); see
[Every replica on its own](https://github.com/youngpabl0/grpc-streams-checker/blob/v2.14.0/README.md#every-replica-on-its-own-perendpoint).
The checker needs no extra RBAC for this: it only resolves DNS.

## Values

| Key | Default | Meaning |
|---|---|---|
| `replicaCount` | `1` | Deployment replicas |
| `image.repository` | `ghcr.io/youngpabl0/grpc-streams-checker` | image |
| `image.tag` | `""` | defaults to the chart's `appVersion` |
| `image.pullPolicy` | `IfNotPresent` | |
| `imagePullSecrets` | `[]` | |
| `nameOverride`, `fullnameOverride` | `""` | |
| `config` | example `price_stream` config | contents of `streams.json` |
| `existingConfigMap` | `""` | use your own ConfigMap (key `streams.json`) instead of `config` |
| `protos` | example `price.proto` | `.proto` files by file name, mounted at `/app/protos` |
| `existingProtosConfigMap` | `""` | use your own ConfigMap with `.proto` files instead of `protos` |
| `env`, `envFrom` | `[]` | extra environment, for example the auth token from a Secret |
| `metricsPort` | `4777` | port of `/metrics` and `/healthz` in the pod |
| `podAnnotations`, `podLabels` | `{}` | |
| `scrapeAnnotations` | `true` | adds `prometheus.io/scrape`, `port` and `path` pod annotations |
| `podSecurityContext` | non-root, uid 1000, `RuntimeDefault` seccomp | |
| `securityContext` | no privilege escalation, read-only rootfs, all capabilities dropped | |
| `resources` | requests `25m/96Mi`, limits `200m/256Mi` | |
| `livenessProbe` | `GET /healthz` every 15s | |
| `readinessProbe` | `GET /metrics` every 15s | |
| `nodeSelector`, `tolerations`, `affinity` | empty | |
| `service.type` | `ClusterIP` | |
| `service.port` | `4777` | |
| `service.annotations` | `{}` | |
| `serviceMonitor.enabled` | `false` | create a prometheus-operator ServiceMonitor |
| `serviceMonitor.interval` | `30s` | |
| `serviceMonitor.scrapeTimeout` | `""` | |
| `serviceMonitor.path` | `/metrics` | |
| `serviceMonitor.labels` | `{}` | match your Prometheus's `serviceMonitorSelector` |
| `prometheusRule.enabled` | `false` | create a PrometheusRule with the shipped alert rules |
| `prometheusRule.labels` | `{}` | match your Prometheus's `ruleSelector` |
| `prometheusRule.extraLabels` | `[]` | custom labels of the streams (`labels` in the config) kept by the rules that sum series, e.g. `[team]`, so Alertmanager can route by them |
| `prometheusRule.additionalGroups` | `[]` | your own rule groups, appended after the shipped ones |

See [`values.yaml`](values.yaml) for every key with comments.

## Metrics and alerts

The metrics (`grpc_stream_*` and `grpc_streams_checker_build_info`) and the alert rules, with the error budget alerts and their SLO
target, are described in the
[README](https://github.com/youngpabl0/grpc-streams-checker/blob/v2.14.0/README.md#alerting).
A Grafana dashboard ships in
[`deploy/grafana/`](https://github.com/youngpabl0/grpc-streams-checker/tree/main/deploy/grafana).

## License

Apache-2.0.
