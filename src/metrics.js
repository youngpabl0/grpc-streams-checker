/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const client = require('@prometheus-io/client');

const register = new client.Registry();
client.collectDefaultMetrics({ register });

// ---- liveness of the stream itself -----------------------------------------

const up = new client.Gauge({
  name: 'grpc_stream_up',
  help: '1 if the last check passed (frames arrived and validation passed), else 0.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  registers: [register],
});

const checkTotal = new client.Counter({
  name: 'grpc_stream_check_total',
  help: 'Total stream checks, by result (ok|timeout|insufficient_frames|validation_failed|stale|error).',
  labelNames: ['stream', 'method', 'addr', 'dc', 'result'],
  registers: [register],
});

const errorTotal = new client.Counter({
  name: 'grpc_stream_error_total',
  help: 'Stream check errors by gRPC status code.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'code'],
  registers: [register],
});

// ---- latency ----------------------------------------------------------------

const firstFrameMs = new client.Gauge({
  name: 'grpc_stream_first_frame_ms',
  help: 'Milliseconds until the first frame arrived (last check).',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  registers: [register],
});

const firstFrameSeconds = new client.Histogram({
  name: 'grpc_stream_first_frame_duration_seconds',
  help: 'Time to first frame, as a histogram.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  buckets: [0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10],
  registers: [register],
});

const maxInterFrameMs = new client.Gauge({
  name: 'grpc_stream_max_inter_frame_ms',
  help: 'Largest gap between consecutive frames within the last check.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  registers: [register],
});

// ---- volume & content -------------------------------------------------------

const framesLastCheck = new client.Gauge({
  name: 'grpc_stream_frames_last_check',
  help: 'Frames received during the last check.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  registers: [register],
});

const framesTotal = new client.Counter({
  name: 'grpc_stream_frames_total',
  help: 'Total frames received across all checks.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  registers: [register],
});

const validationFailTotal = new client.Counter({
  name: 'grpc_stream_validation_fail_total',
  help: 'Frames that failed payload validation, by rule.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'rule'],
  registers: [register],
});

const dataAgeSeconds = new client.Gauge({
  name: 'grpc_stream_data_age_seconds',
  help: 'Largest age of the data in the frames of the last check (now minus the frame timestamp), for streams with a freshness rule.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  registers: [register],
});

// ---- bookkeeping --------------------------------------------------------------

const lastSuccess = new client.Gauge({
  name: 'grpc_stream_last_success_timestamp_seconds',
  help: 'Unix timestamp of the last successful check for this stream.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  registers: [register],
});

const lastRun = new client.Gauge({
  name: 'grpc_stream_last_run_timestamp_seconds',
  help: 'Unix timestamp of the last completed check run.',
  labelNames: ['addr', 'dc'],
  registers: [register],
});

module.exports = {
  register,
  up,
  checkTotal,
  errorTotal,
  firstFrameMs,
  firstFrameSeconds,
  maxInterFrameMs,
  framesLastCheck,
  framesTotal,
  validationFailTotal,
  dataAgeSeconds,
  lastSuccess,
  lastRun,
};
