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
  help: 'Total stream checks, by result (ok|timeout|insufficient_frames|slow_first_frame|frame_gap|validation_failed|stale|error).',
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

const firstFrameSeconds = new client.Histogram({
  name: 'grpc_stream_first_frame_duration_seconds',
  help: 'Time to the first frame of a check, in seconds.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  buckets: [0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10],
  registers: [register],
});

const maxInterFrameMs = new client.Gauge({
  name: 'grpc_stream_max_inter_frame_ms',
  help: 'Largest gap between consecutive frames within the last check, in milliseconds.',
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
  help: 'Checks that failed payload validation, by rule (missing_field|mismatch|out_of_range|frozen|invalid_timestamp).',
  labelNames: ['stream', 'method', 'addr', 'dc', 'rule'],
  registers: [register],
});

const dataAgeSeconds = new client.Gauge({
  name: 'grpc_stream_data_age_seconds',
  help: 'Largest age of the data in the frames of the last check (now minus the frame timestamp), in seconds, for streams with a freshness rule.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  registers: [register],
});

const probeSuccessRatio = new client.Gauge({
  name: 'grpc_stream_probe_success_ratio',
  help: 'Share of the probes of the last check that passed, 0 to 1, for streams with probesPerRun above 1.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  registers: [register],
});

// ---- held subscription (streams with `hold`) ---------------------------------

const HOLD_RESET_REASONS = ['silence', 'ended', 'error'];

// Frame counts and last frame time of every running hold, by series key. A frame
// only updates these numbers; the three families below read them at scrape time.
const holds = new Map();
const seriesKey = (labels) => JSON.stringify([labels.stream, labels.method, labels.addr, labels.dc]);

const holdResetsTotal = new client.Counter({
  name: 'grpc_stream_hold_resets_total',
  help: 'Held subscriptions that delivered frames and then ended, by reason (silence|ended|error).',
  labelNames: ['stream', 'method', 'addr', 'dc', 'reason'],
  registers: [register],
});

const holdDurationSeconds = new client.Histogram({
  name: 'grpc_stream_hold_duration_seconds',
  help: 'How long a held subscription lived, from open to its reset, in seconds.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  buckets: [0.5, 1, 2, 5, 15, 30, 60, 300, 900, 3600, 21600, 86400],
  registers: [register],
});

const holdLastFrame = new client.Gauge({
  name: 'grpc_stream_hold_last_frame_timestamp_seconds',
  help: 'Unix timestamp of the last frame on the held subscription.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  registers: [register],
  collect() {
    for (const h of holds.values()) if (h.lastFrameMs !== null) this.set(h.labels, h.lastFrameMs / 1000);
  },
});

const holdFramesTotal = new client.Counter({
  name: 'grpc_stream_hold_frames_total',
  help: 'Frames received on the held subscription.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  registers: [register],
  collect() {
    for (const h of holds.values()) {
      if (h.frames > h.exported) this.inc(h.labels, h.frames - h.exported);
      h.exported = h.frames;
    }
  },
});

const holdInvalidFramesTotal = new client.Counter({
  name: 'grpc_stream_hold_invalid_frames_total',
  help: 'Frames on the held subscription that failed the stream\'s expect rules, by rule (missing_field|mismatch|out_of_range).',
  labelNames: ['stream', 'method', 'addr', 'dc', 'rule'],
  registers: [register],
  collect() {
    for (const h of holds.values()) {
      for (const [rule, n] of Object.entries(h.invalid)) {
        const exported = h.invalidExported[rule] || 0;
        if (n > exported) this.inc({ ...h.labels, rule }, n - exported);
        h.invalidExported[rule] = n;
      }
    }
  },
});

// The rule each `expect` key of a held stream can fail with.
const HOLD_RULES = { fields: 'missing_field', match: 'mismatch', range: 'out_of_range' };

/**
 * Start the series of a held subscription at 0, so increase() sees the first
 * event: the reset counters of every reason, the frame counter, and the
 * invalid frame counter of every rule the stream's `expect` sets.
 *
 * @param {object} labels { stream, method, addr, dc }
 * @param {object} [expect] the stream's expect rules
 * @return {object} { frames, lastFrameMs, invalid }: on every frame set the
 *   first two and add 1 to `invalid[rule]` for an invalid one
 */
function startHoldSeries(labels, expect) {
  for (const reason of HOLD_RESET_REASONS) holdResetsTotal.inc({ ...labels, reason }, 0);
  holdFramesTotal.inc(labels, 0);
  const invalid = {};
  for (const [key, rule] of Object.entries(HOLD_RULES)) {
    if (!expect || expect[key] === undefined) continue;
    invalid[rule] = 0;
    holdInvalidFramesTotal.inc({ ...labels, rule }, 0);
  }
  const h = {
    labels, frames: 0, exported: 0, lastFrameMs: null, invalid, invalidExported: {},
  };
  holds.set(seriesKey(labels), h);
  return h;
}

/** Count one reset of a held subscription that lived `ageSeconds`. */
function recordHoldReset(labels, reason, ageSeconds) {
  holdResetsTotal.inc({ ...labels, reason });
  holdDurationSeconds.observe(labels, ageSeconds);
}

/** Remove every hold series of one stream (hold stopped by a reload). */
function removeHoldSeries(labels) {
  holds.delete(seriesKey(labels));
  for (const family of [holdDurationSeconds, holdLastFrame, holdFramesTotal]) family.remove(labels);
  for (const reason of HOLD_RESET_REASONS) holdResetsTotal.remove({ ...labels, reason });
  for (const rule of Object.values(HOLD_RULES)) holdInvalidFramesTotal.remove({ ...labels, rule });
}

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

/**
 * Record the outcome of one check of one stream.
 *
 * The last-value gauges of the check's measurements (largest inter-frame gap,
 * data age) are set only when this check measured them; otherwise the stream's
 * series is removed, so a stream that is down goes absent instead of showing
 * the last good value. The probe success ratio exists only for a check of
 * several probes.
 *
 * @param {object} labels { stream, method, addr, dc }
 * @param {object} out result of checkStream()
 */
function recordCheck(labels, out) {
  checkTotal.inc({ ...labels, result: out.result });
  up.set(labels, out.result === 'ok' ? 1 : 0);
  if (out.code) errorTotal.inc({ ...labels, code: out.code });
  if (out.failedRule) validationFailTotal.inc({ ...labels, rule: out.failedRule });

  if (out.frames > 0) firstFrameSeconds.observe(labels, out.firstFrameMs / 1000);
  const received = out.framesReceived ?? out.frames;
  if (received > 0) framesTotal.inc(labels, received);
  framesLastCheck.set(labels, out.frames);
  if (out.frames > 1) maxInterFrameMs.set(labels, out.maxGapMs);
  else maxInterFrameMs.remove(labels);
  if (out.dataAgeSeconds != null) dataAgeSeconds.set(labels, out.dataAgeSeconds);
  else dataAgeSeconds.remove(labels);
  if (out.probes) probeSuccessRatio.set(labels, out.probesOk / out.probes);
  else probeSuccessRatio.remove(labels);
  if (out.result === 'ok') lastSuccess.set(labels, Math.floor(Date.now() / 1000));
}

// Every family keyed by a stream; the last three carry one more label.
const STREAM_FAMILIES = [
  up, firstFrameSeconds, maxInterFrameMs, framesLastCheck, framesTotal, dataAgeSeconds, probeSuccessRatio, lastSuccess,
];
const STREAM_FAMILIES_EXTRA_LABEL = [checkTotal, errorTotal, validationFailTotal];

/**
 * Remove every series of one stream, from every family (a config reload
 * dropped the stream or changed its labels).
 *
 * @param {object} labels { stream, method, addr, dc }
 */
async function removeStream(labels) {
  removeHoldSeries(labels);
  for (const family of STREAM_FAMILIES) family.remove(labels);
  for (const family of STREAM_FAMILIES_EXTRA_LABEL) {
    for (const { labels: series } of (await family.get()).values) {
      if (Object.keys(labels).every((k) => series[k] === labels[k])) family.remove(series);
    }
  }
}

module.exports = {
  register,
  recordCheck,
  removeStream,
  up,
  checkTotal,
  errorTotal,
  firstFrameSeconds,
  maxInterFrameMs,
  framesLastCheck,
  framesTotal,
  validationFailTotal,
  dataAgeSeconds,
  probeSuccessRatio,
  lastSuccess,
  lastRun,
  startHoldSeries,
  recordHoldReset,
  removeHoldSeries,
  holdResetsTotal,
  holdDurationSeconds,
  holdLastFrame,
  holdFramesTotal,
  holdInvalidFramesTotal,
};
