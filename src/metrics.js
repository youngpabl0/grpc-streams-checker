/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const client = require('@prometheus-io/client');
const { splitExpect } = require('./validate');

const register = new client.Registry();
client.collectDefaultMetrics({ register });

// Per-stream check metrics carry `endpoint` ("ip:port") for streams with
// perEndpoint, one series per address; other streams leave it out, so their
// series are the same as without the label. The hold metrics never carry it.
// Every per-stream series also carries the custom labels of its stream
// ("labels" in the config): the label names are those of the whole config
// (useLabelNames), and a stream without one of them leaves it out, as with
// `endpoint`.

// ---- liveness of the stream itself -----------------------------------------

const up = new client.Gauge({
  name: 'grpc_stream_up',
  help: '1 if the last check passed (frames arrived and validation passed), else 0.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint'],
  registers: [register],
});

const checkTotal = new client.Counter({
  name: 'grpc_stream_check_total',
  help: 'Total stream checks, by result (ok|timeout|insufficient_frames|slow_first_frame|frame_gap|validation_failed|stale|error).',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint', 'result'],
  registers: [register],
});

const errorTotal = new client.Counter({
  name: 'grpc_stream_error_total',
  help: 'Stream check errors by gRPC status code.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint', 'code'],
  registers: [register],
});

// ---- latency ----------------------------------------------------------------

const firstFrameSeconds = new client.Histogram({
  name: 'grpc_stream_first_frame_duration_seconds',
  help: 'Time to the first frame of a check, in seconds.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint'],
  buckets: [0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10],
  registers: [register],
});

const maxInterFrameGapSeconds = new client.Gauge({
  name: 'grpc_stream_max_inter_frame_gap_seconds',
  help: 'Largest gap between consecutive frames within the last check, in seconds.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint'],
  registers: [register],
});

const maxInterFrameMs = new client.Gauge({
  name: 'grpc_stream_max_inter_frame_ms',
  help: 'Deprecated, will be removed in 3.0.0: use grpc_stream_max_inter_frame_gap_seconds. Largest gap between consecutive frames within the last check, in milliseconds.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint'],
  registers: [register],
});

// ---- volume & content -------------------------------------------------------

const framesLastCheck = new client.Gauge({
  name: 'grpc_stream_frames_last_check',
  help: 'Frames received during the last check.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint'],
  registers: [register],
});

const framesTotal = new client.Counter({
  name: 'grpc_stream_frames_total',
  help: 'Total frames received across all checks.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint'],
  registers: [register],
});

const validationFailTotal = new client.Counter({
  name: 'grpc_stream_validation_fail_total',
  help: 'Checks that failed payload validation, by rule (missing_field|mismatch|out_of_range|frozen|invalid_timestamp).',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint', 'rule'],
  registers: [register],
});

const dataAgeSeconds = new client.Gauge({
  name: 'grpc_stream_data_age_seconds',
  help: 'Largest age of the data in the frames of the last check (now minus the frame timestamp), in seconds, for streams with a freshness rule.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint'],
  registers: [register],
});

const probeSuccessRatio = new client.Gauge({
  name: 'grpc_stream_probe_success_ratio',
  help: 'Share of the probes of the last check that passed, 0 to 1, for streams with probesPerRun above 1.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint'],
  registers: [register],
});

// Calls of a stream's "cleanup" after a scenario check (streams with a trigger).
const cleanupTotal = new client.Counter({
  name: 'grpc_stream_cleanup_total',
  help: 'Cleanup calls after scenario checks, by result (ok|error); an error can leave the object the trigger made.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint', 'result'],
  registers: [register],
});

// One series per stream (per endpoint with perEndpoint), its labels taken from
// the last frame of the last passed check ("infoLabels" in the config).
const lastFrameInfo = new client.Gauge({
  name: 'grpc_stream_last_frame_info',
  help: 'Always 1; the labels set by the stream\'s infoLabels carry values from the last frame of its last passed check.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint'],
  registers: [register],
});

// The labels of the info series of every stream (and endpoint), by the JSON of
// its check labels: the one series to replace when the values change.
const infoSeries = new Map();

// ---- series that start at 0 -------------------------------------------------

const CHECK_RESULTS = ['ok', 'timeout', 'insufficient_frames', 'slow_first_frame', 'frame_gap', 'validation_failed', 'stale', 'error'];

/**
 * The check results and validation rules a stream's config can produce. Every
 * stream can pass, time out, get too few frames or fail with an error; the
 * other results and the rules need the setting that checks for them.
 *
 * @param {object} s stream config
 * @return {{results: string[], rules: string[]}}
 */
function possibleOutcomes(s) {
  // With a trigger, the expect.match entries that recognise the check's frame never fail it.
  const expect = s.trigger ? splitExpect(s.expect).rest : s.expect || {};
  const rules = [];
  if (expect.fields !== undefined) rules.push('missing_field');
  if (expect.match !== undefined) rules.push('mismatch');
  if (expect.range !== undefined) rules.push('out_of_range');
  if (expect.changes !== undefined) rules.push('frozen');
  if (s.freshness) rules.push('invalid_timestamp');
  const needs = {
    slow_first_frame: s.maxFirstFrameMs !== undefined,
    frame_gap: s.maxGapMs !== undefined,
    validation_failed: rules.length > 0,
    stale: Boolean(s.freshness),
  };
  return { results: CHECK_RESULTS.filter((r) => needs[r] ?? true), rules };
}

/**
 * Start the counters of a scheduled stream at 0: the check counter of every
 * result and the validation counter of every rule its config can produce, and
 * the frame counter and, for a stream with a cleanup, the cleanup counter of
 * both results. increase() then counts the first event of a series that
 * a scrape saw at 0. Adding 0 to a series that exists changes nothing, so a
 * config reload can call this again for a kept stream.
 *
 * @param {object} labels { stream, method, addr, dc } (and endpoint)
 * @param {object} s stream config
 */
function startStreamSeries(labels, s) {
  const { results, rules } = possibleOutcomes(s);
  for (const result of results) checkTotal.inc({ ...labels, result }, 0);
  for (const rule of rules) validationFailTotal.inc({ ...labels, rule }, 0);
  framesTotal.inc(labels, 0);
  if (s.cleanup) for (const result of ['ok', 'error']) cleanupTotal.inc({ ...labels, result }, 0);
}

// ---- held subscription (streams with `hold`) ---------------------------------

const HOLD_RESET_REASONS = ['silence', 'ended', 'error'];

// Frame counts and last frame time of every running hold, by series key. A frame
// only updates these numbers; the three families below read them at scrape time.
const holds = new Map();
const seriesKey = (labels) => JSON.stringify(labels);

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

const holdConsecutiveFailures = new client.Gauge({
  name: 'grpc_stream_hold_consecutive_failures',
  help: 'Attempts in a row to open the held subscription that got no frame; 0 once a frame arrives.',
  labelNames: ['stream', 'method', 'addr', 'dc'],
  registers: [register],
});

// The rule each `expect` key of a held stream can fail with.
const HOLD_RULES = { fields: 'missing_field', match: 'mismatch', range: 'out_of_range' };

/**
 * Start the series of a held subscription at 0, so increase() sees the first
 * event: the reset counters of every reason, the frame counter, the invalid
 * frame counter of every rule the stream's `expect` sets, and the gauge of
 * failed attempts in a row.
 *
 * @param {object} labels { stream, method, addr, dc }
 * @param {object} [expect] the stream's expect rules
 * @return {object} { frames, lastFrameMs, invalid }: on every frame set the
 *   first two and add 1 to `invalid[rule]` for an invalid one
 */
function startHoldSeries(labels, expect) {
  for (const reason of HOLD_RESET_REASONS) holdResetsTotal.inc({ ...labels, reason }, 0);
  holdFramesTotal.inc(labels, 0);
  holdConsecutiveFailures.set(labels, 0);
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
  for (const family of [holdDurationSeconds, holdLastFrame, holdFramesTotal, holdConsecutiveFailures]) family.remove(labels);
  for (const reason of HOLD_RESET_REASONS) holdResetsTotal.remove({ ...labels, reason });
  for (const rule of Object.values(HOLD_RULES)) holdInvalidFramesTotal.remove({ ...labels, rule });
}

// ---- bookkeeping --------------------------------------------------------------

const lastSuccess = new client.Gauge({
  name: 'grpc_stream_last_success_timestamp_seconds',
  help: 'Unix timestamp of the last successful check for this stream.',
  labelNames: ['stream', 'method', 'addr', 'dc', 'endpoint'],
  registers: [register],
});

const buildInfo = new client.Gauge({
  name: 'grpc_streams_checker_build_info',
  help: 'Always 1; the version label is the version of the running checker.',
  labelNames: ['version'],
  registers: [register],
});
buildInfo.set({ version: require('../package.json').version }, 1);

const lastRun = new client.Gauge({
  name: 'grpc_stream_last_run_timestamp_seconds',
  help: 'Unix timestamp of the last completed check run.',
  labelNames: ['addr', 'dc'],
  registers: [register],
});

// ---- auth token source (auth.tokenSource) ------------------------------------

// Registered only while a token source is configured (startAuthSeries).
const authTokenRefreshTotal = new client.Counter({
  name: 'grpc_streams_checker_auth_token_refresh_total',
  help: 'Fetches of the auth token from auth.tokenSource (for a file: reads of a changed file), by result (ok|error).',
  labelNames: ['result'],
  registers: [],
});

const authTokenLastRefresh = new client.Gauge({
  name: 'grpc_streams_checker_auth_token_last_refresh_timestamp_seconds',
  help: 'Unix timestamp of the last successful fetch of the auth token from auth.tokenSource; 0 before the first one.',
  registers: [],
});

/** Export the token source series, the refresh counters starting at 0. */
function startAuthSeries() {
  for (const m of [authTokenRefreshTotal, authTokenLastRefresh]) register.registerMetric(m);
  for (const result of ['ok', 'error']) authTokenRefreshTotal.inc({ result }, 0);
}

/** Stop exporting the token source series (the config no longer has one). */
function removeAuthSeries() {
  for (const m of [authTokenRefreshTotal, authTokenLastRefresh]) {
    register.removeSingleMetric(m.name);
    m.reset();
  }
}

/**
 * Record the outcome of one check of one stream.
 *
 * The last-value gauges of the check's measurements (largest inter-frame gap,
 * data age) are set only when this check measured them; otherwise the stream's
 * series is removed, so a stream that is down goes absent instead of showing
 * the last good value. The probe success ratio exists only for a check of
 * several probes.
 *
 * @param {object} labels { stream, method, addr, dc } (and endpoint)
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
  if (out.frames > 1) {
    maxInterFrameGapSeconds.set(labels, out.maxGapMs / 1000);
    maxInterFrameMs.set(labels, out.maxGapMs);
  } else {
    maxInterFrameGapSeconds.remove(labels);
    maxInterFrameMs.remove(labels);
  }
  if (out.dataAgeSeconds != null) dataAgeSeconds.set(labels, out.dataAgeSeconds);
  else dataAgeSeconds.remove(labels);
  if (out.probes) probeSuccessRatio.set(labels, out.probesOk / out.probes);
  else probeSuccessRatio.remove(labels);
  if (out.result === 'ok') lastSuccess.set(labels, Math.floor(Date.now() / 1000));
  if (out.result === 'ok' && out.info) setInfo(labels, { ...labels, ...out.info });
  for (const c of out.cleanups || []) cleanupTotal.inc({ ...labels, result: c.result });
}

/** Make `series` the one info series of the stream (or endpoint) with `labels`. */
function setInfo(labels, series) {
  const key = JSON.stringify(labels);
  const previous = infoSeries.get(key);
  if (previous && JSON.stringify(previous) !== JSON.stringify(series)) lastFrameInfo.remove(previous);
  lastFrameInfo.set(series, 1);
  infoSeries.set(key, series);
}

/**
 * Remove the info series of a stream and of all its endpoints (a config
 * reload changed or dropped its "infoLabels").
 *
 * @param {object} labels the stream's labels, without endpoint
 */
function removeInfoSeries(labels) {
  for (const [key, series] of infoSeries) {
    if (!Object.keys(labels).every((k) => series[k] === labels[k])) continue;
    lastFrameInfo.remove(series);
    infoSeries.delete(key);
  }
}

// Every family keyed by a stream; the last three carry one more label.
const STREAM_FAMILIES = [
  up, firstFrameSeconds, maxInterFrameGapSeconds, maxInterFrameMs, framesLastCheck, framesTotal, dataAgeSeconds, probeSuccessRatio, lastSuccess,
];
const STREAM_FAMILIES_EXTRA_LABEL = [checkTotal, errorTotal, validationFailTotal, cleanupTotal];

/**
 * Remove the check series of one stream, or of one endpoint of it, from
 * every check family: exactly the series with these labels, so the labels
 * of a stream without `endpoint` leave its endpoint series alone and the
 * other way round.
 *
 * @param {object} labels { stream, method, addr, dc } (and endpoint)
 */
async function removeCheckSeries(labels) {
  for (const family of STREAM_FAMILIES) family.remove(labels);
  const info = infoSeries.get(JSON.stringify(labels));
  if (info) lastFrameInfo.remove(info);
  infoSeries.delete(JSON.stringify(labels));
  for (const family of STREAM_FAMILIES_EXTRA_LABEL) {
    for (const { labels: series } of (await family.get()).values) {
      if (series.endpoint === labels.endpoint && Object.keys(labels).every((k) => series[k] === labels[k])) family.remove(series);
    }
  }
}

// Every family keyed by a stream (the hold families too), with the label names
// it was created with: useLabelNames() adds the custom names to them.
const PER_STREAM_FAMILIES = [
  ...STREAM_FAMILIES, ...STREAM_FAMILIES_EXTRA_LABEL,
  holdResetsTotal, holdDurationSeconds, holdLastFrame, holdFramesTotal, holdInvalidFramesTotal, holdConsecutiveFailures,
];
const ownLabelNames = new Map([...PER_STREAM_FAMILIES, lastFrameInfo].map((f) => [f, f.labelNames]));
let customNames = [];
let infoNames = [];

/** Give `family` its own label names plus `extra`, and drop every series it has. */
function relabel(family, extra) {
  family.labelNames = [...ownLabelNames.get(family), ...extra];
  family.sortedLabelNames = [...family.labelNames].sort();
  family.reset();
}

/**
 * Set the custom label names of the per-stream series: `labelNames` (the
 * names of "labels" over all streams) on every per-stream family, and
 * `infoLabelNames` on the info series as well. A metric's label names are
 * fixed, so a family whose names change starts empty: a change of
 * `labelNames` drops every per-stream series and every hold's counts, and the
 * caller starts its streams' series and holds anew (counters restart at 0);
 * a change of `infoLabelNames` alone drops only the info series, which come
 * back with the next passed check of each stream.
 *
 * @param {string[]} labelNames
 * @param {string[]} infoLabelNames
 * @return {boolean} true if `labelNames` changed and every per-stream series is gone
 */
function useLabelNames(labelNames = [], infoLabelNames = []) {
  const changed = JSON.stringify(labelNames) !== JSON.stringify(customNames);
  if (!changed && JSON.stringify(infoLabelNames) === JSON.stringify(infoNames)) return false;
  if (changed) {
    for (const family of PER_STREAM_FAMILIES) relabel(family, labelNames);
    holds.clear();
  }
  relabel(lastFrameInfo, [...labelNames, ...infoLabelNames]);
  infoSeries.clear();
  customNames = labelNames;
  infoNames = infoLabelNames;
  return changed;
}

/**
 * Remove every series of one stream, its hold series included, from every
 * family (a config reload dropped the stream or changed its labels). The
 * series of its endpoints go with removeCheckSeries per endpoint.
 *
 * @param {object} labels { stream, method, addr, dc }
 */
async function removeStream(labels) {
  removeHoldSeries(labels);
  await removeCheckSeries(labels);
}

module.exports = {
  register,
  recordCheck,
  removeStream,
  removeCheckSeries,
  startStreamSeries,
  possibleOutcomes,
  up,
  checkTotal,
  errorTotal,
  firstFrameSeconds,
  maxInterFrameGapSeconds,
  maxInterFrameMs,
  framesLastCheck,
  framesTotal,
  validationFailTotal,
  cleanupTotal,
  dataAgeSeconds,
  probeSuccessRatio,
  lastFrameInfo,
  removeInfoSeries,
  useLabelNames,
  lastSuccess,
  lastRun,
  buildInfo,
  startHoldSeries,
  recordHoldReset,
  removeHoldSeries,
  holdResetsTotal,
  holdDurationSeconds,
  holdLastFrame,
  holdFramesTotal,
  holdInvalidFramesTotal,
  holdConsecutiveFailures,
  authTokenRefreshTotal,
  authTokenLastRefresh,
  startAuthSeries,
  removeAuthSeries,
};
