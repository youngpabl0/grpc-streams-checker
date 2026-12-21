#!/usr/bin/env node
/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const fs = require('node:fs');
const http = require('node:http');

const logger = require('./logger');
const metrics = require('./metrics');
const { loadConfig } = require('./config');
const checker = require('./checker');
const hold = require('./hold');
const webhook = require('./webhook');
const auth = require('./auth');

const CONFIG_PATH = process.env.CONFIG || 'streams.json';

// `--only=a,b` restricts the run to named streams (handy for debugging one flaky stream).
function onlyFilter() {
  const arg = process.argv.find((a) => a.startsWith('--only='));
  if (!arg) return null;
  return new Set(arg.slice('--only='.length).split(',').map((s) => s.trim()).filter(Boolean));
}

// The labels of a stream's series: the checker's own, then the stream's custom "labels".
const labelsOf = (cfg, s) => ({
  stream: s.name, method: s.method, addr: s.addr || cfg.addr, dc: cfg.dc, ...s.labels,
});

// The checker's own labels of a series (endpoint too, when set).
const OWN_LABELS = ['stream', 'method', 'addr', 'dc', 'endpoint'];

/**
 * The labels of a series as fields of a log line or a webhook body: the
 * checker's own at the top, the custom ones in `labels` (only when the stream
 * has any), so they never clash with the other fields.
 */
function labelFields(labels) {
  const fields = {};
  const custom = {};
  for (const [k, v] of Object.entries(labels)) (OWN_LABELS.includes(k) ? fields : custom)[k] = v;
  if (Object.keys(custom).length) fields.labels = custom;
  return fields;
}

// What a check of `s` (and its held subscription) gets from the config.
const callOpts = (cfg, s) => ({
  addr: cfg.addr,
  tls: cfg.tls,
  timeoutMs: s.timeoutMs || cfg.firstFrameTimeoutMs,
  minFrames: cfg.minFrames,
  auth: cfg.auth,
  includeDirs: cfg.protoIncludeDirs,
});

/** Log every warning of a loaded config (settings that load but cannot work as meant). */
const logWarnings = (cfg) => cfg.warnings.forEach((warning) => logger.warn({ warning }, 'config warning'));

/** Record the metrics of one check and log its outcome. */
function report(cfg, labels, out, started) {
  metrics.recordCheck(labels, out);

  // One line per completed check with the same fields every time (null when
  // not measured), documented in the README as the check record.
  const line = {
    ...labelFields(labels),
    result: out.result,
    code: out.code ?? null,
    frames: out.frames,
    firstFrameMs: Math.round(out.firstFrameMs),
    maxGapMs: Math.round(out.maxGapMs),
    dataAgeSeconds: out.dataAgeSeconds != null ? Math.round(out.dataAgeSeconds * 10) / 10 : null,
    durationMs: Date.now() - started,
    failedRule: out.failedRule ?? null,
    error: out.error ?? null,
    probes: out.probes ?? null,
    probesOk: out.probesOk ?? null,
  };
  if (out.result === 'ok') logger.info(line, 'stream ok');
  else logger.warn(line, 'stream check failed');
  for (const c of out.cleanups || []) {
    if (c.result === 'error') logger.warn({ ...labelFields(labels), code: c.code, error: c.error }, 'cleanup call failed, the object made by the trigger may be left');
  }

  metrics.lastRun.set({ addr: cfg.addr, dc: cfg.dc }, Math.floor(Date.now() / 1000));
}

/**
 * One check of one stream: record its metrics and log the outcome.
 * `live()` turns false when a config reload has stopped this stream's
 * schedule; a check still in flight then records nothing, so a removed
 * stream's series do not come back.
 *
 * A stream with `perEndpoint` resolves its host on every run and checks each
 * address at once, each on its own connection, with its own series (label
 * `endpoint`) and log line. `endpoints` holds the endpoints that have series
 * ("" for the stream's own series, used by a failed lookup); the series of an
 * address no longer resolved are removed, new ones start at 0. A failed
 * lookup is a failed check (result error) on the stream's own series and
 * leaves the series of the known endpoints alone. Resolves to the outcome of
 * the stream: the first failed endpoint's, its error prefixed with the
 * endpoint, or an ok one.
 */
async function checkOnce(cfg, s, live = () => true, endpoints = new Set()) {
  const labels = labelsOf(cfg, s);
  const started = Date.now();
  if (!s.perEndpoint) {
    const out = await checker.checkStream(s, callOpts(cfg, s));
    if (live()) report(cfg, labels, out, started);
    return out;
  }

  let found;
  try {
    found = await checker.resolveEndpoints(s.addr || cfg.addr);
  } catch (err) {
    const out = {
      result: 'error', firstFrameMs: 0, maxGapMs: 0, frames: 0, code: null, error: err.message, failedRule: null, dataAgeSeconds: null,
    };
    if (!live()) return out;
    if (!endpoints.has('')) metrics.startStreamSeries(labels, s);
    endpoints.add('');
    report(cfg, labels, out, started);
    return out;
  }
  const at = (endpoint) => ({ ...labels, endpoint });
  for (const e of found) {
    if (!live() || endpoints.has(e)) continue;
    metrics.startStreamSeries(at(e), s);
    endpoints.add(e);
  }
  const outs = await Promise.all(found.map((endpoint) => checker.checkStream(s, { ...callOpts(cfg, s), endpoint })));
  const failed = outs.findIndex((o) => o.result !== 'ok');
  const out = failed < 0 ? outs[0] : { ...outs[failed], error: `${found[failed]}: ${outs[failed].error}` };
  if (!live()) return out;
  outs.forEach((o, i) => report(cfg, at(found[i]), o, started));
  for (const e of [...endpoints]) {
    if (found.includes(e)) continue;
    endpoints.delete(e);
    await metrics.removeCheckSeries(e ? at(e) : labels);
  }
  return out;
}

/**
 * Hold the subscription of a stream with `hold` open (src/hold.js): its
 * metrics (`grpc_stream_hold_consecutive_failures` follows the `failures`
 * of the retry events, back to 0 on the first frame), and a log line per reset, per first frame after an open, per
 * first failed open in a row (later ones at debug level) and per first
 * invalid frame after a valid one (or after the start).
 *
 * @return {Function} stop()
 */
function holdStream(cfg, s) {
  const labels = labelsOf(cfg, s);
  const fields = labelFields(labels);
  const series = metrics.startHoldSeries(labels, s.expect);
  let resets = 0;
  let invalidRun = false;
  return hold.startHold(s, callOpts(cfg, s), (ev) => {
    if (ev.type === 'frame') {
      series.frames += 1;
      series.lastFrameMs = ev.time;
      if (ev.rule) {
        series.invalid[ev.rule] += 1;
        if (!invalidRun) logger.warn({ ...fields, rule: ev.rule, error: ev.error }, 'held stream frame failed validation');
      }
      invalidRun = Boolean(ev.rule);
    } else if (ev.type === 'delivering') {
      metrics.holdConsecutiveFailures.set(labels, 0);
      logger.info({ ...fields, resets }, 'held stream delivering');
    } else if (ev.type === 'reset') {
      resets += 1;
      metrics.recordHoldReset(labels, ev.reason, ev.ageSeconds);
      logger.warn({
        ...fields, reason: ev.reason, code: ev.code, ageSeconds: Math.round(ev.ageSeconds * 10) / 10, frames: ev.frames, error: ev.error,
      }, 'held stream reset');
    } else if (ev.type === 'retry') {
      metrics.holdConsecutiveFailures.set(labels, ev.failures);
      logger[ev.failures === 1 ? 'warn' : 'debug']({
        ...fields, code: ev.code, error: ev.error, failures: ev.failures, retryInMs: ev.delayMs,
      }, 'held stream got no frame, opening it again after a backoff');
    } else if (ev.type === 'unsupported') {
      logger.error({ ...fields, error: ev.error }, 'stream cannot be held');
    }
  });
}

/**
 * Check every stream now and then on its own timer: the stream's
 * `intervalSeconds`, else `defaultSeconds`. A slow backend must not stack
 * checks on top of each other: if a stream's previous check is still going
 * when its timer fires, that stream skips the tick; other streams go on.
 *
 * `check(stream, live)` gets a `live()` that turns false once the schedule
 * is stopped.
 *
 * @return {Function} stop(): clear the timers (shutdown, config reload)
 */
function scheduleStreams(streams, defaultSeconds, check) {
  let stopped = false;
  const live = () => !stopped;
  const timers = streams.map((s) => {
    let inFlight = false;
    const tick = async () => {
      if (inFlight) {
        logger.warn({ stream: s.name }, 'previous check of this stream still in flight, skipping this tick (interval < check time?)');
        return;
      }
      inFlight = true;
      try {
        await check(s, live);
      } catch (err) {
        logger.error({ stream: s.name, err: err.message }, 'check failed to run');
      } finally {
        inFlight = false;
      }
    };
    tick();
    return setInterval(tick, (s.intervalSeconds || defaultSeconds) * 1000);
  });
  return () => {
    stopped = true;
    timers.forEach(clearInterval);
  };
}

/**
 * Schedule the streams of `cfg` (narrowed by `only`) and swap them for a new
 * config on reload(). The new file goes through loadConfig(), the same
 * validation as at startup; an invalid one is logged and the running config
 * stays. On a swap the old schedule stops, cached protos and reflection
 * descriptors are dropped, and every series of a stream that is gone or whose
 * labels changed is removed. Reloads run one after another. Every stream
 * of a schedule starts its counters at 0 (metrics.startStreamSeries).
 *
 * The ok/failing state of each stream is kept in memory for the webhook: a
 * kept stream keeps its state over a reload, a removed one forgets it.
 *
 * A stream with `hold` also keeps one subscription open. On a swap a hold whose
 * stream and settings are unchanged runs on untouched; any other is stopped and
 * its series removed, and a new or changed stream's hold starts.
 */
function runStreams(cfg, only) {
  let current;
  // A stream is kept over a reload when all its labels are; a changed value of
  // a custom label replaces its series like a renamed stream's.
  const key = (l) => JSON.stringify(l);
  const states = webhook.stateTracker();
  const holds = new Map(); // series key -> { sig, labels, stop }
  const endpoints = new Map(); // series key -> endpoints with series (perEndpoint streams)
  const endpointsOf = (k) => {
    if (!endpoints.has(k)) endpoints.set(k, new Set());
    return endpoints.get(k);
  };

  const syncHolds = (c, streams) => {
    const wanted = new Map();
    for (const s of streams) {
      if (s.hold) wanted.set(key(labelsOf(c, s)), { s, sig: JSON.stringify([s, callOpts(c, s)]) });
    }
    for (const [k, h] of holds) {
      if (wanted.has(k) && wanted.get(k).sig === h.sig) continue;
      h.stop();
      holds.delete(k);
      metrics.removeHoldSeries(h.labels);
    }
    for (const [k, { s, sig }] of wanted) {
      if (!holds.has(k)) holds.set(k, { sig, labels: labelsOf(c, s), stop: holdStream(c, s) });
    }
  };

  // A state change goes to the webhook, if one is set, without waiting for it:
  // a slow or failing receiver never delays a check or its schedule.
  const check = (c) => async (s, live) => {
    const labels = labelsOf(c, s);
    const out = await checkOnce(c, s, live, endpointsOf(key(labels)));
    if (!live()) return out;
    const change = states.update(key(labels), out.result);
    if (change && c.webhook) {
      webhook.notify(c.webhook, {
        ...labelFields(labels), ...change, result: out.result, code: out.code ?? null,
        error: out.error ?? null, time: new Date().toISOString(),
      });
    }
    return out;
  };

  const schedule = (c) => {
    const streams = c.streams.filter((s) => !only || only.has(s.name));
    for (const s of streams) if (!s.perEndpoint) metrics.startStreamSeries(labelsOf(c, s), s);
    current = { cfg: c, streams, stop: scheduleStreams(streams, c.intervalSeconds, check(c)) };
    syncHolds(c, streams);
  };
  metrics.useLabelNames(cfg.labelNames, cfg.infoLabelNames);
  schedule(cfg);

  const swap = async (configPath) => {
    let next;
    try {
      next = loadConfig(configPath);
    } catch (err) {
      logger.error({ err: err.message }, 'config reload rejected, still running the previous config');
      return false;
    }
    logWarnings(next);
    // A new or changed token source makes its first fetch before the new schedule starts.
    await auth.useTokenSource(next.auth);
    const old = current;
    old.stop();
    checker.clearCaches();
    // Another set of custom label names drops every per-stream series: the
    // holds and the endpoint series then start anew like new streams.
    const relabeled = metrics.useLabelNames(next.labelNames, next.infoLabelNames);
    if (relabeled) {
      for (const h of holds.values()) h.stop();
      holds.clear();
      endpoints.clear();
    }
    schedule(next);

    // A stream that keeps its labels but turns perEndpoint on or off loses the
    // series of the other kind; a removed one loses both. One whose
    // "infoLabels" changed loses its info series.
    const kept = new Map(current.streams.map((s) => [key(labelsOf(next, s)), s]));
    for (const s of old.streams) {
      const labels = labelsOf(old.cfg, s);
      const k = key(labels);
      const now = kept.get(k);
      if (!now) states.drop(k);
      if (relabeled) continue;
      if (!now) {
        await metrics.removeStream(labels);
      } else if (JSON.stringify(s.infoLabels) !== JSON.stringify(now.infoLabels)) {
        metrics.removeInfoSeries(labels);
      }
      if (now && !s.perEndpoint && now.perEndpoint) {
        await metrics.removeCheckSeries(labels);
      }
      if (s.perEndpoint && !(now && now.perEndpoint)) {
        for (const e of endpoints.get(k) || []) if (e) await metrics.removeCheckSeries({ ...labels, endpoint: e });
        endpoints.delete(k);
      }
    }
    if (old.cfg.addr !== next.addr || old.cfg.dc !== next.dc) metrics.lastRun.remove({ addr: old.cfg.addr, dc: old.cfg.dc });
    logger.info({ streams: current.streams.length, intervalSeconds: next.intervalSeconds }, 'config reloaded');
    return true;
  };

  let queue = Promise.resolve();
  return {
    // resolves to true if the new config was applied
    reload: (configPath) => (queue = queue.then(() => swap(configPath))),
    stop: () => {
      current.stop();
      for (const h of holds.values()) h.stop();
      holds.clear();
    },
  };
}

/**
 * Call onChange once the config file has changed and stayed unchanged for one
 * more poll. fs.watchFile polls stat(), which follows symlinks, so it keeps
 * working when an editor replaces the file by rename or Kubernetes swaps the
 * symlinks of a mounted ConfigMap, where fs.watch on the file goes deaf.
 *
 * @return {Function} stop()
 */
function watchConfig(file, onChange, intervalMs = 1000) {
  let debounce;
  const listener = () => {
    clearTimeout(debounce);
    debounce = setTimeout(onChange, intervalMs);
  };
  fs.watchFile(file, { interval: intervalMs }, listener);
  return () => {
    clearTimeout(debounce);
    fs.unwatchFile(file, listener);
  };
}

function main() {
  let cfg;
  try {
    cfg = loadConfig(CONFIG_PATH);
  } catch (err) {
    logger.error(err.message);
    process.exit(2); // config error: distinct exit code, fail fast
  }
  logWarnings(cfg);

  logger.info(
    {
      addr: cfg.addr, dc: cfg.dc, streams: cfg.streams.length,
      minFrames: cfg.minFrames, intervalSeconds: cfg.intervalSeconds,
    },
    'starting grpc-streams-checker',
  );
  const only = onlyFilter();

  if (process.argv.includes('--once')) {
    const streams = cfg.streams.filter((s) => !only || only.has(s.name));
    metrics.useLabelNames(cfg.labelNames, cfg.infoLabelNames);
    auth.useTokenSource(cfg.auth)
      .then(() => Promise.all(streams.map((s) => checkOnce(cfg, s))))
      .then((results) => {
        const failed = results.filter((r) => r.result !== 'ok').length;
        process.exit(failed === 0 ? 0 : 1); // non-zero exit → usable as a CI / cron gate
      })
      .catch((err) => { logger.error({ err: err.message }, 'run failed'); process.exit(1); });
    return;
  }

  const httpServer = http.createServer(async (req, res) => {
    const route = req.method === 'GET' || req.method === 'HEAD' ? req.url.split('?')[0] : '';
    if (route === '/') {
      // Landing page: the name and links (relative, so they work behind a path prefix).
      res.setHeader('Content-Type', 'text/html; charset=utf-8');
      res.end('<!DOCTYPE html><html><head><title>grpc-streams-checker</title></head><body>'
        + '<h1>grpc-streams-checker</h1><p><a href="metrics">Metrics</a></p><p><a href="healthz">Health</a></p>'
        + '</body></html>\n');
    } else if (route === '/healthz') {
      res.setHeader('Content-Type', 'text/html; charset=utf-8');
      res.end('ok');
    } else if (route === '/metrics') {
      try {
        const body = await metrics.register.metrics();
        res.setHeader('Content-Type', metrics.register.contentType);
        res.end(body);
      } catch (err) {
        logger.error({ err: err.message }, 'metrics collection failed');
        res.statusCode = 500;
        res.end();
      }
    } else {
      res.statusCode = 404;
      res.end('Not Found');
    }
  });
  httpServer.listen(cfg.port, () => logger.info({ port: cfg.port }, 'metrics server listening on /metrics'));

  // The first token (auth.tokenSource) is fetched before the first check; a
  // failed fetch is logged and retried, and the checks start anyway.
  let runner;
  const started = auth.useTokenSource(cfg.auth).then(() => { runner = runStreams(cfg, only); });
  const reload = (reason) => {
    logger.info({ reason, config: CONFIG_PATH }, 'reloading config');
    started.then(() => runner.reload(CONFIG_PATH));
  };
  process.on('SIGHUP', () => reload('SIGHUP'));
  const unwatch = watchConfig(CONFIG_PATH, () => reload('file changed'));

  // Graceful shutdown: Kubernetes sends SIGTERM on rollout/eviction; exit
  // promptly instead of hanging until the grace period kills us.
  // Scenario checks in progress end first and make their cleanups (each
  // within its cleanup.timeoutMs), so a restart leaves no object behind.
  const shutdown = (signal) => {
    logger.info({ signal }, 'shutting down');
    unwatch();
    if (runner) runner.stop();
    checker.endScenarios().then(() => {
      httpServer.close(() => process.exit(0));
      setTimeout(() => process.exit(0), 3000).unref(); // belt & braces
    });
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
}

if (require.main === module) main();

module.exports = {
  checkOnce, scheduleStreams, runStreams, watchConfig,
};
