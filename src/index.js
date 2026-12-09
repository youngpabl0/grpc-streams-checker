#!/usr/bin/env node
/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const http = require('node:http');

const logger = require('./logger');
const metrics = require('./metrics');
const { loadConfig } = require('./config');
const { checkStream } = require('./checker');

const CONFIG_PATH = process.env.CONFIG || 'streams.json';

// `--only=a,b` restricts the run to named streams (handy for debugging one flaky stream).
function onlyFilter() {
  const arg = process.argv.find((a) => a.startsWith('--only='));
  if (!arg) return null;
  return new Set(arg.slice('--only='.length).split(',').map((s) => s.trim()).filter(Boolean));
}

// One check of one stream: record its metrics and log the outcome.
async function checkOnce(cfg, s) {
  const labels = { stream: s.name, method: s.method, addr: s.addr || cfg.addr, dc: cfg.dc };
  const out = await checkStream(s, {
    addr: cfg.addr,
    tls: cfg.tls,
    timeoutMs: s.timeoutMs || cfg.firstFrameTimeoutMs,
    minFrames: cfg.minFrames,
    auth: cfg.auth,
    includeDirs: cfg.protoIncludeDirs,
  });

  metrics.recordCheck(labels, out);

  const line = {
    stream: s.name,
    result: out.result,
    frames: out.frames,
    firstFrameMs: Math.round(out.firstFrameMs),
    maxGapMs: Math.round(out.maxGapMs),
    dataAgeSeconds: out.dataAgeSeconds != null ? Math.round(out.dataAgeSeconds * 10) / 10 : undefined,
    code: out.code,
    error: out.error,
  };
  if (out.result === 'ok') logger.info(line, 'stream ok');
  else logger.warn(line, 'stream check failed');

  metrics.lastRun.set({ addr: cfg.addr, dc: cfg.dc }, Math.floor(Date.now() / 1000));
  return out;
}

/**
 * Check every stream now and then on its own timer: the stream's
 * `intervalSeconds`, else `defaultSeconds`. A slow backend must not stack
 * checks on top of each other: if a stream's previous check is still going
 * when its timer fires, that stream skips the tick; other streams go on.
 *
 * @return {Array} the timers, for clearInterval on shutdown
 */
function scheduleStreams(streams, defaultSeconds, check) {
  return streams.map((s) => {
    let inFlight = false;
    const tick = async () => {
      if (inFlight) {
        logger.warn({ stream: s.name }, 'previous check of this stream still in flight, skipping this tick (interval < check time?)');
        return;
      }
      inFlight = true;
      try {
        await check(s);
      } catch (err) {
        logger.error({ stream: s.name, err: err.message }, 'check failed to run');
      } finally {
        inFlight = false;
      }
    };
    tick();
    return setInterval(tick, (s.intervalSeconds || defaultSeconds) * 1000);
  });
}

function main() {
  let cfg;
  try {
    cfg = loadConfig(CONFIG_PATH);
  } catch (err) {
    logger.error(err.message);
    process.exit(2); // config error: distinct exit code, fail fast
  }

  logger.info(
    {
      addr: cfg.addr, dc: cfg.dc, streams: cfg.streams.length,
      minFrames: cfg.minFrames, intervalSeconds: cfg.intervalSeconds,
    },
    'starting grpc-streams-checker',
  );
  const only = onlyFilter();
  const streams = cfg.streams.filter((s) => !only || only.has(s.name));

  if (process.argv.includes('--once')) {
    Promise.all(streams.map((s) => checkOnce(cfg, s)))
      .then((results) => {
        const failed = results.filter((r) => r.result !== 'ok').length;
        process.exit(failed === 0 ? 0 : 1); // non-zero exit → usable as a CI / cron gate
      })
      .catch((err) => { logger.error({ err: err.message }, 'run failed'); process.exit(1); });
    return;
  }

  const httpServer = http.createServer(async (req, res) => {
    const route = req.method === 'GET' || req.method === 'HEAD' ? req.url.split('?')[0] : '';
    if (route === '/healthz') {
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

  const timers = scheduleStreams(streams, cfg.intervalSeconds, (s) => checkOnce(cfg, s));

  // Graceful shutdown: Kubernetes sends SIGTERM on rollout/eviction; exit
  // promptly instead of hanging until the grace period kills us.
  const shutdown = (signal) => {
    logger.info({ signal }, 'shutting down');
    timers.forEach(clearInterval);
    httpServer.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 3000).unref(); // belt & braces
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
}

if (require.main === module) main();

module.exports = { scheduleStreams };
