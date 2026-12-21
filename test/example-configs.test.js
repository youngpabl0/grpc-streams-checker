/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * The configs shipped in the repo must load as they are. The README quick start
 * copies streams.example.json and runs --once against examples/demo-server.js;
 * these tests run that same path so a broken example cannot ship again.
 */
'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { loadConfig } = require('../src/config');
const { checkStream } = require('../src/checker');
const { startHold } = require('../src/hold');

const ROOT = path.join(__dirname, '..');
const EXAMPLE = path.join(ROOT, 'streams.example.json');
const COMPOSE_DEMO = path.join(ROOT, 'deploy', 'docker-compose', 'streams.demo.json');
const COMPOSE_AUTH_DEMO = path.join(ROOT, 'deploy', 'docker-compose', 'streams.auth.demo.json');
const DEMO_AWS_ENV = { AWS_ACCESS_KEY_ID: 'AKIDDEMOEXAMPLE', AWS_SECRET_ACCESS_KEY: 'demo/secret/access/key/EXAMPLE' };

// Relative paths in the configs (proto files, include dirs) resolve from the
// working directory, which is the repo root in the quick start and in the image.
process.chdir(ROOT);

test('streams.example.json loads and validates, with no config warning', () => {
  const cfg = loadConfig(EXAMPLE, {});
  assert.ok(cfg.streams.length > 0);
  assert.deepEqual(cfg.warnings, []);
  for (const s of cfg.streams) assert.ok(s.proto, `stream "${s.name}" has a proto`);
});

test('deploy/docker-compose/streams.demo.json loads and validates, with no config warning', () => {
  const cfg = loadConfig(COMPOSE_DEMO, {});
  assert.ok(cfg.streams.length > 0);
  assert.deepEqual(cfg.warnings, []);
  const quiet = cfg.streams.find((s) => s.name === 'quiet_quotes');
  assert.deepEqual([quiet.maxGapMs, quiet.maxFirstFrameMs, quiet.timeoutMs], [3000, 5000, 18000]);
  const pool = cfg.streams.find((s) => s.name === 'pool_quotes');
  assert.deepEqual([pool.addr, pool.perEndpoint], ['demo-pool:50051', true]);
});

function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address();
      srv.close(() => resolve(port));
    });
  });
}

function startDemoServer(port, ...flags) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['examples/demo-server.js', `--port=${port}`, ...flags], {
      cwd: ROOT, stdio: ['ignore', 'pipe', 'pipe'],
    });
    let out = '';
    const timer = setTimeout(() => {
      child.kill();
      reject(new Error(`demo server did not start: ${out}`));
    }, 10000);
    child.stdout.on('data', (chunk) => {
      out += chunk;
      if (out.includes('demo PriceService on')) {
        clearTimeout(timer);
        resolve(child);
      }
    });
    child.on('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`demo server exited with ${code}: ${out}`));
    });
  });
}

test('README quick start: --once with streams.example.json exits 0 against the demo server', async () => {
  const port = await freePort();
  const demo = await startDemoServer(port);
  try {
    const { code, output } = await new Promise((resolve) => {
      const child = spawn(process.execPath, ['src/index.js', '--once'], {
        cwd: ROOT,
        env: { ...process.env, CONFIG: EXAMPLE, ADDR: `localhost:${port}` },
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      let output = '';
      child.stdout.on('data', (c) => { output += c; });
      child.stderr.on('data', (c) => { output += c; });
      child.on('exit', (exitCode) => resolve({ code: exitCode, output }));
    });
    assert.equal(code, 0, `checker exited with ${code}:\n${output}`);
  } finally {
    demo.kill();
  }
});

test('demo server --stall: a check passes, a held stream resets with reason silence', async () => {
  const port = await freePort();
  const demo = await startDemoServer(port, '--stall=1');
  const stream = {
    name: 'stall', proto: 'examples/price.proto', package: 'example.v1', service: 'PriceService', method: 'PriceStream',
    request: { symbol: 'BTCUSD' }, hold: { maxSilenceSeconds: 0.5 },
  };
  const opts = { addr: `127.0.0.1:${port}`, tls: false, timeoutMs: 5000, minFrames: 3 };
  try {
    const reset = new Promise((resolve) => {
      const stop = startHold(stream, opts, (ev) => { if (ev.type === 'reset') { stop(); resolve(ev); } });
    });
    assert.equal((await checkStream(stream, opts)).result, 'ok');
    const ev = await reset;
    assert.equal(ev.reason, 'silence');
    assert.ok(ev.frames >= 3 && ev.frames <= 6, `frames=${ev.frames}`);
    assert.ok(ev.ageSeconds >= 1.4 && ev.ageSeconds < 5, `ageSeconds=${ev.ageSeconds}`);
  } finally {
    demo.kill();
  }
});

test('demo server --drop-alerts: lost_alerts of the compose demo ends with timeout, its cleanup deletes the alert', async () => {
  const port = await freePort();
  const demo = await startDemoServer(port, '--drop-alerts');
  let log = '';
  demo.stdout.on('data', (c) => { log += c; });
  const cfg = loadConfig(COMPOSE_DEMO, {});
  const lost = cfg.streams.find((s) => s.name === 'lost_alerts');
  const healthy = cfg.streams.find((s) => s.name === 'alert_scenario');
  const opts = { addr: `127.0.0.1:${port}`, tls: false, timeoutMs: 2500, minFrames: cfg.minFrames };
  try {
    const out = await checkStream({ ...lost, addr: undefined }, opts);
    assert.equal(out.result, 'timeout');
    assert.match(out.error, /^no frame matching the trigger within 2500ms: none of the [1-3] frames after the trigger matched/);
    assert.deepEqual(out.cleanups, [{ result: 'ok', code: null, error: null }]);
    const missed = await checkStream({ ...healthy, addr: undefined }, opts);
    assert.equal(missed.result, 'slow_first_frame', 'no event: no matching frame within its 1 s limit');
    // The server logs before it answers; the pipe may deliver the line a moment later.
    for (let i = 0; i < 40 && !log.includes('alert-2 deleted'); i += 1) await new Promise((r) => { setTimeout(r, 50); });
    assert.match(log, /alert alert-1 deleted, 0 held/);
    assert.match(log, /alert alert-2 deleted, 0 held/);
  } finally {
    demo.kill();
  }
});

test('demo server: CreateAlert takes expires_at from ${NOW_SECONDS+180} and refuses a missing or past time', async () => {
  const port = await freePort();
  const demo = await startDemoServer(port);
  let log = '';
  demo.stdout.on('data', (c) => { log += c; });
  const cfg = loadConfig(COMPOSE_DEMO, {});
  const healthy = cfg.streams.find((s) => s.name === 'alert_scenario');
  const opts = { addr: `127.0.0.1:${port}`, tls: false, timeoutMs: 2500, minFrames: cfg.minFrames };
  const withExpiry = (expiresAt) => {
    const request = { ...healthy.trigger.request, expires_at: expiresAt };
    if (expiresAt === undefined) delete request.expires_at;
    return { ...healthy, addr: undefined, trigger: { ...healthy.trigger, request } };
  };
  try {
    const ok = await checkStream({ ...healthy, addr: undefined }, opts);
    assert.equal(ok.result, 'ok', ok.error);
    for (let i = 0; i < 40 && !log.includes('alert-1 deleted'); i += 1) await new Promise((r) => { setTimeout(r, 50); });
    const [, expiresAt, inSeconds] = log.match(/alert alert-1 created, 1 held, expires_at (\d+) \(in (\d+) s\)/);
    assert.ok(Math.abs(Number(expiresAt) - (Date.now() / 1000 + 180)) < 5, `expires_at ${expiresAt}`);
    assert.ok(Number(inSeconds) >= 178 && Number(inSeconds) <= 181, `in ${inSeconds} s`);
    for (const value of [undefined, '${NOW_SECONDS-10}']) {
      const out = await checkStream(withExpiry(value), opts);
      assert.equal(out.result, 'error', String(value));
      assert.equal(out.code, 'INVALID_ARGUMENT');
      assert.match(out.error, /^trigger PriceService\/CreateAlert failed: 3 INVALID_ARGUMENT: demo server: expires_at -?\d+ is missing or not in the future \(now \d+\)$/);
    }
  } finally {
    demo.kill();
  }
});

test('daemon on SIGTERM ends a scenario check in progress and cleans up before it exits', async () => {
  const fs = require('node:fs');
  const os = require('node:os');
  const port = await freePort();
  const demo = await startDemoServer(port, '--drop-alerts');
  let log = '';
  demo.stdout.on('data', (c) => { log += c; });
  const cfg = JSON.parse(fs.readFileSync(COMPOSE_DEMO, 'utf8'));
  cfg.streams = cfg.streams.filter((s) => s.name === 'lost_alerts').map((s) => ({ ...s, addr: `127.0.0.1:${port}`, timeoutMs: 30000, intervalSeconds: 60 }));
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-scenario-')), 'streams.json');
  fs.writeFileSync(file, JSON.stringify(cfg));
  const child = spawn(process.execPath, ['src/index.js'], {
    cwd: ROOT, env: { ...process.env, CONFIG: file, PORT: String(await freePort()) }, stdio: ['ignore', 'pipe', 'pipe'],
  });
  const exited = new Promise((resolve) => child.on('exit', resolve));
  try {
    for (let i = 0; i < 100 && !log.includes('alert alert-1 created'); i += 1) await new Promise((r) => { setTimeout(r, 50); });
    assert.match(log, /alert alert-1 created, 1 held/);
    child.kill('SIGTERM');
    assert.equal(await exited, 0);
    for (let i = 0; i < 40 && !log.includes('alert-1 deleted'); i += 1) await new Promise((r) => { setTimeout(r, 50); });
    assert.match(log, /alert alert-1 deleted, 0 held/);
  } finally {
    child.kill('SIGKILL');
    demo.kill();
  }
});

test('daemon serves /, /healthz and /metrics, 404 elsewhere, and exits on SIGTERM', async () => {
  const port = await freePort();
  const child = spawn(process.execPath, ['src/index.js'], {
    cwd: ROOT,
    // Nothing listens on port 1: checks fail, the HTTP server must still serve.
    env: { ...process.env, CONFIG: EXAMPLE, ADDR: '127.0.0.1:1', PORT: String(port) },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const exited = new Promise((resolve) => child.on('exit', resolve));
  try {
    await new Promise((resolve, reject) => {
      let out = '';
      const timer = setTimeout(() => reject(new Error(`daemon did not listen: ${out}`)), 10000);
      child.stdout.on('data', (c) => {
        out += c;
        if (out.includes('metrics server listening')) { clearTimeout(timer); resolve(); }
      });
    });
    const base = `http://127.0.0.1:${port}`;

    const landing = await fetch(`${base}/`);
    assert.equal(landing.status, 200);
    assert.match(landing.headers.get('content-type'), /^text\/html/);
    const page = await landing.text();
    assert.match(page, /<h1>grpc-streams-checker<\/h1>/);
    assert.match(page, /<a href="metrics">/);
    assert.equal((await fetch(`${base}/?x=1`)).status, 200);

    const health = await fetch(`${base}/healthz`);
    assert.equal(health.status, 200);
    assert.equal(await health.text(), 'ok');

    const m = await fetch(`${base}/metrics?x=1`);
    assert.equal(m.status, 200);
    assert.match(m.headers.get('content-type'), /^text\/plain; version=0\.0\.4/);
    assert.match(await m.text(), /^# HELP grpc_stream_up /m);

    assert.equal((await fetch(`${base}/nope`)).status, 404);
    assert.equal((await fetch(`${base}/metrics`, { method: 'POST' })).status, 404);
  } finally {
    child.kill('SIGTERM');
  }
  assert.equal(await exited, 0);
});

test('demo --require-token with streams.auth.demo.json: --once exits 0 with the signed token, the stream is refused without it', async () => {
  const fs = require('node:fs');
  const os = require('node:os');
  const { startTokenServer } = require('../examples/demo-token-server');
  assert.deepEqual(loadConfig(COMPOSE_AUTH_DEMO, DEMO_AWS_ENV).warnings, []);
  assert.throws(() => loadConfig(COMPOSE_AUTH_DEMO, {}), /awsSigV4.accessKeyId must be a non-empty string/);

  const port = await freePort();
  const demo = await startDemoServer(port, '--require-token=accesstoken');
  const tokens = await startTokenServer({ ttlSeconds: 60 });
  // the compose config, pointed at the local servers
  const cfg = JSON.parse(fs.readFileSync(COMPOSE_AUTH_DEMO, 'utf8'));
  cfg.auth.tokenSource.url = `http://127.0.0.1:${tokens.address().port}/token-sigv4`;
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-auth-demo-')), 'streams.json');
  fs.writeFileSync(file, JSON.stringify(cfg));
  const once = (env) => new Promise((resolve) => {
    const child = spawn(process.execPath, ['src/index.js', '--once'], {
      cwd: ROOT, env: { ...process.env, CONFIG: file, ADDR: `127.0.0.1:${port}`, ...env }, stdio: ['ignore', 'pipe', 'pipe'],
    });
    let output = '';
    child.stdout.on('data', (c) => { output += c; });
    child.stderr.on('data', (c) => { output += c; });
    child.on('exit', (code) => resolve({ code, output }));
  });
  try {
    const ok = await once(DEMO_AWS_ENV);
    assert.equal(ok.code, 0, ok.output);
    const wrongKey = await once({ ...DEMO_AWS_ENV, AWS_SECRET_ACCESS_KEY: 'wrong' });
    assert.equal(wrongKey.code, 1);
    assert.match(wrongKey.output, /"error":"auth: no token yet: token endpoint 127\.0\.0\.1:\d+ answered HTTP 403"/);
    const refused = await checkStream(cfg.streams[0], { addr: `127.0.0.1:${port}`, tls: false, timeoutMs: 3000, minFrames: 1 });
    assert.equal(refused.code, 'UNAUTHENTICATED');
  } finally {
    demo.kill();
    tokens.close();
  }
});
