/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * Result sinks: the per-check log record and the webhook on a state change.
 */
'use strict';

process.env.LOG_LEVEL = 'silent';

const { test, mock } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const http = require('node:http');
const os = require('node:os');
const path = require('node:path');
const { setTimeout: sleep } = require('node:timers/promises');
const checker = require('../src/checker');
const logger = require('../src/logger');
const { loadConfig } = require('../src/config');
const { runStreams } = require('../src/index');
const { stateTracker, notify } = require('../src/webhook');

const PROTO = path.join(__dirname, '..', 'examples', 'price.proto');
const stream = (name) => ({ name, proto: PROTO, package: 'example.v1', service: 'PriceService', method: 'PriceStream' });

const OK = { result: 'ok', frames: 3, firstFrameMs: 100, maxGapMs: 10, dataAgeSeconds: null, code: null, failedRule: null, error: null };
const DOWN = { result: 'error', frames: 0, firstFrameMs: 0, maxGapMs: 0, dataAgeSeconds: null, code: 'UNAVAILABLE', failedRule: null, error: 'connect failed' };

function tmpConfig(obj) {
  const p = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-hook-')), 'streams.json');
  fs.writeFileSync(p, JSON.stringify(obj));
  return p;
}

// Local receiver: records every request; `status` is what it answers.
async function receiver(t, status = 204) {
  const got = [];
  const server = http.createServer((req, res) => {
    let body = '';
    req.on('data', (c) => { body += c; });
    req.on('end', () => {
      got.push({ headers: req.headers, body: JSON.parse(body) });
      res.statusCode = status;
      res.end();
    });
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  return { got, url: `http://127.0.0.1:${server.address().port}/hook?token=secret` };
}

async function waitFor(fn) {
  for (let i = 0; i < 200 && !fn(); i++) await sleep(10);
}

test('state tracker: first ok is silent, first failure and every change notify', () => {
  const s = stateTracker();
  assert.equal(s.update('a', 'ok'), null);
  assert.equal(s.update('a', 'ok'), null);
  assert.deepEqual(s.update('a', 'timeout'), { previousState: 'ok', state: 'failing' });
  assert.equal(s.update('a', 'stale'), null); // still failing
  assert.deepEqual(s.update('a', 'ok'), { previousState: 'failing', state: 'ok' });
  assert.deepEqual(s.update('b', 'error'), { previousState: null, state: 'failing' });
  s.drop('b');
  assert.deepEqual(s.update('b', 'error'), { previousState: null, state: 'failing' });
});

test('notify posts JSON with the configured headers', async (t) => {
  const { got, url } = await receiver(t);
  assert.equal(await notify({ url, headers: { authorization: 'Bearer x' } }, { stream: 'a', state: 'failing' }), true);
  assert.equal(got[0].headers['content-type'], 'application/json');
  assert.equal(got[0].headers.authorization, 'Bearer x');
  assert.deepEqual(got[0].body, { stream: 'a', state: 'failing' });
});

test('notify never rejects: a non-2xx answer or a dead receiver is logged with the host only', async (t) => {
  const warn = mock.method(logger, 'warn', () => {});
  t.after(() => mock.restoreAll());
  const { url } = await receiver(t, 500);
  assert.equal(await notify({ url }, { stream: 'a' }), false);
  assert.equal(await notify({ url: 'http://127.0.0.1:1/hook?token=secret' }, { stream: 'a' }), false);
  assert.equal(warn.mock.callCount(), 2);
  for (const call of warn.mock.calls) {
    assert.ok(!JSON.stringify(call.arguments).includes('secret'));
    assert.match(call.arguments[0].host, /^127\.0\.0\.1:\d+$/);
  }
});

function run(t, file, results) {
  mock.timers.enable({ apis: ['setInterval'] });
  const seq = { ...results };
  mock.method(checker, 'checkStream', async (s) => seq[s.name].shift() || OK);
  const runner = runStreams(loadConfig(file), null);
  t.after(() => { runner.stop(); mock.restoreAll(); mock.timers.reset(); });
  return runner;
}

async function tick() {
  mock.timers.tick(30000);
  await sleep(20);
}

test('daemon: state changes reach the webhook, a failing receiver does not stop the checks', async (t) => {
  const { got, url } = await receiver(t);
  const file = tmpConfig({ addr: 'x:1', dc: 'hook', webhook: { url }, streams: [stream('a'), stream('b')] });
  run(t, file, { a: [OK, DOWN, DOWN, OK], b: [DOWN] });
  await waitFor(() => got.length === 1);
  assert.deepEqual(got.map((g) => [g.body.stream, g.body.previousState, g.body.state]), [['b', null, 'failing']]);
  const first = got[0].body;
  assert.equal(first.method, 'PriceStream');
  assert.equal(first.addr, 'x:1');
  assert.equal(first.dc, 'hook');
  assert.equal(first.result, 'error');
  assert.equal(first.code, 'UNAVAILABLE');
  assert.ok(!Number.isNaN(Date.parse(first.time)));

  await tick(); // a fails, b recovers
  await tick(); // a still failing: nothing
  await tick(); // a recovers
  await waitFor(() => got.length === 4);
  await sleep(30);
  // two notifications of one tick may arrive in either order
  assert.deepEqual(got.map((g) => `${g.body.stream}:${g.body.previousState}>${g.body.state}`).sort(), [
    'a:failing>ok', 'a:ok>failing', 'b:failing>ok', 'b:null>failing',
  ]);
});

test('daemon: a receiver answering 500 does not affect the checks', async (t) => {
  mock.method(logger, 'warn', () => {});
  const { got, url } = await receiver(t, 500);
  const file = tmpConfig({ addr: 'x:1', dc: 'hook500', webhook: { url }, streams: [stream('a')] });
  run(t, file, { a: [DOWN, OK, DOWN] });
  await waitFor(() => got.length === 1);
  await tick();
  await tick();
  await waitFor(() => got.length === 3);
  assert.equal(checker.checkStream.mock.callCount(), 3);
  assert.deepEqual(got.map((g) => g.body.state), ['failing', 'ok', 'failing']);
});

test('reload: a kept stream keeps its state, a removed one forgets it, new webhook settings apply', async (t) => {
  const first = await receiver(t);
  const second = await receiver(t);
  const file = tmpConfig({ addr: 'x:1', dc: 'hookreload', webhook: { url: first.url }, streams: [stream('a'), stream('b')] });
  const runner = run(t, file, { a: [DOWN, DOWN, DOWN], b: [DOWN, DOWN] });
  await waitFor(() => first.got.length === 2);

  fs.writeFileSync(file, JSON.stringify({ addr: 'x:1', dc: 'hookreload', webhook: { url: second.url }, streams: [stream('a')] }));
  assert.equal(await runner.reload(file), true);
  await sleep(30); // a: failing again, no change
  fs.writeFileSync(file, JSON.stringify({ addr: 'x:1', dc: 'hookreload', webhook: { url: second.url }, streams: [stream('a'), stream('b')] }));
  assert.equal(await runner.reload(file), true);
  await waitFor(() => second.got.length === 1);
  await sleep(30);
  assert.deepEqual(second.got.map((g) => [g.body.stream, g.body.previousState]), [['b', null]]);
  assert.equal(first.got.length, 2);
});

test('every check logs one record with a fixed set of fields', async (t) => {
  const lines = [];
  mock.method(logger, 'info', (obj) => { if (obj && obj.result) lines.push(obj); });
  mock.method(logger, 'warn', (obj) => { if (obj && obj.result) lines.push(obj); });
  const file = tmpConfig({ addr: 'x:1', dc: 'hooklog', streams: [stream('a'), stream('b'), stream('c'), stream('d')] });
  const GAP = { ...OK, result: 'frame_gap', maxGapMs: 2500, error: '2500ms between frames 2 and 3, limit 1000ms' };
  const PROBES = { ...DOWN, result: 'timeout', code: null, framesReceived: 6, probes: 3, probesOk: 2 };
  run(t, file, { a: [OK], b: [DOWN], c: [GAP], d: [PROBES] });
  await waitFor(() => lines.length === 4);
  const fields = [
    'stream', 'method', 'addr', 'dc', 'result', 'code', 'frames', 'firstFrameMs', 'maxGapMs', 'dataAgeSeconds', 'durationMs',
    'failedRule', 'error', 'probes', 'probesOk',
  ];
  for (const line of lines) {
    assert.deepEqual(Object.keys(line).sort(), [...fields].sort());
    assert.ok(Number.isInteger(line.durationMs) && line.durationMs >= 0);
  }
  const b = lines.find((l) => l.stream === 'b');
  assert.equal(b.code, 'UNAVAILABLE');
  assert.equal(lines.find((l) => l.stream === 'a').dataAgeSeconds, null);
  const c = lines.find((l) => l.stream === 'c');
  assert.deepEqual([c.result, c.maxGapMs], ['frame_gap', 2500]);
  assert.deepEqual([c.probes, c.probesOk], [null, null]);
  const d = lines.find((l) => l.stream === 'd');
  assert.deepEqual([d.result, d.probes, d.probesOk], ['timeout', 3, 2]);
});

test('config: webhook url and headers are validated and expand env vars, problems hide the values', () => {
  const base = { addr: 'x:1', streams: [stream('s1')] };
  const env = { HOOK: 'https://hooks.example.com/T0/secret', HOOK_TOKEN: 'secret' };
  const cfg = loadConfig(tmpConfig({ ...base, webhook: { url: '${HOOK}', headers: { authorization: 'Bearer ${HOOK_TOKEN}' } } }), env);
  assert.equal(cfg.webhook.url, 'https://hooks.example.com/T0/secret');
  assert.equal(cfg.webhook.headers.authorization, 'Bearer secret');

  const bad = [
    [{ webhook: 'https://x' }, /"webhook" must be an object/],
    [{ webhook: {} }, /webhook\.url must be an http or https URL/],
    [{ webhook: { url: 'ftp://secret.example.com/x' } }, /webhook\.url must be an http or https URL/],
    [{ webhook: { url: 'not a url secret' } }, /webhook\.url must be an http or https URL/],
    [{ webhook: { url: 'https://x', headers: { a: 1 } } }, /webhook\.headers must be an object/],
    [{ webhook: { url: 'https://x', headers: { 'bad name': 'secret' } } }, /webhook\.headers has an invalid header name/],
  ];
  for (const [extra, re] of bad) {
    assert.throws(() => loadConfig(tmpConfig({ ...base, ...extra }), {}), (err) => re.test(err.message) && !err.message.includes('secret'));
  }
});
