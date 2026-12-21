/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * hold: one long-lived subscription next to the checks. The in-process server
 * plays the failures a short check cannot see: a stream that stalls after a
 * few frames, a proxy that cuts every stream at a fixed age, a server that
 * ends the stream. Backoff waits of 1 s and more run as 5 ms waits here; the
 * spy records what the hold asked for. Silence limits stay below 1 s, so they
 * run in real time.
 */
'use strict';

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const { setTimeout: sleep } = require('node:timers/promises');
const { startHold, BACKOFF_START_MS } = require('../src/hold');
const { checkStream } = require('../src/checker');
const metrics = require('../src/metrics');
const { LOADER_OPTS } = require('../src/reflection');

const PROTO = path.join(__dirname, '..', 'examples', 'price.proto');
const proto = grpc.loadPackageDefinition(protoLoader.loadSync(PROTO, LOADER_OPTS));

const CUT_MS = 600; // the "proxy" ends every CUT stream at this age
let server;
let addr;
const peers = [];
let open = 0; // server calls of symbol STOP not ended yet

function priceStream(call) {
  const { symbol } = call.request;
  if (symbol === 'PEER') peers.push(call.getPeer());
  if (symbol === 'STOP') open += 1;
  let n = 0;
  const timer = setInterval(() => {
    n += 1;
    if (symbol === 'STALL' && n > 5) return; // five frames, then open and silent
    if (symbol === 'END' && n > 3) { clearInterval(timer); call.end(); return; }
    // FLIP: frames 4 to 6 come without a symbol, the others are valid
    if (symbol === 'FLIP' && n >= 4 && n <= 6) call.write({ symbol: '', price: 1, ts: Date.now() });
    else if (symbol !== 'SILENT') call.write({ symbol, price: 1, ts: Date.now() });
  }, 20);
  const cut = symbol === 'CUT' && setTimeout(() => {
    clearInterval(timer);
    call.emit('error', { code: grpc.status.UNAVAILABLE, details: 'upstream reset' });
  }, CUT_MS);
  let ended = false;
  const done = () => {
    clearInterval(timer);
    clearTimeout(cut);
    if (!ended && symbol === 'STOP') open -= 1;
    ended = true;
  };
  call.on('cancelled', done);
  call.on('error', done);
  call.on('finish', done);
}

before(async () => {
  server = new grpc.Server();
  server.addService(proto.example.v1.PriceService.service, { PriceStream: priceStream });
  addr = await new Promise((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (err, port) => {
      if (err) reject(err); else resolve(`127.0.0.1:${port}`);
    });
  });
});

after(() => server.forceShutdown());

const streamDef = (symbol, maxSilenceSeconds, extra = {}) => ({
  name: 'held', proto: PROTO, package: 'example.v1', service: 'PriceService', method: 'PriceStream',
  request: { symbol }, hold: { maxSilenceSeconds }, ...extra,
});

/**
 * Hold `def` until `done(events)` is true (or 5 s pass), then stop it.
 * Returns the events and the backoff waits the hold asked for.
 */
async function hold(def, done, opts = {}) {
  const events = [];
  const waits = [];
  let check = () => {};
  const finished = new Promise((resolve) => { check = () => { if (done(events)) resolve(); }; });
  const timers = {
    setTimeout: (fn, ms) => {
      if (ms < BACKOFF_START_MS) return setTimeout(fn, ms);
      waits.push(ms);
      return setTimeout(fn, 5);
    },
    clearTimeout,
  };
  const stop = startHold(def, { addr, tls: false, timeoutMs: 1000, ...opts }, (ev) => { events.push(ev); check(); }, timers);
  await Promise.race([finished, sleep(5000, null, { ref: false })]);
  stop();
  return { events, waits };
}
const ofType = (events, type) => events.filter((e) => e.type === type);
const resetsOf = (n) => (events) => ofType(events, 'reset').length >= n;

test('a stream that stalls after five frames: silence resets, reopened at once, the check stays ok', async () => {
  const checks = [];
  let holding = true;
  const checking = (async () => {
    while (holding) {
      checks.push((await checkStream(streamDef('STALL', 0.3), { addr, tls: false, timeoutMs: 1000, minFrames: 3 })).result);
    }
  })();
  const { events, waits } = await hold(streamDef('STALL', 0.3), resetsOf(3));
  holding = false;
  await checking;

  const resets = ofType(events, 'reset');
  assert.equal(resets.length, 3);
  for (const r of resets) {
    assert.equal(r.reason, 'silence');
    assert.equal(r.code, null);
    assert.equal(r.error, 'no frame for 0.3s');
    assert.equal(r.frames, 5);
    assert.ok(r.ageSeconds >= 0.3 && r.ageSeconds < 3, `ageSeconds=${r.ageSeconds}`);
  }
  assert.equal(ofType(events, 'retry').length, 0, 'every attempt delivered');
  assert.ok(ofType(events, 'delivering').length >= 3);
  assert.ok(ofType(events, 'frame').length >= 15);
  assert.deepEqual(waits, [1000, 1000, 1000], 'a frame brings the backoff back to 1 s');
  assert.ok(checks.length >= 2);
  assert.deepEqual([...new Set(checks)], ['ok']);
});

test('a proxy that cuts every stream at a fixed age: error resets, all in one histogram bucket', async () => {
  const { events } = await hold(streamDef('CUT', 0.9), resetsOf(2));
  const resets = ofType(events, 'reset');
  assert.equal(resets.length, 2);
  const labels = { stream: 'cut', method: 'PriceStream', addr: 'x:1', dc: 'hold-test' };
  metrics.startHoldSeries(labels);
  for (const r of resets) {
    assert.deepEqual([r.reason, r.code, r.error], ['error', 'UNAVAILABLE', 'upstream reset']);
    assert.ok(r.frames > 5, `frames=${r.frames}`);
    metrics.recordHoldReset(labels, r.reason, r.ageSeconds);
  }
  const values = (await metrics.holdDurationSeconds.get()).values.filter((v) => v.labels.dc === 'hold-test');
  const bucket = (le) => values.find((v) => v.metricName.endsWith('_bucket') && v.labels.le === le).value;
  assert.equal(bucket(0.5), 0, `ages: ${resets.map((r) => r.ageSeconds)}`);
  assert.equal(bucket(1), 2, `ages: ${resets.map((r) => r.ageSeconds)}`);
  const counts = (await metrics.holdResetsTotal.get()).values.filter((v) => v.labels.dc === 'hold-test');
  assert.deepEqual(Object.fromEntries(counts.map((v) => [v.labels.reason, v.value])), { silence: 0, ended: 0, error: 2 });
  metrics.removeHoldSeries(labels);
});

test('a server that ends the stream with OK: ended', async () => {
  const { events } = await hold(streamDef('END', 0.9), resetsOf(1));
  const [r] = ofType(events, 'reset');
  assert.deepEqual([r.reason, r.code, r.error, r.frames], ['ended', 'OK', null, 3]);
});

test('with expect, every held frame is validated; invalid frames neither end nor reset the stream', async () => {
  const expect = { fields: ['symbol'], range: { price: { min: 0 } }, changes: ['ts'] };
  const { events } = await hold(streamDef('FLIP', 0.9, { expect }), (ev) => ofType(ev, 'frame').length >= 10);
  const frames = ofType(events, 'frame');
  assert.deepEqual(frames.slice(0, 8).map((f) => f.rule), [
    null, null, null, 'missing_field', 'missing_field', 'missing_field', null, null,
  ]);
  assert.equal(frames[3].error, 'field "symbol" is missing or empty');
  assert.equal(frames[0].error, null);
  assert.equal(ofType(events, 'reset').length + ofType(events, 'retry').length, 0);
  assert.equal(ofType(events, 'delivering').length, 1);
});

test('without expect, held frames carry no rule', async () => {
  const { events } = await hold(streamDef('FLIP', 0.9), (ev) => ofType(ev, 'frame').length >= 8);
  assert.deepEqual([...new Set(ofType(events, 'frame').map((f) => `${f.rule} ${f.error}`))], ['null null']);
});

test('a target that is down: no reset, the backoff doubles up to 30 s', async () => {
  const { events, waits } = await hold(streamDef('X', 0.9), (ev) => ofType(ev, 'retry').length >= 7, { addr: '127.0.0.1:1' });
  assert.equal(ofType(events, 'reset').length, 0);
  const retries = ofType(events, 'retry');
  assert.deepEqual(retries.map((r) => r.failures), [1, 2, 3, 4, 5, 6, 7]);
  assert.deepEqual(retries.map((r) => r.delayMs), [1000, 2000, 4000, 8000, 16000, 30000, 30000]);
  assert.deepEqual(waits.slice(0, 7), [1000, 2000, 4000, 8000, 16000, 30000, 30000]);
  assert.equal(retries[0].code, 'UNAVAILABLE');
});

test('a stream that never sends a frame: no reset, retried with backoff', async () => {
  const { events, waits } = await hold(streamDef('SILENT', 0.1), (ev) => ofType(ev, 'retry').length >= 3);
  assert.equal(ofType(events, 'reset').length, 0);
  assert.deepEqual(ofType(events, 'retry').map((r) => [r.error, r.delayMs]), [
    ['no frame for 0.1s', 1000], ['no frame for 0.1s', 2000], ['no frame for 0.1s', 4000],
  ]);
  assert.deepEqual(waits.slice(0, 3), [1000, 2000, 4000]);
});

test('a healthy stream: no reset, frames keep coming with later timestamps', async () => {
  const { events } = await hold(streamDef('HEALTHY', 0.9), (ev) => ofType(ev, 'frame').length >= 20);
  assert.equal(ofType(events, 'reset').length + ofType(events, 'retry').length, 0);
  assert.equal(ofType(events, 'delivering').length, 1);
  const times = ofType(events, 'frame').map((e) => e.time);
  assert.ok(times.every((t, i) => i === 0 || t >= times[i - 1]));
  assert.ok(times.at(-1) > times[0]);
});

test('the held stream has its own connection, apart from the checks of the same target', async () => {
  peers.length = 0;
  const stop = startHold(streamDef('PEER', 0.9), { addr, tls: false, timeoutMs: 1000 }, () => {});
  await sleep(100);
  const opts = { addr, tls: false, timeoutMs: 1000, minFrames: 2 };
  assert.equal((await checkStream(streamDef('PEER', 0.9), opts)).result, 'ok');
  assert.equal((await checkStream(streamDef('PEER', 0.9), opts)).result, 'ok');
  stop();
  assert.equal(peers.length, 3);
  const [held, check1, check2] = peers;
  assert.notEqual(held, check1, `peers: ${peers.join(' ')}`);
  assert.notEqual(held, check2, `peers: ${peers.join(' ')}`);
});

test('stop() cancels the held stream and counts no reset', async () => {
  const events = [];
  const stop = startHold(streamDef('STOP', 0.3), { addr, tls: false, timeoutMs: 1000 }, (ev) => events.push(ev));
  while (!events.length) await sleep(10);
  stop();
  assert.equal(open, 1);
  await sleep(400); // longer than the silence limit
  assert.equal(open, 0, 'the server saw the cancel');
  assert.deepEqual(events.filter((e) => e.type !== 'frame' && e.type !== 'delivering'), []);
});

test('a method that is not server-streaming is reported once and not held', async () => {
  for (const method of ['WatchPrices', 'RecordTicks', 'GetPrice', 'NoSuchMethod']) {
    const { events } = await hold(streamDef('X', 0.9, { method }), (ev) => ev.length >= 1);
    await sleep(50);
    assert.equal(events.length, 1, method);
    assert.equal(events[0].type, 'unsupported');
    assert.match(events[0].error, /hold needs a server-streaming method/);
    if (method === 'GetPrice') assert.match(events[0].error, /is unary/);
  }
});
