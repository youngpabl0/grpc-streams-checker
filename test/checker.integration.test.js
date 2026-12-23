/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * Integration tests: spin up a real in-process gRPC server (the same proto the
 * demo uses) and run checkStream against it, covering every result the checker
 * can produce: ok, timeout, insufficient_frames, slow_first_frame, frame_gap,
 * validation_failed, stale, error,
 * for server-streaming, bidirectional, client-streaming and unary methods.
 */
'use strict';

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const { checkStream } = require('../src/checker');
const { loadConfig } = require('../src/config');
const { LOADER_OPTS } = require('../src/reflection');

const PROTO = path.join(__dirname, '..', 'examples', 'price.proto');
const packageDef = protoLoader.loadSync(PROTO, LOADER_OPTS);
const proto = grpc.loadPackageDefinition(packageDef);

let server;
let addr;

// One server, per-symbol behavior: each test picks its mode via request.symbol.
function priceStream(call) {
  const mode = call.request.symbol;
  if (mode === 'SILENT') return; // stream open, no frames

  if (mode === 'ONE_THEN_HANG') {
    call.write({ symbol: mode, price: 1, ts: Date.now() });
    return; // one frame, then silence
  }

  if (mode === 'STALE') {
    // valid frames that keep repeating one cached tick from a minute ago
    const cachedTs = Date.now() - 60000;
    const timer = setInterval(() => call.write({ symbol: mode, price: 1, ts: cachedTs }), 20);
    call.on('cancelled', () => clearInterval(timer));
    call.on('error', () => clearInterval(timer));
    return;
  }

  if (mode === 'BROKEN') {
    call.write({ symbol: '', price: 0, ts: 0 }); // fails "fields" validation
    return;
  }

  // default: healthy, a frame every 20ms. SLOW_FIRST: the first frame after 400ms;
  // GAP: 400ms between frames 2 and 3; FROZEN: the price never changes;
  // NEGATIVE: a price of -1; QUIET: a frame every 400ms; QUIET_LATE: the same,
  // the first frame after 800ms.
  let n = 0;
  let timer;
  const next = () => {
    n += 1;
    const price = { FROZEN: 1, NEGATIVE: -1 }[mode] ?? 100 + Math.random();
    call.write({ symbol: mode, price, ts: Date.now() });
    timer = setTimeout(next, (mode === 'GAP' && n === 2) || mode.startsWith('QUIET') ? 400 : 20);
  };
  timer = setTimeout(next, { SLOW_FIRST: 400, QUIET: 400, QUIET_LATE: 800 }[mode] ?? 20);
  call.on('cancelled', () => clearTimeout(timer));
  call.on('error', () => clearTimeout(timer));
}

// Bidirectional: the first symbol of the stream's first message keys a log of
// everything the server received; "END" marks the client's half-close.
// "subscribe" starts a frame every 20ms for the first symbol, anything else stops it.
const watchLog = new Map();
function watchPrices(call) {
  let log;
  let timer;
  call.on('data', (req) => {
    if (!log) watchLog.set(req.symbols[0], (log = []));
    log.push(`${req.action} ${req.symbols.join(',')}`);
    clearInterval(timer);
    const [symbol] = req.symbols;
    if (req.action !== 'subscribe' || symbol === 'SILENT') return;
    timer = setInterval(() => {
      call.write(symbol === 'BROKEN' ? { symbol: '' } : { symbol, price: 1, ts: Date.now() });
    }, 20);
  });
  call.on('end', () => {
    if (log) log.push('END');
    clearInterval(timer);
    call.end();
  });
  call.on('cancelled', () => clearInterval(timer));
  call.on('error', () => clearInterval(timer));
}

// Client stream: counts the ticks and answers on half-close, unless a tick says SILENT.
function recordTicks(call, callback) {
  let count = 0;
  let silent = false;
  call.on('data', (tick) => {
    count += 1;
    silent = silent || tick.symbol === 'SILENT';
  });
  call.on('end', () => { if (!silent) callback(null, { count, ts: Date.now() }); });
}

// Unary: the symbol picks the answer. SILENT never answers, FAIL answers
// UNAVAILABLE, BROKEN an empty tick, STALE a tick from a minute ago, FUTURE a
// tick two minutes ahead, SLOW a
// tick after 400ms; anything else a fresh tick at once. `unaryCalls` counts
// the calls by symbol and the client ports they came from.
const unaryCalls = new Map();
function getPrice(call, callback) {
  const { symbol } = call.request;
  if (!unaryCalls.has(symbol)) unaryCalls.set(symbol, { calls: 0, peers: new Set() });
  unaryCalls.get(symbol).calls += 1;
  unaryCalls.get(symbol).peers.add(call.getPeer());
  if (symbol === 'SILENT') return;
  if (symbol === 'FAIL') return callback({ code: grpc.status.UNAVAILABLE, details: 'feed down' });
  if (symbol === 'BROKEN') return callback(null, { symbol: '' });
  const ts = Date.now() + ({ STALE: -60000, FUTURE: 120000 }[symbol] ?? 0);
  return setTimeout(() => callback(null, { symbol, price: 100, ts }), symbol === 'SLOW' ? 400 : 0);
}

before(async () => {
  server = new grpc.Server();
  server.addService(proto.example.v1.PriceService.service, {
    PriceStream: priceStream, WatchPrices: watchPrices, RecordTicks: recordTicks, GetPrice: getPrice,
  });
  addr = await new Promise((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (err, port) => {
      if (err) reject(err); else resolve(`127.0.0.1:${port}`);
    });
  });
});

after(() => server.forceShutdown());

const streamDef = (symbol, extra = {}) => ({
  name: 'test_stream',
  proto: PROTO,
  package: 'example.v1',
  service: 'PriceService',
  method: 'PriceStream',
  request: { symbol },
  ...extra,
});

const opts = (over = {}) => ({ addr, tls: false, timeoutMs: 1500, minFrames: 1, ...over });

test('healthy stream with minFrames=3 -> ok, measures first frame and gaps', async () => {
  const out = await checkStream(streamDef('OK'), opts({ minFrames: 3 }));
  assert.equal(out.result, 'ok');
  assert.equal(out.frames, 3);
  assert.ok(out.firstFrameMs > 0, 'firstFrameMs should be measured');
  assert.ok(out.maxGapMs > 0, 'inter-frame gap should be measured for frames > 1');
});

test('infoLabels: a passed check returns the values of its last frame, a failed one none', async () => {
  const info = { symbol: 'symbol', ts: 'ts', missing: 'meta.node' };
  const out = await checkStream(streamDef('OK', { infoLabels: info }), opts({ minFrames: 3 }));
  assert.equal(out.result, 'ok');
  assert.equal(out.info.symbol, 'OK');
  assert.equal(out.info.missing, '');
  assert.match(out.info.ts, /^\d{13}$/, 'int64 arrives as a string');
  const silent = await checkStream(streamDef('SILENT', { infoLabels: info }), opts({ timeoutMs: 300 }));
  assert.equal(silent.result, 'timeout');
  assert.equal(silent.info, undefined);
  const unary = await checkStream({ ...streamDef('UNARY'), method: 'GetPrice', infoLabels: info }, opts());
  assert.equal(unary.result, 'ok');
  assert.equal(unary.info.symbol, 'UNARY');
  assert.equal((await checkStream(streamDef('OK'), opts())).info, undefined, 'no infoLabels, no info');
});

test('payload validation passes for valid frames', async () => {
  const out = await checkStream(
    streamDef('OK', { expect: { fields: ['symbol', 'price', 'ts'], match: { symbol: '/^OK$/' } } }),
    opts({ minFrames: 2 }),
  );
  assert.equal(out.result, 'ok');
});

test('silent stream -> timeout with zero frames', async () => {
  const out = await checkStream(streamDef('SILENT'), opts({ timeoutMs: 500 }));
  assert.equal(out.result, 'timeout');
  assert.equal(out.frames, 0);
});

test('one frame then silence with minFrames=3 -> insufficient_frames', async () => {
  const out = await checkStream(streamDef('ONE_THEN_HANG'), opts({ minFrames: 3, timeoutMs: 500 }));
  assert.equal(out.result, 'insufficient_frames');
  assert.equal(out.frames, 1);
});

test('broken payload -> validation_failed with the failed rule', async () => {
  const out = await checkStream(
    streamDef('BROKEN', { expect: { fields: ['symbol', 'price', 'ts'] } }),
    opts(),
  );
  assert.equal(out.result, 'validation_failed');
  assert.equal(out.failedRule, 'missing_field');
  assert.match(out.error, /symbol/);
});

test('unreachable target -> error with a gRPC status code', async () => {
  const out = await checkStream(
    streamDef('OK', { addr: '127.0.0.1:1' }), // nothing listens on port 1
    opts({ timeoutMs: 2000 }),
  );
  assert.equal(out.result, 'error');
  assert.ok(out.code, `expected a gRPC status code, got: ${out.code}`);
});

test('bad service name in config -> error, does not throw', async () => {
  const out = await checkStream(
    { ...streamDef('OK'), service: 'NoSuchService' },
    opts(),
  );
  assert.equal(out.result, 'error');
  assert.match(out.error, /not found/);
});

test('cached data pushed over and over -> stale, with the observed age', async () => {
  const out = await checkStream(
    streamDef('STALE', {
      expect: { fields: ['symbol', 'price', 'ts'] },
      freshness: { field: 'ts', maxAgeSeconds: 10 },
    }),
    opts(),
  );
  assert.equal(out.result, 'stale');
  assert.equal(out.failedRule, null, 'stale is not a payload validation failure');
  assert.ok(out.dataAgeSeconds >= 59, `dataAgeSeconds=${out.dataAgeSeconds}`);
  assert.match(out.error, /old, limit 10s/);
});

test('the same stale stream passes when no freshness rule is set', async () => {
  const out = await checkStream(streamDef('STALE'), opts({ minFrames: 2 }));
  assert.equal(out.result, 'ok');
  assert.equal(out.dataAgeSeconds, null);
});

test('freshness field that is not a timestamp -> validation_failed / invalid_timestamp', async () => {
  const out = await checkStream(
    streamDef('OK', { freshness: { field: 'symbol', maxAgeSeconds: 10 } }),
    opts(),
  );
  assert.equal(out.result, 'validation_failed');
  assert.equal(out.failedRule, 'invalid_timestamp');
});

const watchDef = (requests, extra = {}) => ({
  ...streamDef('', { method: 'WatchPrices', requests }),
  request: undefined,
  ...extra,
});
const sub = (...symbols) => ({ action: 'subscribe', symbols });
const unsub = (...symbols) => ({ action: 'unsubscribe', symbols });

test('bidi: subscribe, usual assertions on the frames, then teardown and half-close', async () => {
  const out = await checkStream(
    watchDef([sub('BIDI')], {
      teardown: [unsub('BIDI')],
      expect: { fields: ['symbol', 'price', 'ts'], match: { symbol: 'BIDI' } },
      freshness: { field: 'ts', maxAgeSeconds: 10 },
    }),
    opts({ minFrames: 3 }),
  );
  assert.equal(out.result, 'ok', out.error);
  assert.equal(out.frames, 3);
  assert.ok(out.firstFrameMs > 0 && out.maxGapMs > 0);
  assert.ok(out.dataAgeSeconds !== null);
  // the check resolves only after the server ended the call, so the log is complete
  assert.deepEqual(watchLog.get('BIDI'), ['subscribe BIDI', 'unsubscribe BIDI', 'END']);
});

test('bidi: a follow-up request goes out mid-stream, requestDelayMs after the first', async () => {
  const started = Date.now();
  const out = await checkStream(
    watchDef([sub('FOLLOW'), sub('FOLLOW', 'MORE')], { requestDelayMs: 200, expect: { fields: ['ts'] } }),
    opts(),
  );
  assert.equal(out.result, 'ok', out.error);
  assert.ok(Date.now() - started >= 200, 'the check waits for every request frame');
  assert.ok(out.frames > 1, 'frames that arrive meanwhile are counted and validated');
  assert.deepEqual(watchLog.get('FOLLOW'), ['subscribe FOLLOW', 'subscribe FOLLOW,MORE', 'END']);
});

test('bidi: "request" alone is sent as the single frame', async () => {
  const out = await checkStream(
    { ...streamDef('', { method: 'WatchPrices' }), request: sub('SINGLE') },
    opts(),
  );
  assert.equal(out.result, 'ok', out.error);
  assert.deepEqual(watchLog.get('SINGLE'), ['subscribe SINGLE', 'END']);
});

test('bidi: server never answers -> timeout, and the teardown frames still go out', async () => {
  const out = await checkStream(watchDef([sub('SILENT')], { teardown: [unsub('SILENT')] }), opts({ timeoutMs: 300 }));
  assert.equal(out.result, 'timeout');
  assert.equal(out.frames, 0);
  assert.deepEqual(watchLog.get('SILENT'), ['subscribe SILENT', 'unsubscribe SILENT', 'END']);
});

test('bidi: wrong payload -> validation_failed', async () => {
  const out = await checkStream(watchDef([sub('BROKEN')], { expect: { fields: ['symbol'] } }), opts());
  assert.equal(out.result, 'validation_failed');
  assert.equal(out.failedRule, 'missing_field');
});

const recordDef = (requests, extra = {}) => watchDef(requests, { method: 'RecordTicks', ...extra });
const tick = (symbol) => ({ symbol, price: 1, ts: Date.now() });

test('client stream: sends every frame, half-closes, validates the one response', async () => {
  const out = await checkStream(
    recordDef([tick('A'), tick('B'), tick('C')], { requestDelayMs: 20, expect: { fields: ['ts'], match: { count: 3 } } }),
    opts({ minFrames: 3 }), // one response: minFrames does not apply
  );
  assert.equal(out.result, 'ok', out.error);
  assert.equal(out.frames, 1);
  assert.ok(out.firstFrameMs >= 40, `firstFrameMs=${out.firstFrameMs}`);
});

test('client stream: wrong payload -> validation_failed', async () => {
  const out = await checkStream(recordDef([tick('A')], { expect: { match: { count: 5 } } }), opts());
  assert.equal(out.result, 'validation_failed');
  assert.equal(out.failedRule, 'mismatch');
});

test('client stream: server never answers -> timeout', async () => {
  const out = await checkStream(recordDef([tick('SILENT')]), opts({ timeoutMs: 300 }));
  assert.equal(out.result, 'timeout');
  assert.equal(out.frames, 0);
});

test('"requests" on a server-streaming method and "teardown" on a client stream -> error', async () => {
  const server = await checkStream({ ...streamDef('OK'), request: undefined, requests: [{ symbol: 'OK' }] }, opts());
  assert.equal(server.result, 'error');
  assert.match(server.error, /"requests" needs a client-streaming or bidirectional method/);
  const client = await checkStream(recordDef([tick('A')], { teardown: [tick('B')] }), opts());
  assert.equal(client.result, 'error');
  assert.match(client.error, /"teardown" needs a bidirectional method/);
});

// Wall time of one check, in ms.
async function timed(def, options) {
  const started = Date.now();
  const out = await checkStream(def, options);
  return { out, ms: Date.now() - started };
}

test('maxFirstFrameMs: no frame by the limit -> slow_first_frame at the limit, not when the late frame comes', async () => {
  const { out, ms } = await timed(streamDef('SLOW_FIRST', { maxFirstFrameMs: 200 }), opts({ minFrames: 3 }));
  assert.equal(out.result, 'slow_first_frame');
  assert.equal(out.frames, 0);
  assert.match(out.error, /^no frame within 200ms, limit 200ms$/);
  assert.equal(out.failedRule, null);
  assert.ok(ms >= 190 && ms < 380, `the check took ${ms}ms; the first frame comes at 400ms`);
});

test('maxFirstFrameMs: a first frame within the limit passes; without the limit the slow stream passes too', async () => {
  const within = await checkStream(streamDef('SLOW_FIRST', { maxFirstFrameMs: 1000 }), opts({ minFrames: 3 }));
  assert.equal(within.result, 'ok', within.error);
  const unset = await checkStream(streamDef('SLOW_FIRST'), opts({ minFrames: 3 }));
  assert.equal(unset.result, 'ok', unset.error);
});

test('maxFirstFrameMs: a stream with no frame at all ends with slow_first_frame at the limit, not at the budget', async () => {
  const { out, ms } = await timed(streamDef('SILENT', { maxFirstFrameMs: 100 }), opts({ timeoutMs: 1500 }));
  assert.equal(out.result, 'slow_first_frame');
  assert.equal(out.frames, 0);
  assert.ok(ms >= 90 && ms < 800, `the check took ${ms}ms`);
  const unset = await checkStream(streamDef('SILENT'), opts({ timeoutMs: 300 }));
  assert.equal(unset.result, 'timeout', 'without the limit nothing changes');
});

test('maxGapMs: one frame, then silence -> frame_gap at the limit after that frame, not insufficient_frames at the budget', async () => {
  const { out, ms } = await timed(streamDef('ONE_THEN_HANG', { maxGapMs: 150 }), opts({ minFrames: 3, timeoutMs: 1500 }));
  assert.equal(out.result, 'frame_gap');
  assert.equal(out.frames, 1);
  assert.match(out.error, /^no frame within 150ms after frame 1, limit 150ms$/);
  assert.ok(out.maxGapMs >= 140, `maxGapMs=${out.maxGapMs}`);
  assert.ok(ms >= 140 && ms < 800, `the check took ${ms}ms`);
  const unset = await checkStream(streamDef('ONE_THEN_HANG'), opts({ minFrames: 3, timeoutMs: 300 }));
  assert.equal(unset.result, 'insufficient_frames', 'without the limit nothing changes');
});

test('maxFirstFrameMs and maxGapMs: a stream within both limits passes', async () => {
  const ok = await checkStream(streamDef('OK', { maxFirstFrameMs: 300, maxGapMs: 200 }), opts({ minFrames: 5 }));
  assert.equal(ok.result, 'ok', ok.error);
});

// expectedGapMs through loadConfig: 400 ms cadence, firstFrameTimeoutMs 600, minFrames 5
// -> maxGapMs 600, maxFirstFrameMs 600, budget 600 + 4 x 600 + 1000 = 4000 ms.
function quietCheck(symbol) {
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-quiet-')), 'streams.json');
  fs.writeFileSync(file, JSON.stringify({
    addr, tls: false, firstFrameTimeoutMs: 600, minFrames: 5, streams: [{ ...streamDef(symbol), expectedGapMs: 400 }],
  }));
  const cfg = loadConfig(file, {});
  const s = cfg.streams[0];
  assert.deepEqual([s.maxGapMs, s.maxFirstFrameMs, s.timeoutMs], [600, 600, 4000]);
  assert.deepEqual(cfg.warnings, []);
  return timed(s, opts({ minFrames: cfg.minFrames, timeoutMs: s.timeoutMs }));
}

test('expectedGapMs: a quiet stream (a frame every 400 ms) passes with the derived budget', async () => {
  const { out } = await quietCheck('QUIET');
  assert.equal(out.result, 'ok', out.error);
  assert.equal(out.frames, 5);
});

test('expectedGapMs: a silent stream fails at the first-frame limit; a first frame at 800 ms fails slow_first_frame', async () => {
  for (const symbol of ['SILENT', 'QUIET_LATE']) {
    const { out, ms } = await quietCheck(symbol);
    assert.equal(out.result, 'slow_first_frame', symbol);
    assert.match(out.error, /^no frame within 600ms, limit 600ms$/);
    assert.ok(ms >= 590 && ms < 790, `${symbol}: the check took ${ms}ms`);
  }
});

test('maxGapMs: a gap over the limit -> frame_gap, though minFrames fits in the budget', async () => {
  const unset = await checkStream(streamDef('GAP'), opts({ minFrames: 5 }));
  assert.equal(unset.result, 'ok', unset.error);
  assert.ok(unset.maxGapMs >= 300, `maxGapMs=${unset.maxGapMs}`);

  const { out, ms } = await timed(streamDef('GAP', { maxGapMs: 150 }), opts({ minFrames: 5 }));
  assert.equal(out.result, 'frame_gap');
  assert.equal(out.frames, 2);
  assert.ok(out.maxGapMs >= 140 && out.maxGapMs < 300, `maxGapMs=${out.maxGapMs}`);
  assert.match(out.error, /^no frame within 150ms after frame 2, limit 150ms$/);
  assert.ok(ms < 400, `the check took ${ms}ms; frame 3 comes about 440ms after the start`);
  const steady = await checkStream(streamDef('OK', { maxGapMs: 150 }), opts({ minFrames: 5 }));
  assert.equal(steady.result, 'ok', steady.error);
});

test('expect.changes: a field with one value in every frame -> validation_failed / frozen', async () => {
  const out = await checkStream(
    streamDef('FROZEN', { expect: { fields: ['price', 'ts'], changes: ['ts', 'price'] }, freshness: { field: 'ts', maxAgeSeconds: 10 } }),
    opts({ minFrames: 5 }),
  );
  assert.equal(out.result, 'validation_failed');
  assert.equal(out.failedRule, 'frozen');
  assert.equal(out.frames, 5);
  assert.match(out.error, /field "price" kept the value 1 in all 5 frames/);
});

test('expect.changes: changing fields pass', async () => {
  const out = await checkStream(streamDef('OK', { expect: { changes: ['price', 'ts'] } }), opts({ minFrames: 3 }));
  assert.equal(out.result, 'ok', out.error);
});

test('expect.range: negative or non-numeric values -> out_of_range; an int64 string compares as a number', async () => {
  const negative = await checkStream(streamDef('NEGATIVE', { expect: { range: { price: { min: 0 } } } }), opts());
  assert.equal(negative.result, 'validation_failed');
  assert.equal(negative.failedRule, 'out_of_range');
  assert.match(negative.error, /"price"=-1 is not a number >= 0/);

  const text = await checkStream(streamDef('OK', { expect: { range: { symbol: { min: 0 } } } }), opts());
  assert.equal(text.failedRule, 'out_of_range');

  // ts is an int64: proto-loader hands it over as a string (longs: String)
  const now = Date.now();
  const inRange = await checkStream(streamDef('OK', { expect: { range: { price: { min: 0, max: 1000 }, ts: { min: now - 60000, max: now + 60000 } } } }), opts({ minFrames: 3 }));
  assert.equal(inRange.result, 'ok', inRange.error);
  const tooOld = await checkStream(streamDef('OK', { expect: { range: { ts: { max: now - 60000 } } } }), opts());
  assert.equal(tooOld.failedRule, 'out_of_range');
  assert.match(tooOld.error, /"ts"="\d+" is not a number <=/);
});

test('bidi: expect.changes catches a frozen price, a changing timestamp passes', async () => {
  const frozen = await checkStream(watchDef([sub('BIDIFROZEN')], { expect: { changes: ['price'] } }), opts({ minFrames: 3 }));
  assert.equal(frozen.failedRule, 'frozen');
  const moving = await checkStream(watchDef([sub('BIDIMOVING')], { expect: { changes: ['ts'] } }), opts({ minFrames: 3 }));
  assert.equal(moving.result, 'ok', moving.error);
});

test('client stream: maxFirstFrameMs and expect.range apply to the one response; maxGapMs and expect.changes -> error', async () => {
  const slow = await checkStream(recordDef([tick('A'), tick('B'), tick('C')], { requestDelayMs: 50, maxFirstFrameMs: 20 }), opts());
  assert.equal(slow.result, 'slow_first_frame');
  const range = await checkStream(recordDef([tick('A')], { expect: { range: { count: { min: 2 } } } }), opts());
  assert.equal(range.failedRule, 'out_of_range');
  for (const extra of [{ maxGapMs: 100 }, { expect: { changes: ['ts'] } }]) {
    const out = await checkStream(recordDef([tick('A')], extra), opts({ minFrames: 3 }));
    assert.equal(out.result, 'error');
    assert.match(out.error, /^"(maxGapMs|expect\.changes)" compares response frames; RecordTicks is client-streaming and returns one response$/);
  }
});

const unaryDef = (symbol, extra = {}) => streamDef(symbol, { method: 'GetPrice', ...extra });

test('unary: the one response is the one frame; expect and freshness apply; the global minFrames does not', async () => {
  const out = await checkStream(
    unaryDef('OK', { expect: { fields: ['symbol', 'price', 'ts'], match: { symbol: 'OK' }, range: { price: { min: 1 } } }, freshness: { field: 'ts', maxAgeSeconds: 5 } }),
    opts({ minFrames: 3 }),
  );
  assert.equal(out.result, 'ok', out.error);
  assert.equal(out.frames, 1);
  assert.ok(out.firstFrameMs > 0, 'the response time is measured as the time to first frame');
  assert.equal(out.maxGapMs, 0);
  assert.ok(out.dataAgeSeconds >= 0 && out.dataAgeSeconds < 5, `dataAgeSeconds=${out.dataAgeSeconds}`);
});

test('unary: each failure mode gets its result', async () => {
  const broken = await checkStream(unaryDef('BROKEN', { expect: { fields: ['symbol'] } }), opts());
  assert.equal(broken.result, 'validation_failed');
  assert.equal(broken.failedRule, 'missing_field');
  const stale = await checkStream(unaryDef('STALE', { freshness: { field: 'ts', maxAgeSeconds: 10 } }), opts());
  assert.equal(stale.result, 'stale');
  const ahead = await checkStream(unaryDef('FUTURE', { freshness: { field: 'ts', maxAgeSeconds: 10 } }), opts());
  assert.equal(ahead.result, 'ok', 'two minutes ahead passes without maxFutureSeconds');
  const future = await checkStream(unaryDef('FUTURE', { freshness: { field: 'ts', maxAgeSeconds: 10, maxFutureSeconds: 30 } }), opts());
  assert.equal(future.result, 'validation_failed');
  assert.equal(future.failedRule, 'invalid_timestamp');
  assert.match(future.error, /s in the future, limit 30s$/);
  const failed = await checkStream(unaryDef('FAIL'), opts());
  assert.equal(failed.result, 'error');
  assert.equal(failed.code, 'UNAVAILABLE');
  assert.match(failed.error, /feed down/);
  const { out: silent, ms } = await timed(unaryDef('SILENT'), opts({ timeoutMs: 300 }));
  assert.equal(silent.result, 'timeout');
  assert.equal(silent.frames, 0);
  assert.ok(ms < 1000, `ended after ${ms}ms`);
});

test('unary: maxFirstFrameMs limits the response time and ends the check at the limit', async () => {
  const { out: slow, ms } = await timed(unaryDef('SLOW', { maxFirstFrameMs: 100 }), opts());
  assert.equal(slow.result, 'slow_first_frame');
  assert.equal(slow.error, 'no frame within 100ms, limit 100ms');
  assert.ok(ms < 350, `ended after ${ms}ms, the answer comes after 400ms`);
  const fast = await checkStream(unaryDef('OK', { maxFirstFrameMs: 300 }), opts());
  assert.equal(fast.result, 'ok', fast.error);
});

test('unary: settings for streamed responses or request streams -> error that names them, no call goes out', async () => {
  const cases = [
    [{ minFrames: 2 }, '"minFrames" 2 needs a streaming response; GetPrice is unary and returns one response'],
    [{ maxGapMs: 100 }, '"maxGapMs" compares response frames; GetPrice is unary and returns one response'],
    [{ expectedGapMs: 100, expect: { changes: ['ts'] } }, '"expectedGapMs", "expect.changes" compare response frames; GetPrice is unary and returns one response'],
    [{ request: undefined, requests: [{ symbol: 'NOCALL' }] }, '"requests" needs a client-streaming or bidirectional method; GetPrice is unary and takes one "request"'],
    [{ teardown: [{ symbol: 'NOCALL' }] }, '"teardown" needs a bidirectional method; GetPrice is unary'],
  ];
  for (const [extra, error] of cases) {
    const out = await checkStream(unaryDef('NOCALL', extra), opts());
    assert.equal(out.result, 'error');
    assert.equal(out.code, null);
    assert.equal(out.error, error);
  }
  assert.equal(unaryCalls.get('NOCALL'), undefined, 'no call reached the server');
});

test('unary: probesPerRun makes that many calls at once, each on its own connection', async () => {
  const out = await checkStream(unaryDef('PROBES', { probesPerRun: 3 }), opts());
  assert.equal(out.result, 'ok', out.error);
  assert.equal(out.probes, 3);
  assert.equal(out.probesOk, 3);
  assert.equal(out.framesReceived, 3);
  assert.equal(unaryCalls.get('PROBES').calls, 3);
  assert.equal(unaryCalls.get('PROBES').peers.size, 3, 'three client ports');
});

test('client stream: a per-stream minFrames above 1 -> error instead of being ignored', async () => {
  const out = await checkStream(recordDef([tick('A')], { minFrames: 3 }), opts());
  assert.equal(out.result, 'error');
  assert.equal(out.error, '"minFrames" 3 needs a streaming response; RecordTicks is client-streaming and returns one response');
});
