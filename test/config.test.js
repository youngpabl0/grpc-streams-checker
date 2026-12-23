/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const { loadConfig } = require('../src/config');

const PROTO = path.join(__dirname, '..', 'examples', 'price.proto');

function tmpConfig(obj) {
  const p = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-')), 'streams.json');
  fs.writeFileSync(p, typeof obj === 'string' ? obj : JSON.stringify(obj));
  return p;
}

const validStream = {
  name: 's1', proto: PROTO, package: 'example.v1',
  service: 'PriceService', method: 'PriceStream',
};

test('valid config loads with defaults applied', () => {
  const cfg = loadConfig(tmpConfig({ addr: 'x:1', streams: [validStream] }), {});
  assert.equal(cfg.dc, 'default');
  assert.equal(cfg.minFrames, 1);
  assert.equal(cfg.tls, true);
  assert.equal(cfg.intervalSeconds, 30);
  assert.equal(cfg.port, 4777);
});

test('env overrides win over file values', () => {
  const cfg = loadConfig(
    tmpConfig({ addr: 'x:1', dc: 'file-dc', streams: [validStream] }),
    { DC: 'env-dc', MIN_FRAMES: '5' },
  );
  assert.equal(cfg.dc, 'env-dc');
  assert.equal(cfg.minFrames, 5);
});

test('missing file -> clear error', () => {
  assert.throws(() => loadConfig('/nope/streams.json', {}), /config not found/);
});

test('broken JSON -> clear error', () => {
  assert.throws(() => loadConfig(tmpConfig('{oops'), {}), /not valid JSON/);
});

test('empty streams -> rejected', () => {
  assert.throws(() => loadConfig(tmpConfig({ addr: 'x:1', streams: [] }), {}), /no streams/);
});

test('missing required stream field -> named in the error', () => {
  const bad = { ...validStream };
  delete bad.method;
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [bad] }), {}),
    /stream "s1": missing required field "method"/,
  );
});

test('nonexistent proto path -> named in the error', () => {
  const bad = { ...validStream, proto: '/no/such.proto' };
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [bad] }), {}),
    /proto file not found/,
  );
});

test('duplicate stream names -> rejected (metric collision)', () => {
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [validStream, { ...validStream }] }), {}),
    /duplicate stream name/,
  );
});

test('no addr anywhere -> rejected', () => {
  assert.throws(
    () => loadConfig(tmpConfig({ streams: [validStream] }), {}),
    /no addr/,
  );
});

test('reflection: true makes "proto" optional', () => {
  const s = { ...validStream, reflection: true };
  delete s.proto;
  const cfg = loadConfig(tmpConfig({ addr: 'x:1', streams: [s] }), {});
  assert.equal(cfg.streams[0].reflection, true);
});

test('neither proto nor reflection -> rejected with a hint', () => {
  const s = { ...validStream };
  delete s.proto;
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [s] }), {}),
    /missing required field "proto" \(or set "reflection": true/,
  );
});

test('both proto and reflection -> rejected as ambiguous', () => {
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...validStream, reflection: true }] }), {}),
    /either "proto" or "reflection"/,
  );
});

test('non-boolean reflection -> rejected', () => {
  const s = { ...validStream, reflection: 'yes' };
  delete s.proto;
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [s] }), {}),
    /"reflection" must be true or false/,
  );
});

test('freshness rule is accepted when well-formed', () => {
  const s = { ...validStream, freshness: { field: 'ts', maxAgeSeconds: 10, unit: 'ms', maxFutureSeconds: 5 } };
  const cfg = loadConfig(tmpConfig({ addr: 'x:1', streams: [s] }), {});
  assert.deepEqual(cfg.streams[0].freshness, { field: 'ts', maxAgeSeconds: 10, unit: 'ms', maxFutureSeconds: 5 });
  const zero = { ...validStream, freshness: { field: 'ts', maxAgeSeconds: 10, maxFutureSeconds: 0 } };
  assert.equal(loadConfig(tmpConfig({ addr: 'x:1', streams: [zero] }), {}).streams[0].freshness.maxFutureSeconds, 0);
});

test('malformed freshness rules -> each problem named', () => {
  const s = { ...validStream, freshness: { field: '', maxAgeSeconds: 0, unit: 'minutes' } };
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [s] }), {}),
    (err) => /freshness\.field/.test(err.message)
      && /freshness\.maxAgeSeconds/.test(err.message)
      && /freshness\.unit must be one of s, ms, us, ns/.test(err.message),
  );
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...validStream, freshness: 10 }] }), {}),
    /"freshness" must be an object/,
  );
  for (const maxFutureSeconds of [-1, '5', null, true]) {
    const s = { ...validStream, freshness: { field: 'ts', maxAgeSeconds: 10, maxFutureSeconds } };
    assert.throws(
      () => loadConfig(tmpConfig({ addr: 'x:1', streams: [s] }), {}),
      /freshness\.maxFutureSeconds must be a number of 0 or more/,
      `maxFutureSeconds ${JSON.stringify(maxFutureSeconds)}`,
    );
  }
});

test('timing and content assertions load when well-formed', () => {
  const s = {
    ...validStream, minFrames: 5, timeoutMs: 3000, maxFirstFrameMs: 1000, maxGapMs: 500,
    expect: { changes: ['ts', 'meta.seq'], range: { price: { min: 0 }, ts: { max: 1e15 }, qty: { min: 1, max: 1 } } },
  };
  const cfg = loadConfig(tmpConfig({ addr: 'x:1', streams: [s] }), {});
  assert.equal(cfg.streams[0].maxGapMs, 500);
  assert.deepEqual(cfg.streams[0].expect.changes, ['ts', 'meta.seq']);
});

test('malformed timing and content assertions -> each problem named', () => {
  const s = {
    ...validStream, minFrames: 5, timeoutMs: 3000, maxFirstFrameMs: 0, maxGapMs: 'fast',
    expect: { changes: [], range: { a: {}, b: { min: '1' }, c: { min: 5, max: 1 }, d: 3 } },
  };
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [s] }), {}),
    (err) => /"maxFirstFrameMs" must be a positive number/.test(err.message)
      && /"maxGapMs" must be a positive number/.test(err.message)
      && /expect\.changes must be a non-empty array/.test(err.message)
      && /expect\.range\."a" must be an object with a numeric "min", "max" or both/.test(err.message)
      && /expect\.range\."b" must be an object/.test(err.message)
      && /expect\.range\."c" has "min" 5 above "max" 1/.test(err.message)
      && /expect\.range\."d" must be an object/.test(err.message),
  );
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...validStream, expect: { range: [] } }] }), {}),
    /expect\.range must be an object/,
  );
});

test('a "/.../" regex in expect.match must compile; plain values are not regexes', () => {
  const ok = { ...validStream, expect: { match: { symbol: '/^BTC/', side: '/', ts: 3, note: '[' } } };
  assert.deepEqual(loadConfig(tmpConfig({ addr: 'x:1', streams: [ok] }), {}).streams[0].expect.match.symbol, '/^BTC/');
  const bad = { ...validStream, expect: { match: { symbol: '/[/', venue: '/(a/' } } };
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [bad] }), {}),
    (err) => /expect\.match\."symbol" is not a valid regex/.test(err.message)
      && /expect\.match\."venue" is not a valid regex/.test(err.message),
  );
});

test('maxFirstFrameMs must be below the check budget', () => {
  const load = (s, env = {}) => loadConfig(tmpConfig({ addr: 'x:1', firstFrameTimeoutMs: 4000, streams: [{ ...validStream, ...s }] }), env);
  assert.throws(() => load({ maxFirstFrameMs: 4000 }), /"maxFirstFrameMs" 4000 must be below the 4000 ms check budget/);
  assert.throws(() => load({ maxFirstFrameMs: 2000, timeoutMs: 1500 }), /below the 1500 ms check budget/);
  assert.throws(() => load({ maxFirstFrameMs: 2000 }, { TIMEOUT_MS: '2000' }), /below the 2000 ms check budget/);
  assert.equal(load({ maxFirstFrameMs: 3999 }).streams[0].maxFirstFrameMs, 3999);
});

test('maxGapMs and expect.changes need an effective minFrames of 2 or more', () => {
  const load = (cfg, env = {}) => loadConfig(tmpConfig({ addr: 'x:1', ...cfg }), env);
  const gap = { ...validStream, maxGapMs: 500 };
  const frozen = { ...validStream, expect: { changes: ['ts'] } };
  assert.throws(() => load({ streams: [gap] }), /"maxGapMs" compares frames with each other and needs "minFrames" of 2 or more, got 1/);
  assert.throws(() => load({ streams: [frozen] }), /"expect\.changes" compares frames .* got 1/);
  assert.throws(() => load({ minFrames: 5, streams: [{ ...gap, minFrames: 1 }] }), /got 1/);
  assert.equal(load({ minFrames: 2, streams: [gap] }).streams.length, 1);
  assert.equal(load({ streams: [frozen] }, { MIN_FRAMES: '3' }).streams.length, 1);
  assert.equal(load({ streams: [{ ...frozen, minFrames: 2 }] }).streams.length, 1);
});

test('expectedGapMs derives maxGapMs, maxFirstFrameMs and timeoutMs; explicit values win', () => {
  const load = (s, cfg = {}) => loadConfig(tmpConfig({ addr: 'x:1', minFrames: 5, ...cfg, streams: [{ ...validStream, ...s }] }), {});
  const quiet = load({ expectedGapMs: 2000 });
  const s = quiet.streams[0];
  // 1.5 x 2000; the global firstFrameTimeoutMs (default 5000); 5000 + 4 x 3000 + 1000
  assert.deepEqual([s.maxGapMs, s.maxFirstFrameMs, s.timeoutMs], [3000, 5000, 18000]);
  assert.deepEqual(quiet.warnings, []);
  const own = load({ expectedGapMs: 2000, maxGapMs: 2500, maxFirstFrameMs: 1000 }, { firstFrameTimeoutMs: 3000 }).streams[0];
  assert.deepEqual([own.maxGapMs, own.maxFirstFrameMs, own.timeoutMs], [2500, 1000, 12000]);
  const budget = load({ expectedGapMs: 100, timeoutMs: 9000 }, { firstFrameTimeoutMs: 800 }).streams[0];
  assert.deepEqual([budget.maxGapMs, budget.maxFirstFrameMs, budget.timeoutMs], [150, 800, 9000]);
  const plain = load({}).streams[0];
  assert.deepEqual([plain.maxGapMs, plain.maxFirstFrameMs, plain.timeoutMs], [undefined, undefined, undefined]);
});

test('expectedGapMs: a positive number, needs minFrames of 2 or more, and its derived first-frame limit must fit an explicit budget', () => {
  const load = (s, cfg = {}) => loadConfig(tmpConfig({ addr: 'x:1', ...cfg, streams: [{ ...validStream, ...s }] }), {});
  for (const bad of [0, -5, 'slow', 2 ** 31]) {
    assert.throws(() => load({ expectedGapMs: bad, minFrames: 3 }), /"expectedGapMs" must be/);
  }
  assert.throws(() => load({ expectedGapMs: 500 }), /"expectedGapMs" compares frames with each other and needs "minFrames" of 2 or more, got 1/);
  assert.throws(
    () => load({ expectedGapMs: 500, minFrames: 3, timeoutMs: 4000 }),
    /"maxFirstFrameMs" 5000 must be below the 4000 ms check budget .*with "expectedGapMs" it is "firstFrameTimeoutMs" unless set/,
  );
});

test('config warnings: a budget below the stream\'s own limits, a long budget with no first-frame limit', () => {
  const warn = (s, cfg = {}) => loadConfig(tmpConfig({ addr: 'x:1', ...cfg, streams: [{ ...validStream, ...s }] }), {}).warnings;
  assert.deepEqual(warn({ minFrames: 5, timeoutMs: 3000, maxFirstFrameMs: 1000, maxGapMs: 1000 }), [
    'stream "s1": the 3000 ms check budget is below "maxFirstFrameMs" 1000 + 4 x "maxGapMs" 1000 = 5000 ms: a healthy stream at its limits cannot pass; raise "timeoutMs" or set "expectedGapMs"',
  ]);
  assert.deepEqual(warn({ minFrames: 5, maxGapMs: 2000 }), [
    'stream "s1": the 5000 ms check budget is below 4 x "maxGapMs" 2000 = 8000 ms: a healthy stream at its limits cannot pass; raise "timeoutMs" or set "expectedGapMs"',
  ]);
  assert.deepEqual(warn({ timeoutMs: 10000 }), [
    'stream "s1": "timeoutMs" 10000 with no "maxFirstFrameMs": a first frame up to 10000 ms late passes unnoticed; set "maxFirstFrameMs" or "expectedGapMs"',
  ]);
  // at the limits exactly, a first-frame limit, a short budget, or no limits: no warning
  assert.deepEqual(warn({ minFrames: 5, timeoutMs: 3000, maxFirstFrameMs: 1000, maxGapMs: 500 }), []);
  assert.deepEqual(warn({ timeoutMs: 10000, maxFirstFrameMs: 2000 }), []);
  assert.deepEqual(warn({ timeoutMs: 5000 }), []);
  assert.deepEqual(warn({}, { firstFrameTimeoutMs: 20000 }), []);
});

test('config warnings are logged at warn level and do not change the exit code', () => {
  const file = tmpConfig({
    addr: '127.0.0.1:1', tls: false, streams: [{ ...validStream, timeoutMs: 6000, request: { symbol: 'X' } }],
  });
  const run = spawnSync(process.execPath, [path.join(__dirname, '..', 'src', 'index.js'), '--once'], {
    env: { ...process.env, CONFIG: file }, encoding: 'utf8', timeout: 20000,
  });
  assert.equal(run.status, 1, 'the check fails (nothing listens), the config loads');
  const line = run.stdout.split('\n').filter(Boolean).map((l) => JSON.parse(l)).find((l) => l.msg === 'config warning');
  assert.equal(line.level, 40);
  assert.match(line.warning, /^stream "s1": "timeoutMs" 6000 with no "maxFirstFrameMs"/);
});

test('probesPerRun: an integer from 1 to 100, absent by default', () => {
  const load = (extra) => loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...validStream, ...extra }] }), {});
  assert.equal(load({}).streams[0].probesPerRun, undefined);
  assert.equal(load({ probesPerRun: 1 }).streams[0].probesPerRun, 1);
  assert.equal(load({ probesPerRun: 100, transport: 'grpc-web' }).streams[0].probesPerRun, 100);
  const bad = [
    [0, /stream "s1": "probesPerRun" must be a positive number, got 0/],
    [-3, /"probesPerRun" must be a positive number, got -3/],
    [2.5, /"probesPerRun" must be a positive integer, got 2.5/],
    ['3', /"probesPerRun" must be a positive number, got "3"/],
    [101, /"probesPerRun" must be at most 100, got 101/],
    [5000, /"probesPerRun" must be at most 100, got 5000/],
  ];
  for (const [value, re] of bad) assert.throws(() => load({ probesPerRun: value }), re);
});

test('hold: an object with a positive maxSilenceSeconds, server-streaming over native gRPC only', () => {
  const load = (extra) => loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...validStream, ...extra }] }), {});
  assert.equal(load({}).streams[0].hold, undefined);
  assert.deepEqual(load({ hold: { maxSilenceSeconds: 10 } }).streams[0].hold, { maxSilenceSeconds: 10 });
  assert.equal(load({ hold: { maxSilenceSeconds: 0.5 }, probesPerRun: 3 }).streams[0].hold.maxSilenceSeconds, 0.5);
  const bad = [
    [{ hold: { maxSilenceSeconds: 0 } }, /stream "s1": hold.maxSilenceSeconds must be a positive number, got 0/],
    [{ hold: { maxSilenceSeconds: '10' } }, /hold.maxSilenceSeconds must be a positive number, got "10"/],
    [{ hold: {} }, /hold.maxSilenceSeconds must be a positive number, got undefined/],
    [{ hold: { maxSilenceSeconds: 2147484 } }, /hold.maxSilenceSeconds must be at most 2147483.647, got 2147484/],
    [{ hold: true }, /"hold" must be an object like \{ "maxSilenceSeconds": 10 \}/],
    [{ hold: [] }, /"hold" must be an object/],
    [{ hold: { maxSilenceSeconds: 10, reopenSeconds: 60 } }, /"hold" must be an object/],
    [{ hold: { maxSilenceSeconds: 10 }, requests: [{}] }, /"hold" needs a server-streaming method and cannot be used with "requests"/],
    [{ hold: { maxSilenceSeconds: 10 }, method: 'WatchPrices', teardown: [{}] }, /cannot be used with "teardown"/],
    [{ hold: { maxSilenceSeconds: 10 }, transport: 'grpc-web' }, /"hold" needs native gRPC and cannot be used with "transport": "grpc-web"/],
  ];
  for (const [extra, re] of bad) assert.throws(() => load(extra), re);
});

test('transport: grpc and grpc-web load, anything else is named', () => {
  for (const transport of ['grpc', 'grpc-web']) {
    const cfg = loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...validStream, transport }] }), {});
    assert.equal(cfg.streams[0].transport, transport);
  }
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...validStream, transport: 'grpcweb' }] }), {}),
    /stream "s1": "transport" must be one of grpc, grpc-web, got "grpcweb"/,
  );
});

test('grpc-web: requests, teardown and reflection -> each problem named', () => {
  const web = { ...validStream, transport: 'grpc-web' };
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...web, requests: [{}], teardown: [{}] }] }), {}),
    (err) => /"requests" cannot be used with "transport": "grpc-web"/.test(err.message)
      && /"teardown" cannot be used with "transport": "grpc-web"/.test(err.message),
  );
  const reflected = { ...web, reflection: true };
  delete reflected.proto;
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [reflected] }), {}),
    /"transport": "grpc-web" needs a "proto" file; server reflection is not available over grpc-web/,
  );
});

test('requests, requestDelayMs and teardown load when well-formed', () => {
  const s = {
    ...validStream,
    method: 'WatchPrices',
    requests: [{ action: 'subscribe' }, { action: 'update' }],
    requestDelayMs: 500,
    teardown: [{ action: 'unsubscribe' }],
  };
  const cfg = loadConfig(tmpConfig({ addr: 'x:1', streams: [s] }), {});
  assert.equal(cfg.streams[0].requests.length, 2);
});

test('malformed requests and teardown -> each problem named', () => {
  for (const requests of [[], {}, [5], [{ a: 1 }, null], [[]]]) {
    assert.throws(
      () => loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...validStream, requests }] }), {}),
      /stream "s1": "requests" must be a non-empty array of messages/,
    );
  }
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...validStream, teardown: 'bye' }] }), {}),
    /stream "s1": "teardown" must be a non-empty array of messages/,
  );
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...validStream, request: {}, requests: [{}] }] }), {}),
    /stream "s1": set either "request" or "requests", not both/,
  );
});

test('requestDelayMs: positive, only with requests, and within the check budget', () => {
  const load = (extra, top = {}) => () => loadConfig(
    tmpConfig({ addr: 'x:1', ...top, streams: [{ ...validStream, method: 'WatchPrices', ...extra }] }), {},
  );
  assert.throws(load({ requests: [{}], requestDelayMs: 0 }), /"requestDelayMs" must be a positive number, got 0/);
  assert.throws(load({ requestDelayMs: 100 }), /"requestDelayMs" needs "requests"/);
  assert.throws(
    load({ requests: [{}, {}, {}], requestDelayMs: 2500 }),
    /sending "requests" 2500 ms apart takes 5000 ms, not less than the 5000 ms check budget/,
  );
  assert.throws(load({ requests: [{}, {}], requestDelayMs: 900, timeoutMs: 800 }), /the 800 ms check budget/);
  assert.doesNotThrow(load({ requests: [{}, {}, {}], requestDelayMs: 2500 }, { firstFrameTimeoutMs: 6000 }));
});

test('per-stream intervalSeconds: optional, a positive number of seconds', () => {
  const load = (extra) => () => loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...validStream, ...extra }] }), {});
  assert.equal(load({ intervalSeconds: 300 })().streams[0].intervalSeconds, 300);
  assert.equal(load({ intervalSeconds: 0.5 })().streams[0].intervalSeconds, 0.5);
  assert.equal(load({})().streams[0].intervalSeconds, undefined);
  assert.throws(load({ intervalSeconds: 0 }), /stream "s1": "intervalSeconds" must be a positive number, got 0/);
  assert.throws(load({ intervalSeconds: -5 }), /"intervalSeconds" must be a positive number, got -5/);
  assert.throws(load({ intervalSeconds: '60' }), /"intervalSeconds" must be a positive number, got "60"/);
  assert.throws(load({ intervalSeconds: 1e7 }), /stream "s1": "intervalSeconds" must be at most/);
});

test('non-numeric, zero and negative numbers from env -> rejected with the value', () => {
  const file = tmpConfig({ addr: 'x:1', streams: [validStream] });
  assert.throws(() => loadConfig(file, { INTERVAL_SECONDS: 'abc' }),
    /"intervalSeconds" \(or env INTERVAL_SECONDS\) must be a positive number, got "abc"/);
  assert.throws(() => loadConfig(file, { TIMEOUT_MS: '0' }), /"firstFrameTimeoutMs" .* must be a positive number/);
  assert.throws(() => loadConfig(file, { MIN_FRAMES: '-1' }), /"minFrames" .* must be a positive number/);
  assert.throws(() => loadConfig(file, { MIN_FRAMES: '2.5' }), /"minFrames" .* must be a positive integer/);
  assert.throws(() => loadConfig(file, { PORT: 'http' }), /PORT must be a positive number, got "http"/);
  assert.throws(() => loadConfig(file, { PORT: '70000' }), /PORT must be at most 65535/);
});

test('numbers from the file are validated too, timers included', () => {
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', intervalSeconds: 'often', streams: [validStream] }), {}),
    /"intervalSeconds" .* must be a positive number, got "often"/,
  );
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', intervalSeconds: 1e7, streams: [validStream] }), {}),
    /"intervalSeconds" .* must be at most/,
  );
  const bad = { ...validStream, timeoutMs: 'slow', minFrames: 0.5 };
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [bad] }), {}),
    (err) => /stream "s1": "timeoutMs" must be a positive number, got "slow"/.test(err.message)
      && /stream "s1": "minFrames" must be a positive integer/.test(err.message),
  );
});

test('numeric strings are accepted and converted', () => {
  const cfg = loadConfig(tmpConfig({ addr: 'x:1', streams: [validStream] }),
    { INTERVAL_SECONDS: '15', TIMEOUT_MS: '2500', PORT: '9000' });
  assert.equal(cfg.intervalSeconds, 15);
  assert.equal(cfg.firstFrameTimeoutMs, 2500);
  assert.equal(cfg.port, 9000);
});

test('streams that is not an array -> config error, not a TypeError', () => {
  for (const streams of [{}, 'price_stream', 5]) {
    assert.throws(
      () => loadConfig(tmpConfig({ addr: 'x:1', streams }), {}),
      /invalid config[\s\S]*"streams" must be an array/,
    );
  }
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [null] }), {}),
    /streams\[0\]: must be an object/,
  );
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', protoIncludeDirs: 'protos', streams: [validStream] }), {}),
    /"protoIncludeDirs" must be an array/,
  );
  assert.throws(() => loadConfig(tmpConfig('[]'), {}), /config must be a JSON object/);
});

test('INTERVAL_SECONDS=abc stops the daemon with exit code 2 and the reason', () => {
  const root = path.join(__dirname, '..');
  const run = spawnSync(process.execPath, ['src/index.js'], {
    cwd: root,
    env: { ...process.env, CONFIG: 'streams.example.json', INTERVAL_SECONDS: 'abc' },
    encoding: 'utf8',
    timeout: 10000,
  });
  assert.equal(run.status, 2);
  const { msg } = JSON.parse(run.stdout.trim().split('\n').pop());
  assert.match(msg, /"intervalSeconds" \(or env INTERVAL_SECONDS\) must be a positive number, got "abc"/);
});

test('perEndpoint: a boolean on a host:port target; grpc-web, probesPerRun above 1 and a scheme are config errors', () => {
  const load = (stream, top = { addr: 'pool.example:50051' }) => loadConfig(tmpConfig({ ...top, streams: [{ ...validStream, ...stream }] }), {});
  assert.equal(load({ perEndpoint: true }).streams[0].perEndpoint, true);
  assert.equal(load({ perEndpoint: true, probesPerRun: 1, hold: { maxSilenceSeconds: 10 } }).streams[0].perEndpoint, true);
  assert.equal(load({ perEndpoint: false, probesPerRun: 3 }).streams[0].probesPerRun, 3);
  for (const addr of ['pool.example', '10.0.0.1:443', '[::1]:50051']) assert.ok(load({ perEndpoint: true, addr }));

  assert.throws(() => load({ perEndpoint: 'yes' }), /stream "s1": "perEndpoint" must be true or false/);
  assert.throws(() => load({ perEndpoint: true, transport: 'grpc-web' }),
    /"perEndpoint" cannot be used with "transport": "grpc-web": the grpc-web client connects by URL/);
  assert.throws(() => load({ perEndpoint: true, probesPerRun: 2 }), /"perEndpoint" cannot be used with "probesPerRun" above 1/);
  for (const addr of ['dns:///pool.example:50051', 'unix:/tmp/grpc.sock', '::1']) {
    assert.throws(() => load({ perEndpoint: true, addr }), /"perEndpoint" needs "addr" as host:port/, addr);
  }
  assert.throws(() => load({ perEndpoint: true }, { addr: 'ipv4:10.0.0.1:1' }), /"perEndpoint" needs "addr" as host:port.*"ipv4:10\.0\.0\.1:1"/);
});

test('auth.tokenSource: valid file and url shapes load, values stay unexpanded', () => {
  const env = { KEY_ID: 'AKID', SECRET: 'shh' };
  const file = loadConfig(tmpConfig({ addr: 'x:1', streams: [validStream], auth: { tokenSource: { file: '/var/run/token' }, header: 'accesstoken', scheme: '' } }), env);
  assert.equal(file.auth.tokenSource.file, '/var/run/token');
  const url = loadConfig(tmpConfig({
    addr: 'x:1',
    streams: [validStream],
    auth: {
      tokenSource: {
        url: 'https://abc.lambda-url.us-east-1.on.aws/',
        method: 'POST',
        headers: { 'x-client': 'checker' },
        body: { audience: 'x' },
        tokenPath: 'data.accessToken',
        refreshSeconds: 3540,
        timeoutSeconds: 15,
        awsSigV4: {
          region: 'us-east-1', service: 'lambda', accessKeyId: '${KEY_ID}', secretAccessKey: '${SECRET}', sessionToken: '${UNSET_SESSION}',
        },
      },
    },
  }), env);
  assert.equal(url.auth.tokenSource.awsSigV4.secretAccessKey, '${SECRET}');
});

test('auth.tokenSource: every bad setting is named, no secret value is printed', () => {
  const load = (auth, env = {}) => () => loadConfig(tmpConfig({ addr: 'x:1', streams: [validStream], auth }), env);
  const cases = [
    [{ token: 'a', tokenSource: { file: '/t' } }, /set either "token" or "tokenSource", not both/],
    [{ tokenSource: {} }, /exactly one of "file" or "url"/],
    [{ tokenSource: { file: '/t', url: 'https://x/' } }, /exactly one of "file" or "url"/],
    [{ tokenSource: 'file' }, /exactly one of "file" or "url"/],
    [{ tokenSource: { file: '' } }, /tokenSource.file must be a file path/],
    [{ tokenSource: { file: '/t', tokenPath: 'a' } }, /"tokenPath" cannot be used with "file"/],
    [{ tokenSource: { url: 'ftp://x/' } }, /tokenSource.url must be an http or https URL/],
    [{ tokenSource: { url: '${UNSET_URL}' } }, /tokenSource.url must be an http or https URL/],
    [{ tokenSource: { url: 'https://x/', tokenpath: 'a' } }, /unknown setting "tokenpath"/],
    [{ tokenSource: { url: 'https://x/', tokenPath: '' } }, /tokenPath must be a non-empty string/],
    [{ tokenSource: { url: 'https://x/', tokenPath: 5 } }, /tokenPath must be a non-empty string/],
    [{ tokenSource: { url: 'https://x/', refreshSeconds: 0 } }, /tokenSource.refreshSeconds must be a positive number/],
    [{ tokenSource: { url: 'https://x/', timeoutSeconds: -1 } }, /tokenSource.timeoutSeconds must be a positive number/],
    [{ tokenSource: { url: 'https://x/', method: 'post' } }, /method must be an HTTP method in capitals/],
    [{ tokenSource: { url: 'https://x/', method: 'GET', body: 'a' } }, /body cannot be sent with "method": "GET"/],
    [{ tokenSource: { url: 'https://x/', body: 5 } }, /body must be a string or a JSON object/],
    [{ tokenSource: { url: 'https://x/', headers: { a: 1 } } }, /headers must be an object of header names to string values/],
    [{ tokenSource: { url: 'https://x/', headers: { 'bad name': 'v' } } }, /headers has an invalid header name or value/],
    [{ tokenSource: { url: 'https://x/', awsSigV4: { region: 'r', service: 's', accessKeyId: 'a' } } }, /awsSigV4.secretAccessKey must be a non-empty string/],
    [{ tokenSource: { url: 'https://x/', awsSigV4: { region: 'r', service: 's', accessKeyId: '${UNSET_ID}', secretAccessKey: 'k' } } }, /awsSigV4.accessKeyId must be a non-empty string \(after \$\{ENV_VAR\} expansion\)/],
    [{ tokenSource: { url: 'https://x/', awsSigV4: { service: 's', accessKeyId: 'a', secretAccessKey: 'k' } } }, /awsSigV4.region must be a non-empty string/],
    [{ tokenSource: { url: 'https://x/', awsSigV4: { region: 'r', accessKeyId: 'a', secretAccessKey: 'k' } } }, /awsSigV4.service must be a non-empty string/],
    [{ tokenSource: { url: 'https://x/', awsSigV4: { region: 'r', service: 's', accessKeyId: 'a', secretAccessKey: 'k', key: 1 } } }, /awsSigV4: unknown setting "key"/],
    [{ tokenSource: { url: 'https://x/', awsSigV4: 'yes' } }, /awsSigV4 must be an object/],
    [{ token: 5 }, /auth.token must be a string/],
    [{ token: 'a', header: 'x-token-bin' }, /auth.header must be a gRPC header name/],
    [{ token: 'a', header: 'bad header' }, /auth.header must be a gRPC header name/],
    [{ token: 'a', scheme: 'Bad Scheme' }, /auth.scheme must be a word/],
    ['token', /"auth" must be an object/],
  ];
  for (const [auth, error] of cases) assert.throws(load(auth), error, JSON.stringify(auth));
  assert.throws(load({ tokenSource: { url: 'https://x/?k=${SECRET_Q}', headers: { 'bad name': '${SECRET_Q}' } } }, { SECRET_Q: 'very-secret-value' }), (err) => {
    assert.doesNotMatch(err.message, /very-secret-value/);
    return true;
  });
});

test('a bad auth.tokenSource exits the CLI with code 2', () => {
  const p = tmpConfig({ addr: 'x:1', streams: [validStream], auth: { tokenSource: { url: 'https://x/', refreshSeconds: 'soon' } } });
  const res = spawnSync(process.execPath, [path.join(__dirname, '..', 'src', 'index.js'), '--once'], { env: { ...process.env, CONFIG: p }, encoding: 'utf8' });
  assert.equal(res.status, 2);
  assert.match(res.stdout + res.stderr, /auth.tokenSource.refreshSeconds must be a positive number/);
});

test('unary method from the proto: the settings that apply load, the global minFrames does not apply', () => {
  const cfg = loadConfig(tmpConfig({
    addr: 'x:1',
    minFrames: 3,
    streams: [{
      ...validStream, method: 'GetPrice', request: { symbol: 'X' }, timeoutMs: 3000, maxFirstFrameMs: 1000,
      probesPerRun: 3, expect: { fields: ['price'], range: { price: { min: 0 } } }, freshness: { field: 'ts', maxAgeSeconds: 10 },
    }, {
      ...validStream, name: 's2', method: 'GetPrice', perEndpoint: true,
    }, {
      ...validStream, name: 's3', method: 'GetPrice', transport: 'grpc-web', minFrames: 1,
    }],
  }), {});
  assert.deepEqual(cfg.warnings, []);
  assert.equal(cfg.streams[0].maxGapMs, undefined);
});

test('unary method from the proto: settings for streamed responses, request streams and hold -> exit code 2 naming each', () => {
  const unary = { ...validStream, method: 'GetPrice' };
  const cases = [
    [{ minFrames: 2 }, {}, 'stream "s1": "minFrames" 2 needs a streaming response; GetPrice is unary and returns one response'],
    [{ maxGapMs: 500 }, { minFrames: 3 }, 'stream "s1": "maxGapMs" compares response frames; GetPrice is unary and returns one response'],
    [{ maxGapMs: 500 }, {}, 'stream "s1": "maxGapMs" compares response frames; GetPrice is unary and returns one response'],
    [{ expectedGapMs: 500 }, { minFrames: 3 }, 'stream "s1": "expectedGapMs" compares response frames; GetPrice is unary and returns one response'],
    [{ expect: { changes: ['ts'] } }, { minFrames: 3 }, 'stream "s1": "expect.changes" compares response frames; GetPrice is unary and returns one response'],
    [{ requests: [{}] }, {}, 'stream "s1": "requests" needs a client-streaming or bidirectional method; GetPrice is unary and takes one "request"'],
    [{ teardown: [{}] }, {}, 'stream "s1": "teardown" needs a bidirectional method; GetPrice is unary'],
    [{ hold: { maxSilenceSeconds: 10 } }, {}, 'stream "s1": "hold" needs a server-streaming method; GetPrice is unary'],
  ];
  for (const [extra, top, problem] of cases) {
    let message;
    try {
      loadConfig(tmpConfig({ addr: 'x:1', ...top, streams: [{ ...unary, ...extra }] }), {});
    } catch (err) {
      message = err.message;
    }
    const problems = (message || '').split('\n  - ').slice(1);
    assert.deepEqual(problems, [problem], JSON.stringify(extra));
  }
  // the CLI stops with exit code 2 and the reason
  const run = spawnSync(process.execPath, [path.join(__dirname, '..', 'src', 'index.js'), '--once'], {
    env: { ...process.env, CONFIG: tmpConfig({ addr: 'x:1', streams: [{ ...unary, minFrames: 2 }] }) }, encoding: 'utf8', timeout: 10000,
  });
  assert.equal(run.status, 2);
  assert.match(run.stdout, /"minFrames\\" 2 needs a streaming response; GetPrice is unary/);
});

test('method kinds the proto cannot tell are left to the checks: reflection, a missing method, a proto that does not parse', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-proto-'));
  const broken = path.join(dir, 'broken.proto');
  fs.writeFileSync(broken, 'syntax = "proto3"; service {');
  const load = (stream) => loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...validStream, ...stream }] }), {});
  assert.equal(load({ proto: undefined, reflection: true, method: 'GetPrice', minFrames: 2, hold: { maxSilenceSeconds: 10 } }).streams.length, 1);
  assert.equal(load({ method: 'NoSuchMethod', minFrames: 2 }).streams.length, 1);
  assert.equal(load({ proto: broken, minFrames: 2 }).streams.length, 1);
});

test('a config reload reads the proto again: a method that became unary is caught', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-proto-'));
  const file = path.join(dir, 'p.proto');
  const write = (ret) => fs.writeFileSync(file, `syntax = "proto3"; package p; message M { string a = 1; } service S { rpc Get(M) returns (${ret}); }`);
  const config = tmpConfig({ addr: 'x:1', streams: [{ name: 's', proto: file, package: 'p', service: 'S', method: 'Get', minFrames: 2 }] });
  write('stream M');
  assert.equal(loadConfig(config, {}).streams.length, 1);
  write('M');
  assert.throws(() => loadConfig(config, {}), /"minFrames" 2 needs a streaming response; Get is unary/);
});

test('client-streaming method from the proto: a per-stream minFrames above 1 and hold -> config errors', () => {
  assert.throws(
    () => loadConfig(tmpConfig({ addr: 'x:1', streams: [{ ...validStream, method: 'RecordTicks', minFrames: 3, hold: { maxSilenceSeconds: 5 } }] }), {}),
    (err) => /"minFrames" 3 needs a streaming response; RecordTicks is client-streaming/.test(err.message)
      && /"hold" needs a server-streaming method; RecordTicks is client-streaming/.test(err.message),
  );
});

const scenarioStream = {
  ...validStream,
  name: 's1',
  method: 'WatchAlerts',
  trigger: { method: 'CreateAlert', request: { symbol: 'X', note: '${CHECK_ID} ${TEAM}' } },
  cleanup: { method: 'DeleteAlert', request: { id: '${trigger.id}' }, timeoutMs: 2000 },
  expect: { fields: ['ts'], match: { type: 'created', 'alert.id': '${trigger.id}' } },
};

/** The problems of a config with one stream (none: []). */
function problemsOf(stream, top = {}) {
  try {
    loadConfig(tmpConfig({ addr: 'x:1', ...top, streams: [stream] }), {});
    return [];
  } catch (err) {
    return err.message.split('\n  - ').slice(1);
  }
}

test('trigger and cleanup: a scenario check loads with the settings that work with it', () => {
  const cfg = loadConfig(tmpConfig({
    addr: 'x:1',
    minFrames: 3,
    labels: { team: 'pricing' },
    auth: { token: '${T}' },
    streams: [
      {
        ...scenarioStream, maxFirstFrameMs: 1000, timeoutMs: 3000, probesPerRun: 2, freshness: { field: 'ts', maxAgeSeconds: 10 },
        infoLabels: { id: 'alert.id' },
      },
      {
        ...scenarioStream, name: 's2', perEndpoint: true, minFrames: 1,
        trigger: { ...scenarioStream.trigger, addr: 'y:2', delayMs: 200, service: 'PriceService', package: 'example.v1', proto: PROTO },
      },
      { ...scenarioStream, name: 's3', proto: undefined, reflection: true, cleanup: undefined },
    ],
  }), {});
  assert.deepEqual(cfg.warnings, []);
  assert.equal(cfg.streams[0].maxGapMs, undefined, 'nothing is derived for a scenario check');
});

test('trigger and cleanup: every bad setting and every setting that cannot work with a trigger -> exit code 2 naming it', () => {
  const s = scenarioStream;
  const cases = [
    [{ trigger: 'CreateAlert' }, 'stream "s1": "trigger" must be an object like { "method": "CreateAlert", "request": { ... } }'],
    [{ trigger: { request: {} } }, 'stream "s1": "trigger" needs "method", the name of a unary method'],
    [{ trigger: { ...s.trigger, retries: 3 } }, 'stream "s1": "trigger": unknown setting "retries"'],
    [{ cleanup: { ...s.cleanup, delayMs: 5 } }, 'stream "s1": "cleanup": unknown setting "delayMs"'],
    [{ trigger: { ...s.trigger, request: [] } }, 'stream "s1": trigger.request must be a message (a JSON object)'],
    [{ trigger: { ...s.trigger, addr: '' } }, 'stream "s1": trigger.addr must be a non-empty string'],
    [{ trigger: { ...s.trigger, proto: '/nope.proto' } }, 'stream "s1": trigger.proto file not found: /nope.proto'],
    [{ trigger: { ...s.trigger, delayMs: 0 } }, 'stream "s1": trigger.delayMs must be a positive number, got 0'],
    [{ trigger: { ...s.trigger, delayMs: 3000 }, timeoutMs: 2000 }, 'stream "s1": trigger.delayMs 3000 must be below the 2000 ms check budget ("timeoutMs")'],
    [{ timeoutMs: 800 }, 'stream "s1": trigger.delayMs 1000 (the default) must be below the 800 ms check budget ("timeoutMs")'],
    [{ cleanup: { ...s.cleanup, timeoutMs: -1 } }, 'stream "s1": cleanup.timeoutMs must be a positive number, got -1'],
    [{ trigger: { ...s.trigger, request: { note: '${trigger.id}' } } }, 'stream "s1": trigger.request cannot use ${trigger.id}: the trigger has no response yet'],
    [{ trigger: { method: 'NoSuch' } }, 'stream "s1": "trigger": method "NoSuch" not found in example.v1.PriceService'],
    [{ trigger: { method: 'WatchAlerts' } }, 'stream "s1": "trigger" needs a unary method; WatchAlerts is server-streaming'],
    [{ cleanup: { method: 'RecordTicks' } }, 'stream "s1": "cleanup" needs a unary method; RecordTicks is client-streaming'],
    [{ method: 'GetPrice' }, 'stream "s1": "trigger" needs a server-streaming method; GetPrice is unary'],
    [{ expect: { match: { type: 'created' } } }, 'stream "s1": "trigger" needs an expect.match entry with ${CHECK_ID} or ${trigger.<field>} (like "alert.id": "${trigger.id}") to recognise its frame among the other frames of the stream'],
    [{ expect: { match: { 'alert.id': '/^${trigger.id}$/' } } }, 'stream "s1": expect.match."alert.id" is a regex; ${CHECK_ID} and ${trigger.<field>} go only into plain values'],
    [{ request: { symbol: '${CHECK_ID}' } }, 'stream "s1": "request" cannot use ${CHECK_ID}: placeholders are filled in trigger.request, cleanup.request and expect.match'],
    [{ hold: { maxSilenceSeconds: 5 } }, 'stream "s1": "trigger" cannot be used with "hold": a held subscription has no trigger to recognise frames by'],
    [{ minFrames: 2 }, 'stream "s1": "trigger" cannot be used with "minFrames": the check waits for one matching frame'],
    [{ maxGapMs: 500 }, 'stream "s1": "trigger" cannot be used with "maxGapMs": the check waits for one matching frame and compares no frames'],
    [{ expectedGapMs: 500 }, 'stream "s1": "trigger" cannot be used with "expectedGapMs": the check waits for one matching frame and compares no frames'],
    [{ expect: { ...s.expect, changes: ['ts'] } }, 'stream "s1": "trigger" cannot be used with "expect.changes": the check waits for one matching frame and compares no frames'],
    [{ trigger: undefined, expect: { match: { 'alert.id': 'a-1' } } }, 'stream "s1": "cleanup" needs a "trigger" (it undoes what the trigger made)'],
    [{ trigger: undefined, cleanup: undefined }, 'stream "s1": expect.match."alert.id" uses ${trigger.id}, which only a stream with a "trigger" fills'],
  ];
  for (const [extra, problem] of cases) {
    assert.deepEqual(problemsOf({ ...s, ...extra }), [problem], JSON.stringify(extra));
  }
  // grpc-web: the stream's own grpc-web rules apply too; the trigger names its own
  assert.ok(problemsOf({ ...s, transport: 'grpc-web' }).includes('stream "s1": "trigger" cannot be used with "transport": "grpc-web" is not supported for scenario checks'));
  // requests and teardown: the method's problem and the trigger's
  assert.deepEqual(problemsOf({ ...s, teardown: [{}] }), [
    'stream "s1": "trigger" cannot be used with "teardown": a trigger needs a server-streaming method',
    'stream "s1": "teardown" needs a bidirectional method; WatchAlerts is server-streaming',
  ]);
  // the CLI stops with exit code 2 and the reason
  const run = spawnSync(process.execPath, [path.join(__dirname, '..', 'src', 'index.js'), '--once'], {
    env: { ...process.env, CONFIG: tmpConfig({ addr: 'x:1', streams: [{ ...s, hold: { maxSilenceSeconds: 5 } }] }) }, encoding: 'utf8', timeout: 10000,
  });
  assert.equal(run.status, 2);
  assert.match(run.stdout, /\\"trigger\\" cannot be used with \\"hold\\"/);
});

test('time placeholders: load in trigger.request and cleanup.request; a malformed one or one anywhere else -> exit code 2 naming it', () => {
  const s = scenarioStream;
  const timed = {
    ...s,
    trigger: { ...s.trigger, request: { symbol: 'X', note: '${CHECK_ID} at ${NOW_RFC3339}', expires_at: '${NOW_SECONDS+180}' } },
    cleanup: { ...s.cleanup, request: { id: '${trigger.id}', before: '${NOW_MS-5}' } },
    _note: 'notes may mention ${NOW_SECONDS}',
  };
  const cfg = loadConfig(tmpConfig({ addr: 'x:1', streams: [timed] }), {});
  assert.deepEqual(cfg.warnings, []);
  // an environment variable with such a name is not used there, and the config says so
  const withEnv = loadConfig(tmpConfig({ addr: 'x:1', streams: [timed] }), { NOW_SECONDS: '1', NOW_MS: '2', NOW_RFC3339: 'x' });
  assert.deepEqual(withEnv.warnings, [
    'stream "s1": trigger.request: ${NOW_RFC3339} is the time of the call; the environment variable NOW_RFC3339 is not used there',
    'stream "s1": trigger.request: ${NOW_SECONDS} is the time of the call; the environment variable NOW_SECONDS is not used there',
    'stream "s1": cleanup.request: ${NOW_MS} is the time of the call; the environment variable NOW_MS is not used there',
  ]);
  const where = 'time placeholders are filled only in trigger.request and cleanup.request';
  const cases = [
    [{ trigger: { ...s.trigger, request: { expires_at: '${NOW_SECONDS + 180}' } } },
      'stream "s1": trigger.request: "${NOW_SECONDS + 180}" is not a time placeholder: write ${NOW_SECONDS}, or ${NOW_SECONDS+N} or ${NOW_SECONDS-N} with a whole number of seconds N'],
    [{ cleanup: { ...s.cleanup, request: { id: '${trigger.id}', at: 'x ${NOW_MS+1.5}' } } },
      'stream "s1": cleanup.request: "${NOW_MS+1.5}" is not a time placeholder: write ${NOW_MS}, or ${NOW_MS+N} or ${NOW_MS-N} with a whole number of seconds N'],
    [{ trigger: { ...s.trigger, request: { expires_at: '${NOW_SECONDS+9999999999}' } } },
      'stream "s1": trigger.request: "${NOW_SECONDS+9999999999}": the offset is at most 3153600000 seconds (about 100 years)'],
    [{ request: { since: '${NOW_SECONDS}' } }, `stream "s1": "request.since" cannot use \${NOW_SECONDS}: ${where}`],
    [{ expect: { ...s.expect, match: { ...s.expect.match, 'alert.expires_at': '${NOW_SECONDS+180}' } } },
      `stream "s1": "expect.match.alert.expires_at" cannot use \${NOW_SECONDS+180}: ${where}`],
    [{ expect: { ...s.expect, match: { ...s.expect.match, note: '/^${NOW_MS}/' } } }, `stream "s1": "expect.match.note" cannot use \${NOW_MS}: ${where}`],
    [{ trigger: { ...s.trigger, addr: '${NOW_MS}:1' } }, `stream "s1": "trigger.addr" cannot use \${NOW_MS}: ${where}`],
  ];
  for (const [extra, problem] of cases) {
    assert.deepEqual(problemsOf({ ...s, ...extra }), [problem], JSON.stringify(extra));
  }
  // a stream without a trigger, its requests included, and the top level
  assert.deepEqual(problemsOf({ ...validStream, method: 'WatchPrices', requests: [{ symbol: 'A', at: '${NOW_RFC3339-60}' }] }),
    [`stream "s1": "requests[0].at" cannot use \${NOW_RFC3339-60}: ${where}`]);
  assert.deepEqual(problemsOf(validStream, { auth: { token: '${NOW_SECONDS}' } }), [`"auth.token" cannot use \${NOW_SECONDS}: ${where}`]);
  // the CLI stops with exit code 2 and the reason
  const run = spawnSync(process.execPath, [path.join(__dirname, '..', 'src', 'index.js'), '--once'], {
    env: { ...process.env, CONFIG: tmpConfig({ addr: 'x:1', streams: [{ ...s, request: { since: '${NOW_SECONDS}' } }] }) }, encoding: 'utf8', timeout: 10000,
  });
  assert.equal(run.status, 2);
  assert.match(run.stdout, /\\"request.since\\" cannot use \$\{NOW_SECONDS\}/);
});
