/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * probesPerRun: one run makes several calls of a stream at once, each on its
 * own connection, and is ok only if every call is. The "replicas" are one
 * in-process server whose every third call stays silent, the way one broken
 * replica of three behaves behind a round-robin balancer.
 */
'use strict';

const { test, before, after, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const { checkStream, mergeProbes } = require('../src/checker');
const metrics = require('../src/metrics');
const { LOADER_OPTS } = require('../src/reflection');

const PROTO = path.join(__dirname, '..', 'examples', 'price.proto');
const proto = grpc.loadPackageDefinition(protoLoader.loadSync(PROTO, LOADER_OPTS));

let server;
let addr;
let calls = 0; // calls of symbol REPLICAS since the last reset
let healthy = false; // REPLICAS: true = no silent replica
const peers = [];

function priceStream(call) {
  const { symbol } = call.request;
  if (symbol === 'PEER') peers.push(call.getPeer());
  if (symbol === 'REPLICAS') {
    calls += 1;
    if (!healthy && calls % 3 === 0) return; // the broken replica: stream open, no frames
  }
  const timer = setInterval(() => call.write({ symbol, price: 1, ts: Date.now() }), 20);
  call.on('cancelled', () => clearInterval(timer));
  call.on('error', () => clearInterval(timer));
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

beforeEach(() => {
  calls = 0;
  healthy = false;
  peers.length = 0;
});

const streamDef = (symbol, extra = {}) => ({
  name: 'probes', proto: PROTO, package: 'example.v1', service: 'PriceService', method: 'PriceStream',
  request: { symbol }, ...extra,
});
// 800 ms is ample for a frame every 20 ms and keeps a silent probe's timeout short.
const opts = { addr: '', tls: false, timeoutMs: 800, minFrames: 2 };
const run = (def) => checkStream(def, { ...opts, addr });

const labels = (stream) => ({ stream, method: 'PriceStream', addr: 'x:1', dc: 'probes' });
async function ratio(stream) {
  const values = (await metrics.probeSuccessRatio.get()).values.filter((v) => v.labels.stream === stream);
  return values.map((v) => v.value);
}

test('one probe per run lands on the broken replica in one run of three', async () => {
  const results = [];
  for (let i = 0; i < 9; i += 1) {
    const out = await run(streamDef('REPLICAS'));
    results.push(out.result);
    assert.equal(out.probes, undefined, 'a single probe adds no probe fields');
    metrics.recordCheck(labels('single'), out);
  }
  assert.deepEqual(results.filter((r) => r !== 'ok'), ['timeout', 'timeout', 'timeout']);
  assert.deepEqual(await ratio('single'), [], 'no ratio series for probesPerRun 1');
});

test('three probes per run fail every run and the ratio shows two of three ok', async () => {
  for (let i = 0; i < 4; i += 1) {
    const out = await run(streamDef('REPLICAS', { probesPerRun: 3 }));
    assert.equal(out.result, 'timeout');
    assert.deepEqual([out.probes, out.probesOk], [3, 2]);
    assert.equal(out.frames, 0, 'the silent probe got no frame');
    assert.ok(out.framesReceived >= 4, `framesReceived=${out.framesReceived}`);
    metrics.recordCheck(labels('three'), out);
    assert.deepEqual(await ratio('three'), [2 / 3]);
  }
  assert.equal(calls, 12);
});

test('six probes per run: two of six silent, ratio 4/6', async () => {
  const out = await run(streamDef('REPLICAS', { probesPerRun: 6 }));
  assert.equal(out.result, 'timeout');
  assert.deepEqual([out.probes, out.probesOk], [6, 4]);
  metrics.recordCheck(labels('six'), out);
  assert.deepEqual(await ratio('six'), [4 / 6]);
});

test('all replicas healthy: the run is ok and the ratio is 1', async () => {
  healthy = true;
  const out = await run(streamDef('REPLICAS', { probesPerRun: 3 }));
  assert.equal(out.result, 'ok');
  assert.deepEqual([out.probes, out.probesOk, out.frames], [3, 3, 2]);
  assert.ok(out.firstFrameMs > 0 && out.maxGapMs > 0);
  metrics.recordCheck(labels('healthy'), out);
  assert.deepEqual(await ratio('healthy'), [1]);

  // the same stream back at one probe drops the ratio series
  metrics.recordCheck(labels('healthy'), await run(streamDef('REPLICAS')));
  assert.deepEqual(await ratio('healthy'), []);
});

test('every probe has its own connection; separate clients without the option share one', async () => {
  await run(streamDef('PEER', { probesPerRun: 4 }));
  assert.equal(peers.length, 4);
  assert.equal(new Set(peers).size, 4, `peers: ${peers.join(' ')}`);

  // What the option prevents: four clients of the same target through the global
  // subchannel pool of grpc-js reach the server over one connection.
  peers.length = 0;
  await Promise.all([1, 2, 3, 4].map(() => run(streamDef('PEER'))));
  assert.equal(peers.length, 4);
  assert.equal(new Set(peers).size, 1, `peers: ${peers.join(' ')}`);
});

test('a schema that cannot load fails every probe', async () => {
  const out = await run({ ...streamDef('OK', { probesPerRun: 3 }), service: 'NoSuchService' });
  assert.equal(out.result, 'error');
  assert.deepEqual([out.probes, out.probesOk], [3, 0]);
});

const probe = (over) => ({
  result: 'ok', firstFrameMs: 100, maxGapMs: 50, frames: 3, code: null, error: null, failedRule: null, dataAgeSeconds: null, ...over,
});

test('mergeProbes: a single probe passes through unchanged', () => {
  const one = probe();
  assert.equal(mergeProbes([one]), one);
});

test('mergeProbes: the first failed probe decides result, code, error and rule; measurements merge', () => {
  const out = mergeProbes([
    probe({ firstFrameMs: 80, maxGapMs: 30, dataAgeSeconds: 2 }),
    probe({ result: 'validation_failed', frames: 1, firstFrameMs: 120, maxGapMs: 0, error: 'bad symbol', failedRule: 'mismatch', dataAgeSeconds: 5 }),
    probe({ result: 'error', frames: 0, firstFrameMs: 0, maxGapMs: 0, code: 'UNAVAILABLE', error: 'down' }),
    probe({ firstFrameMs: 90, maxGapMs: 70 }),
  ]);
  assert.deepEqual(out, {
    result: 'validation_failed', code: null, error: 'bad symbol', failedRule: 'mismatch',
    firstFrameMs: 120, maxGapMs: 70, frames: 0, framesReceived: 7, dataAgeSeconds: 5, probes: 4, probesOk: 2,
  });
});

test('mergeProbes: all ok, all failed, nothing measured', () => {
  const ok = mergeProbes([probe(), probe({ frames: 2, firstFrameMs: 150 })]);
  assert.deepEqual([ok.result, ok.frames, ok.firstFrameMs, ok.probesOk, ok.dataAgeSeconds], ['ok', 2, 150, 2, null]);

  const silent = probe({ result: 'timeout', frames: 0, firstFrameMs: 0, maxGapMs: 0, error: 'no frame within 800ms' });
  const down = mergeProbes([silent, { ...silent, result: 'error', code: 'UNAVAILABLE', error: 'down' }]);
  assert.deepEqual(down, {
    ...silent, framesReceived: 0, probes: 2, probesOk: 0,
  });
});

test('a merged run feeds the histogram and the gap gauge only when every probe measured them', async () => {
  const l = labels('merged');
  const count = async () => ((await metrics.firstFrameSeconds.get()).values
    .find((v) => v.labels.stream === 'merged' && v.metricName === 'grpc_stream_first_frame_duration_seconds_count') || { value: 0 }).value;
  const gaps = async () => (await metrics.maxInterFrameMs.get()).values.filter((v) => v.labels.stream === 'merged').map((v) => v.value);
  const sum = async () => (await metrics.firstFrameSeconds.get()).values
    .find((v) => v.labels.stream === 'merged' && v.metricName === 'grpc_stream_first_frame_duration_seconds_sum').value;

  metrics.recordCheck(l, mergeProbes([probe({ firstFrameMs: 100 }), probe({ firstFrameMs: 400, maxGapMs: 90 })]));
  assert.equal(await count(), 1, 'one observation per run');
  assert.equal(await sum(), 0.4, 'the slowest probe');
  assert.deepEqual(await gaps(), [90]);

  const silent = probe({ result: 'timeout', frames: 0, firstFrameMs: 0, maxGapMs: 0 });
  metrics.recordCheck(l, mergeProbes([probe(), silent]));
  assert.equal(await count(), 1, 'a probe without a frame: no first-frame observation');
  assert.deepEqual(await gaps(), []);
  const frames = (await metrics.framesTotal.get()).values.find((v) => v.labels.stream === 'merged').value;
  assert.equal(frames, 3 + 3 + 3, 'frames_total counts the frames of every probe');
});
