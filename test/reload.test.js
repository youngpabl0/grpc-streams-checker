/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * Config reload: the stream set is swapped only for a valid config, the series
 * of removed streams leave the registry, and the file watch fires once per change.
 */
'use strict';

process.env.LOG_LEVEL = 'silent';

const { test, mock } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { setImmediate, setTimeout: sleep } = require('node:timers/promises');
const checker = require('../src/checker');
const hold = require('../src/hold');
const logger = require('../src/logger');
const metrics = require('../src/metrics');
const { loadConfig } = require('../src/config');
const { runStreams, watchConfig } = require('../src/index');

const PROTO = path.join(__dirname, '..', 'examples', 'price.proto');
const flush = () => setImmediate();

const stream = (name) => ({ name, proto: PROTO, package: 'example.v1', service: 'PriceService', method: 'PriceStream' });

function writeConfig(file, dc, names) {
  fs.writeFileSync(file, JSON.stringify({ addr: 'x:1', dc, streams: names.map(stream) }));
}

// Every exported line of one dc, so tests sharing the registry do not see each other.
async function exported(dc) {
  return (await metrics.register.metrics()).split('\n').filter((l) => l.includes(`dc="${dc}"`));
}
const hasStream = (lines, name) => lines.some((l) => l.includes(`stream="${name}"`));

// A check result that touches every per-stream family, extra-label counters included.
const result = {
  result: 'validation_failed', frames: 3, firstFrameMs: 100, maxGapMs: 10, dataAgeSeconds: 1, code: 'UNAVAILABLE', failedRule: 'fields', error: 'x',
  framesReceived: 9, probes: 3, probesOk: 2,
};

function setup(t, dc, names) {
  mock.timers.enable({ apis: ['setInterval'] });
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-reload-')), 'streams.json');
  writeConfig(file, dc, names);
  const calls = [];
  mock.method(checker, 'checkStream', async (s) => { calls.push(s.name); return result; });
  const runner = runStreams(loadConfig(file), null);
  t.after(() => { runner.stop(); mock.restoreAll(); mock.timers.reset(); });
  return { file, calls, runner };
}

test('a valid reload swaps the stream set, reschedules it and removes the series of dropped streams', async (t) => {
  const { file, calls, runner } = setup(t, 'reload-ok', ['a', 'b']);
  await flush();
  let lines = await exported('reload-ok');
  assert.ok(hasStream(lines, 'a') && hasStream(lines, 'b'));
  assert.ok(lines.some((l) => l.startsWith('grpc_stream_probe_success_ratio') && l.includes('stream="b"')));

  writeConfig(file, 'reload-ok', ['a', 'c']);
  assert.equal(await runner.reload(file), true);
  await flush();
  calls.length = 0;
  mock.timers.tick(30000);
  await flush();
  assert.deepEqual(calls.sort(), ['a', 'c']); // b is no longer scheduled

  lines = await exported('reload-ok');
  assert.equal(hasStream(lines, 'b'), false); // gauges, counters with extra labels, histogram buckets
  assert.ok(hasStream(lines, 'a') && hasStream(lines, 'c'));
  assert.ok(lines.some((l) => l.startsWith('grpc_stream_first_frame_duration_seconds_bucket') && l.includes('stream="a"')));
  // the stream added by the reload starts its counters at 0
  assert.ok(lines.some((l) => l.startsWith('grpc_stream_check_total') && l.includes('stream="c"') && l.includes('result="timeout"') && l.endsWith(' 0')));
});

test('a reload logs the warnings of the new config', async (t) => {
  const { file, runner } = setup(t, 'reload-warn', ['a']);
  const warnings = [];
  mock.method(logger, 'warn', (obj, msg) => warnings.push([msg, obj.warning]));
  fs.writeFileSync(file, JSON.stringify({ addr: 'x:1', dc: 'reload-warn', streams: [{ ...stream('a'), timeoutMs: 8000 }] }));
  assert.equal(await runner.reload(file), true);
  assert.deepEqual(warnings.filter(([msg]) => msg === 'config warning'), [
    ['config warning', 'stream "a": "timeoutMs" 8000 with no "maxFirstFrameMs": a first frame up to 8000 ms late passes unnoticed; set "maxFirstFrameMs" or "expectedGapMs"'],
  ]);
});

test('a stream whose labels change loses its old series', async (t) => {
  const { file, runner } = setup(t, 'reload-dc-old', ['a']);
  await flush();
  writeConfig(file, 'reload-dc-new', ['a']);
  assert.equal(await runner.reload(file), true);
  await flush();
  assert.deepEqual(await exported('reload-dc-old'), []); // lastRun of the old dc too
  assert.ok(hasStream(await exported('reload-dc-new'), 'a'));
});

test('an invalid config is rejected: the old streams keep running and the process does not exit', async (t) => {
  const { file, calls, runner } = setup(t, 'reload-bad', ['a']);
  mock.method(process, 'exit', () => { throw new Error('process.exit called'); });
  await flush();

  fs.writeFileSync(file, '{"streams": [');
  assert.equal(await runner.reload(file), false);
  writeConfig(file, 'reload-bad', []); // valid JSON, but no streams
  assert.equal(await runner.reload(file), false);

  calls.length = 0;
  mock.timers.tick(30000);
  await flush();
  assert.deepEqual(calls, ['a']);
  assert.ok(hasStream(await exported('reload-bad'), 'a'));
});

test('a check in flight for a removed stream does not bring its series back', async (t) => {
  const { file, runner } = setup(t, 'reload-inflight', ['a', 'slow']);
  let finishSlow;
  checker.checkStream.mock.mockImplementation(async (s) => {
    if (s.name === 'slow') await new Promise((resolve) => { finishSlow = resolve; });
    return result;
  });
  // the first checks ran before the new implementation: let them land, then start a slow one
  await flush();
  mock.timers.tick(30000);
  await flush();
  assert.ok(finishSlow);

  writeConfig(file, 'reload-inflight', ['a']);
  assert.equal(await runner.reload(file), true);
  assert.equal(hasStream(await exported('reload-inflight'), 'slow'), false);

  finishSlow();
  await flush();
  assert.equal(hasStream(await exported('reload-inflight'), 'slow'), false);
});

// fs.watchFile polls on real time; a short interval keeps these tests fast.
const POLL_MS = 50;

async function watchOnce(t, change) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-watch-'));
  const { file, prepare } = change(dir);
  prepare();
  let calls = 0;
  let changed;
  const fired = new Promise((resolve) => { changed = resolve; });
  const stop = watchConfig(file, () => { calls += 1; changed(); }, POLL_MS);
  t.after(stop);
  await sleep(POLL_MS * 4); // let the first poll take its baseline
  change(dir).apply();
  await Promise.race([fired, sleep(5000)]);
  await sleep(POLL_MS * 8); // nothing more may follow
  assert.equal(calls, 1);
}

test('file watch: a file replaced by rename triggers one reload', (t) => watchOnce(t, (dir) => {
  const file = path.join(dir, 'streams.json');
  return {
    file,
    prepare: () => fs.writeFileSync(file, '{}'),
    apply: () => {
      fs.writeFileSync(`${file}.tmp`, '{"changed": true}');
      fs.renameSync(`${file}.tmp`, file);
    },
  };
}));

test('file watch: two quick writes in place trigger one reload', (t) => watchOnce(t, (dir) => {
  const file = path.join(dir, 'streams.json');
  return {
    file,
    prepare: () => fs.writeFileSync(file, '{}'),
    apply: () => {
      fs.writeFileSync(file, '{"a": 1}');
      fs.writeFileSync(file, '{"a": 12}');
    },
  };
}));

test('file watch: a Kubernetes ConfigMap symlink swap triggers one reload', (t) => watchOnce(t, (dir) => {
  // the kubelet layout: streams.json -> ..data/streams.json, ..data -> ..<timestamp>
  const file = path.join(dir, 'streams.json');
  return {
    file,
    prepare: () => {
      fs.mkdirSync(path.join(dir, '..v1'));
      fs.writeFileSync(path.join(dir, '..v1', 'streams.json'), '{}');
      fs.symlinkSync('..v1', path.join(dir, '..data'));
      fs.symlinkSync(path.join('..data', 'streams.json'), file);
    },
    apply: () => {
      fs.mkdirSync(path.join(dir, '..v2'));
      fs.writeFileSync(path.join(dir, '..v2', 'streams.json'), '{"changed": true}');
      fs.symlinkSync('..v2', path.join(dir, '..data_tmp'));
      fs.renameSync(path.join(dir, '..data_tmp'), path.join(dir, '..data'));
      fs.rmSync(path.join(dir, '..v1'), { recursive: true });
    },
  };
}));

test('holds: kept over a reload when unchanged, else stopped with their series removed; stop() ends them all', async (t) => {
  mock.timers.enable({ apis: ['setInterval'] });
  const dc = 'reload-hold';
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-reload-')), 'streams.json');
  const write = (streams) => fs.writeFileSync(file, JSON.stringify({ addr: 'x:1', dc, streams }));
  const held = (name, maxSilenceSeconds = 10) => ({ ...stream(name), hold: { maxSilenceSeconds } });
  mock.method(checker, 'checkStream', async () => result);
  const started = [];
  const stopped = [];
  const emit = {};
  mock.method(hold, 'startHold', (s, opts, onEvent) => {
    started.push(s.name);
    emit[s.name] = onEvent;
    return () => stopped.push(s.name);
  });
  write([held('a'), held('b'), held('c'), stream('plain')]);
  const runner = runStreams(loadConfig(file), null);
  t.after(() => { runner.stop(); mock.restoreAll(); mock.timers.reset(); });
  assert.deepEqual(started, ['a', 'b', 'c']);

  const value = async (name, stream, extra = '') => {
    const line = (await exported(dc)).find((l) => l.startsWith(`${name}{`) && l.includes(`stream="${stream}"`) && l.includes(extra));
    return line === undefined ? undefined : Number(line.split(' ').at(-1));
  };
  for (const reason of ['silence', 'ended', 'error']) {
    assert.equal(await value('grpc_stream_hold_resets_total', 'a', `reason="${reason}"`), 0, reason);
  }
  assert.equal(await value('grpc_stream_hold_frames_total', 'a'), 0);
  assert.equal(await value('grpc_stream_hold_last_frame_timestamp_seconds', 'a'), undefined, 'absent until the first frame');
  assert.equal(await value('grpc_stream_hold_consecutive_failures', 'a'), 0);

  // attempts with no frame are no resets; the gauge counts them in a row, the first frame sets it back to 0
  for (const failures of [1, 2, 3]) emit.c({ type: 'retry', failures, code: 'UNAVAILABLE', error: 'down', delayMs: 1000 });
  assert.equal(await value('grpc_stream_hold_consecutive_failures', 'c'), 3);
  assert.equal(await value('grpc_stream_hold_resets_total', 'c', 'reason="error"'), 0);
  emit.c({ type: 'delivering' });
  assert.equal(await value('grpc_stream_hold_consecutive_failures', 'c'), 0);

  emit.a({ type: 'delivering' });
  emit.a({ type: 'frame', time: 1700000000500 });
  emit.a({ type: 'frame', time: 1700000001000 });
  emit.a({ type: 'reset', reason: 'error', code: 'UNAVAILABLE', error: 'reset', ageSeconds: 2.5, frames: 2 });
  emit.a({ type: 'retry', failures: 1, code: 'UNAVAILABLE', error: 'down', delayMs: 1000 });
  emit.b({ type: 'reset', reason: 'silence', code: null, error: 'quiet', ageSeconds: 14, frames: 3 });
  assert.equal(await value('grpc_stream_hold_resets_total', 'a', 'reason="error"'), 1);
  assert.equal(await value('grpc_stream_hold_resets_total', 'a', 'reason="silence"'), 0);
  assert.equal(await value('grpc_stream_hold_consecutive_failures', 'a'), 1);
  emit.b({ type: 'retry', failures: 1, code: 'UNAVAILABLE', error: 'down', delayMs: 1000 });
  assert.equal(await value('grpc_stream_hold_frames_total', 'a'), 2);
  assert.equal(await value('grpc_stream_hold_frames_total', 'a'), 2, 'collecting twice adds nothing');
  assert.equal(await value('grpc_stream_hold_last_frame_timestamp_seconds', 'a'), 1700000001);
  assert.equal(await value('grpc_stream_hold_duration_seconds_bucket', 'a', 'le="2"'), 0);
  assert.equal(await value('grpc_stream_hold_duration_seconds_bucket', 'a', 'le="5"'), 1);
  assert.equal(await value('grpc_stream_hold_resets_total', 'plain'), undefined, 'no hold, no hold series');

  // a unchanged, b changed, c removed, d added
  write([held('a'), held('b', 20), stream('plain'), held('d')]);
  assert.equal(await runner.reload(file), true);
  assert.deepEqual(started, ['a', 'b', 'c', 'b', 'd']);
  assert.deepEqual(stopped, ['b', 'c']);
  assert.equal(await value('grpc_stream_hold_resets_total', 'a', 'reason="error"'), 1, 'a kept its hold and its series');
  assert.equal(await value('grpc_stream_hold_resets_total', 'b', 'reason="silence"'), 0, 'b started again from 0');
  assert.equal(await value('grpc_stream_hold_duration_seconds_count', 'b'), undefined);
  assert.equal(await value('grpc_stream_hold_consecutive_failures', 'b'), 0, 'b started again from 0');
  assert.equal(await value('grpc_stream_hold_consecutive_failures', 'a'), 1, 'a kept its gauge');
  assert.equal((await exported(dc)).some((l) => l.startsWith('grpc_stream_hold') && l.includes('stream="c"')), false);
  assert.equal(await value('grpc_stream_hold_frames_total', 'd'), 0);

  // a removed stream without a hold change: the whole stream goes, its hold too
  write([held('b', 20), stream('plain'), held('d')]);
  assert.equal(await runner.reload(file), true);
  assert.deepEqual(stopped, ['b', 'c', 'a']);
  assert.equal((await exported(dc)).some((l) => l.includes('stream="a"')), false);

  runner.stop();
  assert.deepEqual(stopped.sort(), ['a', 'b', 'b', 'c', 'd']);
  assert.equal(started.length, 5, 'stop() starts nothing');
});

test('holds: invalid held frames counted by rule, one log line per run of them, series removed on reload', async (t) => {
  mock.timers.enable({ apis: ['setInterval'] });
  const dc = 'reload-hold-invalid';
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-reload-')), 'streams.json');
  const expect = { fields: ['symbol'], range: { price: { min: 0 } } };
  const write = (streams) => fs.writeFileSync(file, JSON.stringify({ addr: 'x:1', dc, streams }));
  write([{ ...stream('v'), hold: { maxSilenceSeconds: 10 }, expect }, { ...stream('n'), hold: { maxSilenceSeconds: 10 } }]);
  mock.method(checker, 'checkStream', async () => result);
  const emit = {};
  mock.method(hold, 'startHold', (s, opts, onEvent) => { emit[s.name] = onEvent; return () => {}; });
  const warnings = [];
  mock.method(logger, 'warn', (obj, msg) => warnings.push([msg, obj.rule, obj.error]));
  const runner = runStreams(loadConfig(file), null);
  t.after(() => { runner.stop(); mock.restoreAll(); mock.timers.reset(); });

  const invalid = async (name) => Object.fromEntries((await exported(dc))
    .filter((l) => l.startsWith('grpc_stream_hold_invalid_frames_total{') && l.includes(`stream="${name}"`))
    .map((l) => [l.match(/rule="([^"]+)"/)[1], Number(l.split(' ').at(-1))]));
  assert.deepEqual(await invalid('v'), { missing_field: 0, out_of_range: 0 }, 'the rules of its expect start at 0');
  assert.deepEqual(await invalid('n'), {}, 'no expect, no series');

  const frame = (rule) => emit.v({
    type: 'frame', time: Date.now(), rule, error: rule && `${rule} detail`,
  });
  for (const rule of [null, 'missing_field', 'missing_field', 'out_of_range', null, 'out_of_range', null]) frame(rule);
  assert.deepEqual(await invalid('v'), { missing_field: 2, out_of_range: 2 });
  assert.deepEqual(await invalid('v'), { missing_field: 2, out_of_range: 2 }, 'collecting twice adds nothing');
  const framesLine = (await exported(dc)).find((l) => l.startsWith('grpc_stream_hold_frames_total{') && l.includes('stream="v"'));
  assert.equal(Number(framesLine.split(' ').at(-1)), 7, 'invalid frames are frames too');
  assert.deepEqual(warnings.filter(([msg]) => msg === 'held stream frame failed validation'), [
    ['held stream frame failed validation', 'missing_field', 'missing_field detail'],
    ['held stream frame failed validation', 'out_of_range', 'out_of_range detail'],
  ], 'one line for each run of invalid frames, naming its first rule');

  write([{ ...stream('n'), hold: { maxSilenceSeconds: 10 } }]);
  assert.equal(await runner.reload(file), true);
  assert.deepEqual(await invalid('v'), {}, 'removed with the stream');
});

test('holds: --only narrows the holds like the checks', (t) => {
  mock.timers.enable({ apis: ['setInterval'] });
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-reload-')), 'streams.json');
  const held = (name) => ({ ...stream(name), hold: { maxSilenceSeconds: 10 } });
  fs.writeFileSync(file, JSON.stringify({ addr: 'x:1', dc: 'reload-hold-only', streams: [held('a'), held('b')] }));
  mock.method(checker, 'checkStream', async () => result);
  const started = [];
  mock.method(hold, 'startHold', (s) => { started.push(s.name); return () => {}; });
  const runner = runStreams(loadConfig(file), new Set(['b']));
  t.after(() => { runner.stop(); mock.restoreAll(); mock.timers.reset(); });
  assert.deepEqual(started, ['b']);
});

test('perEndpoint over reloads: a removed stream loses its endpoint series, turning it off or on swaps the kind of series, holds stay', async (t) => {
  mock.timers.enable({ apis: ['setInterval'] });
  const dc = 'reload-endpoints';
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-reload-')), 'streams.json');
  const write = (streams) => fs.writeFileSync(file, JSON.stringify({ addr: 'pool:1', dc, streams }));
  const pool = (name, perEndpoint = true) => ({ ...stream(name), perEndpoint, hold: { maxSilenceSeconds: 10 } });
  mock.method(checker, 'checkStream', async () => result);
  mock.method(checker, 'resolveEndpoints', async () => ['10.0.0.1:1', '10.0.0.2:1']);
  mock.method(hold, 'startHold', () => () => {});
  write([pool('p'), pool('q'), stream('plain')]);
  const runner = runStreams(loadConfig(file), null);
  t.after(() => { runner.stop(); mock.restoreAll(); mock.timers.reset(); });
  await flush();

  // the endpoints of one stream in the check families, "" for its series without endpoint
  const kinds = async (name) => [...new Set((await exported(dc))
    .filter((l) => /^grpc_stream_(up|check_total|frames_total)\{/.test(l) && l.includes(`stream="${name}"`))
    .map((l) => (l.match(/endpoint="([^"]+)"/) || [null, ''])[1]))].sort();
  const holdSeries = async (name) => (await exported(dc)).some((l) => l.startsWith('grpc_stream_hold_frames_total{') && l.includes(`stream="${name}"`));
  assert.deepEqual(await kinds('p'), ['10.0.0.1:1', '10.0.0.2:1']);
  assert.deepEqual(await kinds('plain'), ['']);
  assert.ok(await holdSeries('p'), 'the hold of a perEndpoint stream keeps its series without endpoint');

  // p removed, q turned off, plain turned on
  write([pool('q', false), { ...stream('plain'), perEndpoint: true }]);
  assert.equal(await runner.reload(file), true);
  await flush();
  assert.deepEqual(await kinds('p'), [], 'p removed with every endpoint');
  assert.equal(await holdSeries('p'), false);
  assert.deepEqual(await kinds('q'), [''], 'q is checked through the name again');
  assert.ok(await holdSeries('q'), 'q kept its hold series');
  assert.deepEqual(await kinds('plain'), ['10.0.0.1:1', '10.0.0.2:1'], 'plain lost its series without endpoint');
});
