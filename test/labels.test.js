/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * Custom labels: "labels" on every per-stream series and "infoLabels" on the
 * one info series of a stream; their validation, and what config reloads
 * leave in the registry.
 */
'use strict';

process.env.LOG_LEVEL = 'silent';

const { test, mock } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const { setImmediate } = require('node:timers/promises');
const checker = require('../src/checker');
const hold = require('../src/hold');
const logger = require('../src/logger');
const metrics = require('../src/metrics');
const webhook = require('../src/webhook');
const { loadConfig } = require('../src/config');
const { infoValues, MAX_INFO_VALUE_LENGTH } = require('../src/validate');
const { runStreams } = require('../src/index');

const PROTO = path.join(__dirname, '..', 'examples', 'price.proto');
const flush = () => setImmediate();
const stream = (name, extra = {}) => ({
  name, proto: PROTO, package: 'example.v1', service: 'PriceService', method: 'PriceStream', ...extra,
});

function tmpConfig(obj) {
  const p = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-labels-')), 'streams.json');
  fs.writeFileSync(p, JSON.stringify(obj));
  return p;
}
const load = (obj) => loadConfig(tmpConfig({ addr: 'x:1', ...obj }), {});

test('config: default labels, the stream\'s own over them, sorted; the label names of the whole config', () => {
  const cfg = load({
    labels: { team: 'core', env: 'prod' },
    streams: [
      stream('a'),
      stream('b', { labels: { team: 'payments', tier: '1' }, infoLabels: { node: 'meta.node' } }),
      stream('c', { labels: { team: '' } }),
    ],
  });
  assert.deepEqual(cfg.streams.map((s) => s.labels), [
    { env: 'prod', team: 'core' },
    { env: 'prod', team: 'payments', tier: '1' },
    { env: 'prod', team: '' },
  ]);
  assert.deepEqual(Object.keys(cfg.streams[1].labels), ['env', 'team', 'tier']);
  assert.deepEqual(cfg.labelNames, ['env', 'team', 'tier']);
  assert.deepEqual(cfg.infoLabelNames, ['node']);
  assert.deepEqual(load({ streams: [stream('a')] }).labelNames, []);
});

test('config: bad label names and values are rejected, naming the stream', () => {
  const problems = (obj) => {
    try { load(obj); } catch (err) { return err.message; }
    return '';
  };
  const cases = [
    [{ labels: { '1team': 'x' }, streams: [stream('a')] }, /"labels": "1team" is not a label name/],
    [{ labels: ['team'], streams: [stream('a')] }, /"labels" must be an object of label names to string values/],
    [{ streams: [stream('a', { labels: { __team: 'x' } })] }, /stream "a": "labels": "__team" is not a label name/],
    [{ streams: [stream('a', { labels: { 'te-am': 'x' } })] }, /stream "a": "labels": "te-am" is not a label name/],
    [{ streams: [stream('a', { labels: { team: 7 } })] }, /stream "a": "labels" must be an object of label names to string values/],
    [{ streams: [stream('a', { labels: { job: 'x' } })] }, /stream "a": "labels": "job" is taken by the checker or by the Prometheus scrape/],
    [{ streams: [stream('a', { labels: { instance: 'x' } })] }, /"instance" is taken/],
    [{ streams: [stream('a', { labels: { endpoint: 'x' } })] }, /"endpoint" is taken/],
    [{ streams: [stream('a', { labels: { le: 'x' } })] }, /"le" is taken/],
    [{ streams: [stream('a', { infoLabels: { result: 'symbol' } })] }, /stream "a": "infoLabels": "result" is taken/],
    [{ streams: [stream('a', { infoLabels: { node: '' } })] }, /stream "a": "infoLabels" must be an object of label names to field paths/],
    [{ streams: [stream('a', { labels: { node: 'x' } }), stream('b', { infoLabels: { node: 'meta.node' } })] },
      /stream "b": "infoLabels" "node" also used in "labels"/],
  ];
  for (const [obj, re] of cases) assert.match(problems(obj), re, JSON.stringify(obj));

  const many = Object.fromEntries(Array.from({ length: 11 }, (_, i) => [`l${i}`, 'x']));
  assert.match(problems({ streams: [stream('a', { labels: many })] }), /"labels" use 11 label names over all streams, at most 10/);
  const split = [stream('a', { labels: Object.fromEntries(Object.entries(many).slice(0, 6)) }), stream('b', { labels: Object.fromEntries(Object.entries(many).slice(5)) })];
  assert.match(problems({ streams: split }), /"labels" use 11 label names/, 'the cap counts the names of all streams together');
  assert.doesNotThrow(() => load({ streams: [stream('a', { labels: Object.fromEntries(Object.entries(many).slice(1)) })] }));
});

test('config: a bad label exits with code 2 and names the setting', () => {
  const file = tmpConfig({ addr: 'x:1', streams: [stream('a', { labels: { job: 'x' } })] });
  const run = spawnSync(process.execPath, [path.join(__dirname, '..', 'src', 'index.js'), '--once'], {
    env: { ...process.env, CONFIG: file, LOG_LEVEL: 'error' }, encoding: 'utf8',
  });
  assert.equal(run.status, 2);
  assert.match(run.stdout + run.stderr, /stream \\"a\\": \\"labels\\": \\"job\\" is taken/);
});

test('infoValues: strings of the fields, "" for a missing one, JSON for a message, base64 for bytes, cut to the limit', () => {
  const frame = {
    v: 'v1.2.3', n: 42, flag: false, meta: { node: 'n-1', tags: ['a', 'b'] }, blob: Buffer.from('hi'), long: 'x'.repeat(300),
  };
  assert.deepEqual(infoValues(frame, {
    version: 'v', count: 'n', flag: 'flag', node: 'meta.node', tags: 'meta.tags', meta: 'meta', blob: 'blob', missing: 'nope.deeper', long: 'long',
  }), {
    version: 'v1.2.3', count: '42', flag: 'false', node: 'n-1', tags: '["a","b"]', meta: '{"node":"n-1","tags":["a","b"]}', blob: 'aGk=', missing: '', long: 'x'.repeat(MAX_INFO_VALUE_LENGTH),
  });
  assert.equal(MAX_INFO_VALUE_LENGTH, 100);
});

// --- runStreams with the check mocked -----------------------------------------

async function exported(dc, prefix = 'grpc_stream_') {
  return (await metrics.register.metrics()).split('\n').filter((l) => l.startsWith(prefix) && l.includes(`dc="${dc}"`));
}
const linesOf = (lines, name) => lines.filter((l) => l.includes(`stream="${name}"`));

function setup(t, dc, streams, out = () => ({})) {
  mock.timers.enable({ apis: ['setInterval'] });
  const file = tmpConfig({ addr: 'pool:1', dc, streams });
  const ok = (s, opts) => ({
    result: 'ok', frames: 3, firstFrameMs: 10, maxGapMs: 5, code: null, error: null, failedRule: null, dataAgeSeconds: null, ...out(s, opts),
  });
  mock.method(checker, 'checkStream', async (s, opts) => ok(s, opts));
  mock.method(checker, 'resolveEndpoints', async () => ['10.0.0.1:1', '10.0.0.2:1']);
  const started = [];
  const emit = {};
  mock.method(hold, 'startHold', (s, opts, onEvent) => { started.push(s.name); emit[s.name] = onEvent; return () => {}; });
  const runner = runStreams(loadConfig(file), null);
  t.after(() => { runner.stop(); mock.restoreAll(); mock.timers.reset(); metrics.useLabelNames([], []); });
  const write = (body) => fs.writeFileSync(file, JSON.stringify({ addr: 'pool:1', dc, ...body }));
  const runChecks = async () => { mock.timers.tick(30000); await flush(); await flush(); };
  return {
    file, runner, write, started, emit, runChecks,
  };
}

test('labels are on every per-stream series of their stream (check, hold, endpoint), absent on the others', async (t) => {
  const dc = 'labels-series';
  const { emit } = setup(t, dc, [
    stream('a', { labels: { team: 'payments' }, hold: { maxSilenceSeconds: 10 } }),
    stream('p', { labels: { team: 'search' }, perEndpoint: true }),
    stream('plain'),
  ]);
  await flush();
  await flush();
  emit.a({ type: 'frame', time: 1700000000000 });
  const lines = await exported(dc);
  const a = linesOf(lines, 'a');
  for (const family of ['grpc_stream_up{', 'grpc_stream_check_total{', 'grpc_stream_first_frame_duration_seconds_bucket{',
    'grpc_stream_hold_resets_total{', 'grpc_stream_hold_frames_total{', 'grpc_stream_hold_last_frame_timestamp_seconds{', 'grpc_stream_hold_consecutive_failures{']) {
    assert.ok(a.some((l) => l.startsWith(family)), family);
    assert.ok(a.filter((l) => l.startsWith(family)).every((l) => l.includes('team="payments"')), family);
  }
  const p = linesOf(lines, 'p').filter((l) => l.startsWith('grpc_stream_up{'));
  assert.deepEqual(p.map((l) => l.match(/endpoint="([^"]+)"/)[1]), ['10.0.0.1:1', '10.0.0.2:1']);
  assert.ok(p.every((l) => l.includes('team="search"')));
  assert.ok(linesOf(lines, 'plain').length > 0);
  assert.ok(linesOf(lines, 'plain').every((l) => !l.includes('team=')), 'a stream without the label leaves it out');
  assert.equal((await exported(dc, 'grpc_stream_last_run')).some((l) => l.includes('team=')), false, 'not on the run series');
});

test('the info series: one per stream and endpoint, replaced when a value changes, kept on a failed check', async (t) => {
  const dc = 'labels-info';
  let n = 0;
  let fail = false;
  const { runChecks } = setup(t, dc, [
    stream('i', { labels: { team: 'core' }, infoLabels: { node: 'server' } }),
    stream('p', { infoLabels: { node: 'server' }, perEndpoint: true }),
    stream('plain'),
  ], (s, opts) => {
    if (fail && s.name === 'i') return { result: 'timeout', frames: 0, info: undefined };
    if (!s.infoLabels) return {};
    return { info: { node: s.name === 'p' ? `n-${opts.endpoint}` : `n-${n}` } };
  });
  await flush();
  await flush();
  const info = async () => (await exported(dc, 'grpc_stream_last_frame_info{')).map((l) => l.replace(/^grpc_stream_last_frame_info/, ''));
  assert.deepEqual(await info(), [
    '{stream="i",method="PriceStream",addr="pool:1",dc="labels-info",team="core",node="n-0"} 1',
    '{stream="p",method="PriceStream",addr="pool:1",dc="labels-info",endpoint="10.0.0.1:1",node="n-10.0.0.1:1"} 1',
    '{stream="p",method="PriceStream",addr="pool:1",dc="labels-info",endpoint="10.0.0.2:1",node="n-10.0.0.2:1"} 1',
  ]);
  n = 1;
  await runChecks();
  assert.deepEqual((await info()).filter((l) => l.includes('stream="i"')), [
    '{stream="i",method="PriceStream",addr="pool:1",dc="labels-info",team="core",node="n-1"} 1',
  ], 'the old value is gone');
  fail = true;
  n = 2;
  await runChecks();
  assert.deepEqual((await info()).filter((l) => l.includes('stream="i"')), [
    '{stream="i",method="PriceStream",addr="pool:1",dc="labels-info",team="core",node="n-1"} 1',
  ], 'a failed check keeps the last passed check\'s series');
  const up = (await exported(dc, 'grpc_stream_up{')).find((l) => l.includes('stream="i"'));
  assert.ok(up.endsWith(' 0'));
});

test('reload: a changed label value replaces every series of the stream, nothing with the old value is left', async (t) => {
  const dc = 'labels-value';
  const a = (team) => stream('a', { labels: { team }, infoLabels: { node: 'server' }, hold: { maxSilenceSeconds: 10 } });
  const {
    file, write, runner, started, emit,
  } = setup(t, dc, [a('old'), stream('b', { labels: { team: 'kept' } })], (s) => (s.infoLabels ? { info: { node: 'n' } } : {}));
  await flush();
  await flush();
  emit.a({ type: 'frame', time: 1700000000000 });
  const before = await exported(dc);
  assert.ok(before.some((l) => l.startsWith('grpc_stream_hold_frames_total{') && l.includes('team="old"')));
  assert.ok(before.some((l) => l.startsWith('grpc_stream_last_frame_info{') && l.includes('team="old"')));

  write({ streams: [a('new'), stream('b', { labels: { team: 'kept' } })] });
  assert.equal(await runner.reload(file), true);
  await flush();
  await flush();
  const after = await exported(dc);
  assert.deepEqual(after.filter((l) => l.includes('team="old"')), [], 'no series keeps the old value');
  assert.ok(after.some((l) => l.startsWith('grpc_stream_up{') && l.includes('stream="a"') && l.includes('team="new"')));
  assert.ok(after.some((l) => l.startsWith('grpc_stream_last_frame_info{') && l.includes('team="new"')));
  assert.ok(after.some((l) => l.startsWith('grpc_stream_hold_frames_total{') && l.includes('team="new"')));
  assert.deepEqual(started, ['a', 'a'], 'the hold of the relabeled stream started again');
  const okLine = (lines) => linesOf(lines, 'b').find((l) => l.startsWith('grpc_stream_check_total{') && l.includes('result="ok"'));
  assert.ok(okLine(before).endsWith(' 1'));
  assert.ok(okLine(after).endsWith(' 2'), 'b kept its counters and counted the check of the new schedule');
});

test('reload: another set of label names starts every series anew with the new names, holds and endpoints too', async (t) => {
  const dc = 'labels-names';
  const {
    file, write, runner, started, runChecks,
  } = setup(t, dc, [
    stream('a', { labels: { team: 'x' }, hold: { maxSilenceSeconds: 10 } }),
    stream('p', { perEndpoint: true }),
    stream('plain'),
  ]);
  await flush();
  await flush();
  await runChecks();
  const okCount = async (name) => Number((await exported(dc, 'grpc_stream_check_total{'))
    .find((l) => l.includes(`stream="${name}"`) && l.includes('result="ok"') && !l.includes('endpoint=')).split(' ').at(-1));
  assert.equal(await okCount('plain'), 2);

  // a new name on one stream: every per-stream family gets it
  write({
    labels: { env: 'prod' },
    streams: [stream('a', { labels: { team: 'x' }, hold: { maxSilenceSeconds: 10 } }), stream('p', { perEndpoint: true }), stream('plain')],
  });
  assert.equal(await runner.reload(file), true);
  await flush();
  await flush();
  const lines = (await exported(dc)).filter((l) => !l.startsWith('grpc_stream_last_run'));
  assert.ok(lines.length > 0);
  assert.ok(lines.every((l) => l.includes('env="prod"')), 'no series is left without the new label');
  assert.equal(await okCount('plain'), 1, 'counters started again from 0 (and counted the first check)');
  assert.deepEqual(started, ['a', 'a'], 'the hold opened again');
  assert.deepEqual(linesOf(lines, 'p').filter((l) => l.startsWith('grpc_stream_up{')).map((l) => l.match(/endpoint="([^"]+)"/)[1]),
    ['10.0.0.1:1', '10.0.0.2:1'], 'the endpoint series came back');
  assert.ok(linesOf(lines, 'p').some((l) => l.startsWith('grpc_stream_check_total{') && l.includes('result="timeout"') && l.endsWith(' 0')),
    'the endpoint counters started at 0');

  // every label dropped: back to the checker's own names
  write({ streams: [stream('a', { hold: { maxSilenceSeconds: 10 } }), stream('plain')] });
  assert.equal(await runner.reload(file), true);
  await flush();
  await flush();
  const plain = await exported(dc);
  assert.ok(plain.some((l) => l.includes('stream="a"')));
  assert.deepEqual(plain.filter((l) => l.includes('env=') || l.includes('team=') || l.includes('stream="p"')), []);
  assert.deepEqual(metrics.up.labelNames, ['stream', 'method', 'addr', 'dc', 'endpoint']);
});

test('reload: changed or dropped infoLabels remove the stream\'s info series; other info names leave the rest alone', async (t) => {
  const dc = 'labels-info-reload';
  const {
    file, write, runner, runChecks,
  } = setup(t, dc, [stream('i', { infoLabels: { node: 'server' } }), stream('j', { infoLabels: { node: 'server' } })],
  (s) => (s.infoLabels ? { info: Object.fromEntries(Object.keys(s.infoLabels).map((k) => [k, 'v'])) } : {}));
  await flush();
  await flush();
  const info = async () => (await exported(dc, 'grpc_stream_last_frame_info{')).map((l) => l.match(/stream="(\w+)"/)[1]);
  assert.deepEqual(await info(), ['i', 'j']);

  write({ streams: [stream('i'), stream('j', { infoLabels: { node: 'server' } })] });
  assert.equal(await runner.reload(file), true);
  await flush();
  assert.deepEqual(await info(), ['j'], 'i dropped its infoLabels and its series');

  write({ streams: [stream('i'), stream('j', { infoLabels: { node: 'server', version: 'v' } })] });
  assert.equal(await runner.reload(file), true);
  await flush();
  await flush();
  await runChecks();
  const lines = await exported(dc, 'grpc_stream_last_frame_info{');
  assert.equal(lines.length, 1);
  assert.match(lines[0], /node="v",version="v"/);
});

test('log lines and webhook bodies carry custom labels under "labels", the checker\'s own at the top', async (t) => {
  mock.timers.enable({ apis: ['setInterval'] });
  const file = tmpConfig({
    addr: 'x:1',
    dc: 'labels-log',
    webhook: { url: 'http://hooks.test/x' },
    streams: [stream('a', { labels: { team: 'payments', error: 'not-a-field' } }), stream('plain')],
  });
  const lines = [];
  const bodies = [];
  mock.method(logger, 'warn', (obj, msg) => lines.push([msg, obj]));
  mock.method(webhook, 'notify', async (w, body) => { bodies.push(body); return true; });
  mock.method(checker, 'checkStream', async () => ({
    result: 'timeout', frames: 0, firstFrameMs: 0, maxGapMs: 0, code: null, error: 'no frame within 5000ms', failedRule: null, dataAgeSeconds: null,
  }));
  const runner = runStreams(loadConfig(file), null);
  t.after(() => { runner.stop(); mock.restoreAll(); mock.timers.reset(); metrics.useLabelNames([], []); });
  await flush();
  await flush();
  const line = (name) => lines.find(([msg, obj]) => msg === 'stream check failed' && obj.stream === name)[1];
  assert.deepEqual(line('a').labels, { error: 'not-a-field', team: 'payments' });
  assert.equal(line('a').error, 'no frame within 5000ms', 'a label never overwrites a field');
  assert.equal(line('a').team, undefined);
  assert.equal('labels' in line('plain'), false, 'no "labels" for a stream without custom labels');
  const body = bodies.find((b) => b.stream === 'a');
  assert.deepEqual(body.labels, { error: 'not-a-field', team: 'payments' });
  assert.equal(body.error, 'no frame within 5000ms');
  assert.equal(body.state, 'failing');
  assert.equal('labels' in bodies.find((b) => b.stream === 'plain'), false);
});
