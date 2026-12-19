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
