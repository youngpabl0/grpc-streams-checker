/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

process.env.LOG_LEVEL = 'silent';

const { test, mock } = require('node:test');
const assert = require('node:assert/strict');
const { setImmediate } = require('node:timers');
const { scheduleStreams } = require('../src/index');

const flush = () => new Promise((resolve) => setImmediate(resolve));

test('each stream runs on its own interval, the global one if it sets none', async (t) => {
  mock.timers.enable({ apis: ['setInterval'] });
  t.after(() => mock.timers.reset());
  const calls = { fast: 0, global: 0 };
  scheduleStreams([{ name: 'fast', intervalSeconds: 2 }, { name: 'global' }], 10, async (s) => { calls[s.name] += 1; });
  await flush();
  assert.deepEqual(calls, { fast: 1, global: 1 }); // both checked at start

  for (let i = 0; i < 5; i++) {
    mock.timers.tick(2000);
    await flush();
  }
  assert.deepEqual(calls, { fast: 6, global: 2 }); // 10 s later
});

test('a stream still in flight skips its own tick only', async (t) => {
  mock.timers.enable({ apis: ['setInterval'] });
  t.after(() => mock.timers.reset());
  const calls = { slow: 0, fast: 0 };
  let finishSlow;
  scheduleStreams([{ name: 'slow' }, { name: 'fast' }], 1, (s) => {
    calls[s.name] += 1;
    return s.name === 'slow' ? new Promise((resolve) => { finishSlow = resolve; }) : Promise.resolve();
  });
  await flush();

  for (let i = 0; i < 3; i++) {
    mock.timers.tick(1000);
    await flush();
  }
  assert.deepEqual(calls, { slow: 1, fast: 4 }); // slow skipped three ticks, fast ran each one

  finishSlow();
  await flush();
  mock.timers.tick(1000);
  await flush();
  assert.deepEqual(calls, { slow: 2, fast: 5 });
});

test('a check that throws does not stop the stream', async (t) => {
  mock.timers.enable({ apis: ['setInterval'] });
  t.after(() => mock.timers.reset());
  let calls = 0;
  scheduleStreams([{ name: 'boom' }], 1, async () => { calls += 1; throw new Error('boom'); });
  await flush();
  mock.timers.tick(1000);
  await flush();
  assert.equal(calls, 2);
});
