/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * hold in the real process: --once opens no held stream; the daemon holds the
 * stream, exports its series, and on SIGTERM cancels it without a reset and exits;
 * with expect it counts invalid held frames and logs a run of them once.
 */
'use strict';

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { spawn } = require('node:child_process');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const { LOADER_OPTS } = require('../src/reflection');

const ROOT = path.join(__dirname, '..');
const PROTO = path.join(ROOT, 'examples', 'price.proto');
const proto = grpc.loadPackageDefinition(protoLoader.loadSync(PROTO, LOADER_OPTS));

let server;
let addr;
let calls = 0;
let open = 0;

before(async () => {
  server = new grpc.Server();
  server.addService(proto.example.v1.PriceService.service, {
    PriceStream: (call) => {
      calls += 1;
      open += 1;
      const timer = setInterval(() => call.write({ symbol: 'X', price: 1, ts: Date.now() }), 20);
      call.on('cancelled', () => { clearInterval(timer); open -= 1; });
    },
  });
  addr = await new Promise((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (err, port) => {
      if (err) reject(err); else resolve(`127.0.0.1:${port}`);
    });
  });
});

after(() => server.forceShutdown());

function config(extra = {}) {
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-hold-')), 'streams.json');
  fs.writeFileSync(file, JSON.stringify({
    addr, tls: false, dc: 'cli', minFrames: 2,
    streams: [{
      name: 'held', proto: PROTO, package: 'example.v1', service: 'PriceService', method: 'PriceStream',
      request: { symbol: 'X' }, hold: { maxSilenceSeconds: 5 }, ...extra,
    }],
  }));
  return file;
}

function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address();
      srv.close(() => resolve(port));
    });
  });
}

// Poll for up to 2 s: the server hears of a cancel a moment after the client sends it.
async function until(cond) {
  for (let i = 0; i < 200 && !cond(); i += 1) await new Promise((resolve) => { setTimeout(resolve, 10); });
}

function run(args, env, extra) {
  const child = spawn(process.execPath, ['src/index.js', ...args], {
    cwd: ROOT, env: { ...process.env, CONFIG: config(extra), ...env }, stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout.on('data', (c) => { output += c; });
  child.stderr.on('data', (c) => { output += c; });
  const exited = new Promise((resolve) => child.on('exit', resolve));
  const waitFor = (text) => new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`no "${text}" in:\n${output}`)), 10000);
    const look = () => { if (output.includes(text)) { clearTimeout(timer); resolve(); } };
    child.stdout.on('data', look);
    look();
  });
  return { child, exited, waitFor, output: () => output };
}

test('--once checks the stream and holds nothing', async () => {
  calls = 0;
  const { exited, output } = run(['--once']);
  assert.equal(await exited, 0, output());
  assert.equal(calls, 1);
  assert.doesNotMatch(output(), /held stream/);
});

test('daemon: the held stream delivers, its series are exported, SIGTERM cancels it without a reset', async () => {
  calls = 0;
  const port = await freePort();
  const { child, exited, waitFor, output } = run([], { PORT: String(port) });
  try {
    await waitFor('held stream delivering');
    await waitFor('stream ok');
    await waitFor('metrics server listening');
    const body = await (await fetch(`http://127.0.0.1:${port}/metrics`)).text();
    const labels = `stream="held",method="PriceStream",addr="${addr}",dc="cli"`;
    assert.match(body, new RegExp(`^grpc_stream_hold_resets_total\\{${labels},reason="silence"\\} 0$`, 'm'));
    assert.match(body, /^grpc_stream_hold_frames_total\{stream="held",[^}]*\} [1-9]\d*$/m);
    assert.match(body, /^grpc_stream_hold_last_frame_timestamp_seconds\{stream="held",[^}]*\} \d+(\.\d+)?$/m);
    assert.equal(calls, 2, 'one check and one held stream');
    await until(() => open === 1);
    assert.equal(open, 1, 'the held stream is the one still open');
  } finally {
    child.kill('SIGTERM');
  }
  assert.equal(await exited, 0, output());
  assert.doesNotMatch(output(), /held stream reset/);
  await until(() => open === 0);
  assert.equal(open, 0, 'the server saw the held stream end');
});

test('daemon with expect: every invalid held frame is counted, the run of them is logged once', async () => {
  const port = await freePort();
  // the server sends price 1 in every frame: all of them fail this range
  const { child, exited, waitFor, output } = run([], { PORT: String(port) }, { expect: { range: { price: { max: 0 } } } });
  let body;
  try {
    await waitFor('held stream frame failed validation');
    await waitFor('metrics server listening');
    await new Promise((resolve) => { setTimeout(resolve, 300); }); // about 15 more frames
    body = await (await fetch(`http://127.0.0.1:${port}/metrics`)).text();
  } finally {
    child.kill('SIGTERM');
  }
  assert.equal(await exited, 0, output());
  const invalid = body.match(/^grpc_stream_hold_invalid_frames_total\{stream="held",[^}]*rule="out_of_range"\} (\d+)$/m);
  assert.ok(invalid && Number(invalid[1]) >= 5, body.split('\n').filter((l) => l.includes('hold_')).join('\n'));
  assert.doesNotMatch(body, /grpc_stream_hold_invalid_frames_total\{[^}]*rule="(missing_field|mismatch)"/);
  assert.equal(output().split('held stream frame failed validation').length - 1, 1, output());
  assert.match(output(), /"rule":"out_of_range","error":"field \\"price\\"=1 is not a number <= 0"/);
  assert.doesNotMatch(output(), /held stream reset/);
});
