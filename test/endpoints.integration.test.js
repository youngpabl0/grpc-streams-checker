/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * perEndpoint: every address of the stream's host is checked on its own,
 * with its own series (label endpoint). Three in-process servers stand in
 * for three replicas behind one name; the name's lookup is stubbed so each
 * "address" is one server, and one of them stays silent.
 */
'use strict';

process.env.LOG_LEVEL = 'silent';

const { test, before, after, mock } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const checker = require('../src/checker');
const metrics = require('../src/metrics');
const { checkOnce } = require('../src/index');
const { LOADER_OPTS } = require('../src/reflection');

const PROTO = path.join(__dirname, '..', 'examples', 'price.proto');
const proto = grpc.loadPackageDefinition(protoLoader.loadSync(PROTO, LOADER_OPTS));

const servers = [];
const replicas = []; // "127.0.0.1:port" of each server
const hosts = []; // :authority of every call, all servers
const SILENT = 2; // index of the silent replica

async function startReplica(i) {
  const server = new grpc.Server();
  server.addService(proto.example.v1.PriceService.service, {
    PriceStream(call) {
      hosts.push(call.getHost());
      if (i === SILENT) return; // stream open, no frames
      const timer = setInterval(() => call.write({ symbol: call.request.symbol, price: 1, ts: Date.now() }), 20);
      call.on('cancelled', () => clearInterval(timer));
      call.on('error', () => clearInterval(timer));
    },
    GetPrice(call, callback) {
      hosts.push(call.getHost());
      if (i !== SILENT) callback(null, { symbol: call.request.symbol, price: 1, ts: Date.now() });
    },
  });
  const port = await new Promise((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (err, p) => (err ? reject(err) : resolve(p)));
  });
  servers.push(server);
  replicas.push(`127.0.0.1:${port}`);
}

before(async () => {
  for (let i = 0; i < 3; i += 1) await startReplica(i);
});
after(() => servers.forEach((s) => s.forceShutdown()));

const cfg = (dc) => ({
  addr: 'pool.test:50051', tls: false, dc, firstFrameTimeoutMs: 800, minFrames: 2, protoIncludeDirs: [],
});
const stream = {
  name: 'pool', proto: PROTO, package: 'example.v1', service: 'PriceService', method: 'PriceStream',
  request: { symbol: 'POOL' }, perEndpoint: true,
};

// grpc_stream_up and the check counters of one dc, keyed by endpoint ("" for none).
async function series(dc) {
  const up = Object.fromEntries((await metrics.up.get()).values
    .filter((v) => v.labels.dc === dc).map((v) => [v.labels.endpoint ?? '', v.value]));
  const checks = {};
  for (const v of (await metrics.checkTotal.get()).values) {
    if (v.labels.dc !== dc || v.value === 0) continue;
    checks[`${v.labels.endpoint ?? ''} ${v.labels.result}`] = v.value;
  }
  return { up, checks };
}

test('splitTarget: host and port of the forms grpc-js resolves by name, null for the others', () => {
  assert.deepEqual(checker.splitTarget('pool:50051'), { host: 'pool', port: '50051' });
  assert.deepEqual(checker.splitTarget('pool.ns.svc.cluster.local'), { host: 'pool.ns.svc.cluster.local', port: '443' });
  assert.deepEqual(checker.splitTarget('[fd00::1]:8443'), { host: 'fd00::1', port: '8443' });
  for (const t of ['dns:///pool:1', 'unix:/tmp/s', 'ipv4:1.2.3.4:1', '::1', 'a b:1', '']) assert.equal(checker.splitTarget(t), null, t);
});

test('resolveEndpoints: every address of the name with the port, IPv6 in brackets; a failed lookup names the host', async () => {
  const found = await checker.resolveEndpoints('localhost:7');
  assert.ok(found.length >= 1);
  for (const e of found) assert.match(e, /^(127\.\d+\.\d+\.\d+|\[[0-9a-f:]+\]):7$/, e);
  assert.deepEqual(found, [...new Set(found)].sort());
  await assert.rejects(checker.resolveEndpoints('no-such-host.invalid:1'), /^Error: cannot resolve no-such-host\.invalid: [A-Z_]+$/);
});

test('a check pinned to one address still sends the name as the HTTP/2 authority', async () => {
  hosts.length = 0;
  const out = await checker.checkStream(stream, { addr: 'pool.test:50051', tls: false, timeoutMs: 800, minFrames: 2, endpoint: replicas[0] });
  assert.equal(out.result, 'ok');
  assert.deepEqual(hosts, ['pool.test:50051']);
});

test('one silent replica of three: its endpoint fails every run, the other two pass every run', async (t) => {
  const resolve = mock.method(checker, 'resolveEndpoints', async () => [...replicas]);
  t.after(() => resolve.mock.restore());
  const endpoints = new Set();
  hosts.length = 0;
  const outs = [];
  for (let i = 0; i < 4; i += 1) outs.push(await checkOnce(cfg('ep-three'), stream, () => true, endpoints));
  assert.deepEqual(resolve.mock.calls.map((c) => c.arguments[0]), Array(4).fill('pool.test:50051'), 'one lookup per run');
  assert.equal(hosts.length, 12, 'every address on every run');
  assert.ok(hosts.every((h) => h === 'pool.test:50051'));

  const { up, checks } = await series('ep-three');
  assert.deepEqual(up, { [replicas[0]]: 1, [replicas[1]]: 1, [replicas[2]]: 0 });
  assert.deepEqual(checks, { [`${replicas[0]} ok`]: 4, [`${replicas[1]} ok`]: 4, [`${replicas[2]} timeout`]: 4 });
  for (const out of outs) {
    assert.equal(out.result, 'timeout');
    assert.equal(out.error, `${replicas[2]}: no frame within 800ms`);
  }
  // the series of a new endpoint start at 0
  const zero = (await metrics.checkTotal.get()).values.find((v) => v.labels.dc === 'ep-three' && v.labels.endpoint === replicas[0] && v.labels.result === 'error');
  assert.equal(zero.value, 0);
});

test('a unary method with perEndpoint: one call per address, the silent replica fails alone', async (t) => {
  const resolve = mock.method(checker, 'resolveEndpoints', async () => [...replicas]);
  t.after(() => resolve.mock.restore());
  hosts.length = 0;
  const out = await checkOnce(cfg('ep-unary'), { ...stream, name: 'pool_unary', method: 'GetPrice' }, () => true, new Set());
  assert.equal(hosts.length, 3);
  assert.ok(hosts.every((h) => h === 'pool.test:50051'));
  assert.equal(out.result, 'timeout');
  assert.equal(out.error, `${replicas[2]}: no frame within 800ms`);
  const { checks } = await series('ep-unary');
  assert.deepEqual(checks, { [`${replicas[0]} ok`]: 1, [`${replicas[1]} ok`]: 1, [`${replicas[2]} timeout`]: 1 });
});

test('an address gone from DNS loses its series; it starts again from 0 when it comes back', async (t) => {
  let answer = [...replicas];
  const resolve = mock.method(checker, 'resolveEndpoints', async () => answer);
  t.after(() => resolve.mock.restore());
  const endpoints = new Set();
  await checkOnce(cfg('ep-gone'), stream, () => true, endpoints);
  answer = [replicas[0], replicas[2]];
  await checkOnce(cfg('ep-gone'), stream, () => true, endpoints);
  let { up, checks } = await series('ep-gone');
  assert.deepEqual(Object.keys(up).sort(), [replicas[0], replicas[2]].sort());
  assert.ok(!Object.keys(checks).some((k) => k.startsWith(replicas[1])));
  const lines = (await metrics.register.metrics()).split('\n').filter((l) => l.includes('dc="ep-gone"'));
  assert.ok(!lines.some((l) => l.includes(replicas[1])), 'no family keeps the gone endpoint');
  assert.deepEqual([...endpoints].sort(), [replicas[0], replicas[2]].sort());

  answer = [...replicas];
  await checkOnce(cfg('ep-gone'), stream, () => true, endpoints);
  ({ up, checks } = await series('ep-gone'));
  assert.equal(up[replicas[1]], 1);
  assert.equal(checks[`${replicas[1]} ok`], 1, 'counted from 0 again');
});

test('a failed lookup is a failed check on the stream\'s own series and keeps the known endpoints', async (t) => {
  let fail = false;
  const resolve = mock.method(checker, 'resolveEndpoints', async () => {
    if (fail) throw new Error('cannot resolve pool.test: ENOTFOUND');
    return [replicas[0]];
  });
  t.after(() => resolve.mock.restore());
  const endpoints = new Set();
  await checkOnce(cfg('ep-dns'), stream, () => true, endpoints);
  fail = true;
  const out = await checkOnce(cfg('ep-dns'), stream, () => true, endpoints);
  assert.deepEqual([out.result, out.code, out.error], ['error', null, 'cannot resolve pool.test: ENOTFOUND']);
  let { up, checks } = await series('ep-dns');
  assert.deepEqual(up, { [replicas[0]]: 1, '': 0 });
  assert.deepEqual(checks, { [`${replicas[0]} ok`]: 1, ' error': 1 });

  fail = false;
  await checkOnce(cfg('ep-dns'), stream, () => true, endpoints);
  ({ up, checks } = await series('ep-dns'));
  assert.deepEqual(up, { [replicas[0]]: 1 }, 'the series of the failed lookup go once the name resolves');
  assert.deepEqual(checks, { [`${replicas[0]} ok`]: 2 });
});

test('a check that is no longer live records nothing for its endpoints', async (t) => {
  const resolve = mock.method(checker, 'resolveEndpoints', async () => [replicas[0]]);
  t.after(() => resolve.mock.restore());
  const endpoints = new Set();
  await checkOnce(cfg('ep-dead'), stream, () => false, endpoints);
  assert.deepEqual(await series('ep-dead'), { up: {}, checks: {} });
  assert.equal(endpoints.size, 0);
});

test('a stream without perEndpoint keeps its series without the endpoint label', async () => {
  const plain = { ...stream, perEndpoint: undefined, name: 'plain' };
  await checkOnce({ ...cfg('ep-plain'), addr: replicas[0] }, plain);
  const lines = (await metrics.register.metrics()).split('\n').filter((l) => l.includes('dc="ep-plain"') && l.startsWith('grpc_stream_'));
  assert.ok(lines.length > 5);
  assert.ok(lines.every((l) => !l.includes('endpoint=')), lines.join('\n'));
  assert.ok(lines.includes(`grpc_stream_up{stream="plain",method="PriceStream",addr="${replicas[0]}",dc="ep-plain"} 1`));
});
