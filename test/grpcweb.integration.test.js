/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * grpc-web checks against an in-process HTTP server that speaks grpc-web
 * framing the way Envoy's grpc_web filter does: ok, timeout, validation_failed,
 * stale, a non-zero grpc-status in trailers or in the headers, HTTP 503,
 * one connection per probe.
 */
'use strict';

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const path = require('node:path');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const { checkStream } = require('../src/checker');
const { LOADER_OPTS } = require('../src/reflection');
const { createFrameParser, encodeFrame } = require('../src/grpcweb');

const PROTO = path.join(__dirname, '..', 'examples', 'price.proto');
const service = grpc.loadPackageDefinition(protoLoader.loadSync(PROTO, LOADER_OPTS)).example.v1.PriceService.service;
const priceStream = service.PriceStream;

const tick = (symbol, ts = Date.now()) => encodeFrame(priceStream.responseSerialize({ symbol, price: 1, ts }));
const trailers = (text) => encodeFrame(Buffer.from(text), 0x80);

let server;
let addr;
const seen = [];

// The request's symbol picks the server's behaviour.
function handle(req, res) {
  const chunks = [];
  req.on('data', (c) => chunks.push(c));
  req.on('end', () => {
    const [frame] = createFrameParser().push(Buffer.concat(chunks));
    const { symbol } = priceStream.requestDeserialize(frame.data);
    seen.push({ symbol, path: req.url, headers: req.headers, port: req.socket.remotePort });

    if (symbol === 'HTTP503') {
      res.writeHead(503);
      return res.end('no healthy upstream');
    }
    if (symbol === 'DENIED') { // trailers-only response
      res.writeHead(200, { 'content-type': 'application/grpc-web+proto', 'grpc-status': '7', 'grpc-message': 'no%20access' });
      return res.end();
    }
    res.writeHead(200, { 'content-type': 'application/grpc-web+proto' });
    if (symbol === 'SILENT') return undefined;
    // Unary (GetPrice): one response frame, then the trailers.
    if (req.url.endsWith('/GetPrice')) {
      const answer = symbol === 'BROKEN' ? { symbol: '' } : { symbol, price: 1, ts: Date.now() };
      return res.end(Buffer.concat([encodeFrame(priceStream.responseSerialize(answer)), trailers('grpc-status: 0\r\n')]));
    }
    if (symbol === 'BROKEN') return res.write(encodeFrame(priceStream.responseSerialize({ symbol: '' })));
    if (symbol === 'FAIL') return res.end(Buffer.concat([tick(symbol), trailers('grpc-status: 14\r\ngrpc-message: feed%20down\r\n')]));
    if (symbol === 'SHORT') return res.end(Buffer.concat([tick(symbol), trailers('grpc-status: 0\r\n')]));

    // Healthy: a frame every 20 ms, written in two pieces that split the prefix,
    // and every third write carries two frames at once.
    let n = 0;
    const timer = setInterval(() => {
      n += 1;
      const ts = symbol === 'STALE' ? Date.now() - 60000 : Date.now();
      const bytes = n % 3 ? tick(symbol, ts) : Buffer.concat([tick(symbol, ts), tick(symbol, ts)]);
      res.write(bytes.subarray(0, 2));
      setTimeout(() => res.write(bytes.subarray(2)), 5);
    }, 20);
    res.on('close', () => clearInterval(timer));
    return undefined;
  });
}

before(async () => {
  server = http.createServer(handle);
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  addr = `127.0.0.1:${server.address().port}`;
});

after(() => {
  server.closeAllConnections();
  server.close();
});

const webDef = (symbol, extra = {}) => ({
  name: 'web_stream',
  proto: PROTO,
  package: 'example.v1',
  service: 'PriceService',
  method: 'PriceStream',
  transport: 'grpc-web',
  request: { symbol },
  ...extra,
});
const opts = (over = {}) => ({ addr, tls: false, timeoutMs: 1500, minFrames: 1, ...over });

test('grpc-web: healthy stream -> ok with the usual assertions; headers and path as a browser sends them', async () => {
  const out = await checkStream(
    webDef('WEBOK', {
      expect: { fields: ['symbol', 'price', 'ts'], match: { symbol: 'WEBOK' } },
      freshness: { field: 'ts', maxAgeSeconds: 10 },
    }),
    opts({ minFrames: 5, auth: { token: 'secret', metadata: { 'x-tenant': 't1' } } }),
  );
  assert.equal(out.result, 'ok', out.error);
  assert.equal(out.frames, 5);
  assert.ok(out.firstFrameMs > 0 && out.maxGapMs > 0);
  assert.ok(out.dataAgeSeconds !== null);
  const req = seen.find((r) => r.symbol === 'WEBOK');
  assert.equal(req.path, '/example.v1.PriceService/PriceStream');
  assert.equal(req.headers['content-type'], 'application/grpc-web+proto');
  assert.equal(req.headers['x-grpc-web'], '1');
  assert.equal(req.headers.authorization, 'Bearer secret');
  assert.equal(req.headers['x-tenant'], 't1');
  assert.equal(req.headers['grpc-timeout'], '3S');
});

test('grpc-web: every probe of probesPerRun has its own connection, in every run', async () => {
  for (let run = 0; run < 2; run += 1) {
    const out = await checkStream(webDef('WEBPROBES', { probesPerRun: 3 }), opts({ minFrames: 2 }));
    assert.deepEqual([out.result, out.probes, out.probesOk], ['ok', 3, 3], out.error);
  }
  const ports = seen.filter((r) => r.symbol === 'WEBPROBES').map((r) => r.port);
  assert.equal(ports.length, 6);
  assert.equal(new Set(ports).size, 6, `client ports: ${ports.join(' ')}`);
});

test('grpc-web: silent stream -> timeout', async () => {
  const out = await checkStream(webDef('SILENT'), opts({ timeoutMs: 300 }));
  assert.equal(out.result, 'timeout');
  assert.equal(out.frames, 0);
});

test('grpc-web: wrong payload -> validation_failed', async () => {
  const out = await checkStream(webDef('BROKEN', { expect: { fields: ['symbol'] } }), opts());
  assert.equal(out.result, 'validation_failed');
  assert.equal(out.failedRule, 'missing_field');
});

test('grpc-web: the timing and content assertions run on the same frame path', async () => {
  const now = Date.now();
  const ok = await checkStream(
    webDef('WEBASSERT', { maxFirstFrameMs: 1000, maxGapMs: 1000, expect: { changes: ['ts'], range: { ts: { min: now - 60000 } } } }),
    opts({ minFrames: 5 }),
  );
  assert.equal(ok.result, 'ok', ok.error);
  const frozen = await checkStream(webDef('WEBFROZEN', { expect: { changes: ['price'] } }), opts({ minFrames: 5 }));
  assert.equal(frozen.failedRule, 'frozen');
  const gap = await checkStream(webDef('WEBGAP', { maxGapMs: 1 }), opts({ minFrames: 5 }));
  assert.equal(gap.result, 'frame_gap');
});

test('grpc-web: old data -> stale', async () => {
  const out = await checkStream(webDef('STALE', { freshness: { field: 'ts', maxAgeSeconds: 10 } }), opts());
  assert.equal(out.result, 'stale');
});

test('grpc-web: non-zero grpc-status in the trailers -> error with the code and message', async () => {
  const out = await checkStream(webDef('FAIL'), opts({ minFrames: 3 }));
  assert.equal(out.result, 'error');
  assert.equal(out.code, 'UNAVAILABLE');
  assert.equal(out.error, '14 UNAVAILABLE: feed down');
  assert.equal(out.frames, 1);
});

test('grpc-web: trailers-only response -> error with the code from the headers', async () => {
  const out = await checkStream(webDef('DENIED'), opts());
  assert.equal(out.result, 'error');
  assert.equal(out.code, 'PERMISSION_DENIED');
  assert.match(out.error, /no access/);
});

test('grpc-web: status OK before minFrames -> error, the stream ended', async () => {
  const out = await checkStream(webDef('SHORT'), opts({ minFrames: 3 }));
  assert.equal(out.result, 'error');
  assert.match(out.error, /stream ended after 1\/3 frames/);
});

test('grpc-web: HTTP 503 from the proxy -> error UNAVAILABLE', async () => {
  const out = await checkStream(webDef('HTTP503'), opts());
  assert.equal(out.result, 'error');
  assert.equal(out.code, 'UNAVAILABLE');
  assert.match(out.error, /HTTP 503/);
});

test('grpc-web: nothing listening -> error UNAVAILABLE', async () => {
  const out = await checkStream(webDef('WEBOK', { addr: '127.0.0.1:1' }), opts());
  assert.equal(out.result, 'error');
  assert.equal(out.code, 'UNAVAILABLE');
});

test('grpc-web: a bidirectional or client-streaming method -> error that says why', async () => {
  const out = await checkStream(webDef('X', { method: 'WatchPrices' }), opts());
  assert.equal(out.result, 'error');
  assert.match(out.error, /grpc-web has no client-streaming or bidirectional calls; WatchPrices is bidirectional/);
});

test('grpc-web: a unary method -> its one response is checked like a frame', async () => {
  const unary = (symbol) => webDef(symbol, { method: 'GetPrice', expect: { fields: ['symbol', 'price'], match: { symbol } } });
  const ok = await checkStream(unary('WEBUNARY'), opts({ minFrames: 3 }));
  assert.equal(ok.result, 'ok', ok.error);
  assert.equal(ok.frames, 1);
  assert.equal(seen.find((r) => r.symbol === 'WEBUNARY').path, '/example.v1.PriceService/GetPrice');
  const broken = await checkStream(unary('BROKEN'), opts());
  assert.equal(broken.result, 'validation_failed');
  const denied = await checkStream(unary('DENIED'), opts());
  assert.equal(denied.result, 'error');
  assert.equal(denied.code, 'PERMISSION_DENIED');
  const silent = await checkStream(unary('SILENT'), opts({ timeoutMs: 300 }));
  assert.equal(silent.result, 'timeout');
});
