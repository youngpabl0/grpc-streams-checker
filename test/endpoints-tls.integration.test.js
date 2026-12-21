/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * perEndpoint over TLS: the checker connects to each address of "localhost"
 * and still verifies the server's certificate, issued for the name only
 * (no IP address in it), and sends the name as the authority. A fresh
 * self-signed certificate (openssl) is the only trusted root of grpc-js in
 * this process (GRPC_DEFAULT_SSL_ROOTS_FILE_PATH, read when grpc-js loads).
 */
'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

const DIR = fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-tls-'));
const KEY = path.join(DIR, 'key.pem');
const CERT = path.join(DIR, 'cert.pem');
execFileSync('openssl', [
  'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', KEY, '-out', CERT, '-days', '1',
  '-subj', '/CN=localhost', '-addext', 'subjectAltName=DNS:localhost',
], { stdio: 'ignore' });
process.env.GRPC_DEFAULT_SSL_ROOTS_FILE_PATH = CERT;
process.env.LOG_LEVEL = 'silent';

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const checker = require('../src/checker');
const metrics = require('../src/metrics');
const { checkOnce } = require('../src/index');
const { LOADER_OPTS } = require('../src/reflection');

const PROTO = path.join(__dirname, '..', 'examples', 'price.proto');
const proto = grpc.loadPackageDefinition(protoLoader.loadSync(PROTO, LOADER_OPTS));

let server;
let port;
const hosts = [];

before(async () => {
  server = new grpc.Server();
  server.addService(proto.example.v1.PriceService.service, {
    PriceStream(call) {
      hosts.push(call.getHost());
      const timer = setInterval(() => call.write({ symbol: 'TLS', price: 1, ts: Date.now() }), 20);
      call.on('cancelled', () => clearInterval(timer));
      call.on('error', () => clearInterval(timer));
    },
  });
  const creds = grpc.ServerCredentials.createSsl(null, [{ private_key: fs.readFileSync(KEY), cert_chain: fs.readFileSync(CERT) }]);
  // [::] takes IPv4 and IPv6, so every address of "localhost" reaches the server.
  port = await new Promise((resolve, reject) => {
    server.bindAsync('[::]:0', creds, (err, p) => (err ? reject(err) : resolve(p)));
  });
});
after(() => {
  server.forceShutdown();
  fs.rmSync(DIR, { recursive: true, force: true });
});

const stream = {
  name: 'tls_pool', proto: PROTO, package: 'example.v1', service: 'PriceService', method: 'PriceStream',
  request: { symbol: 'TLS' }, perEndpoint: true,
};

test('every address of the name passes TLS verification for the name and sends it as the authority', async () => {
  const target = `localhost:${port}`;
  const endpoints = await checker.resolveEndpoints(target);
  const out = await checkOnce({
    addr: target, tls: true, dc: 'tls', firstFrameTimeoutMs: 2000, minFrames: 2, protoIncludeDirs: [],
  }, stream);
  assert.equal(out.result, 'ok', out.error);
  assert.deepEqual(hosts, endpoints.map(() => target));

  const up = (await metrics.up.get()).values.filter((v) => v.labels.dc === 'tls');
  assert.deepEqual(up.map((v) => [v.labels.endpoint, v.value]).sort(), endpoints.map((e) => [e, 1]));
});

test('without the name, the same address fails: the certificate has no IP address', async () => {
  const endpoint = (await checker.resolveEndpoints(`localhost:${port}`))[0];
  const out = await checker.checkStream({ ...stream, perEndpoint: undefined }, {
    addr: endpoint, tls: true, timeoutMs: 2000, minFrames: 2,
  });
  assert.equal(out.result, 'error');
  assert.equal(out.code, 'UNAVAILABLE');
  // Node 26 refuses an IP address as the TLS server name before the handshake.
  assert.match(out.error, /ERR_TLS_CERT_ALTNAME_INVALID|TLS ServerName to an IP address/);
});
