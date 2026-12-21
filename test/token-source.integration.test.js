/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * auth.tokenSource.url against the demo token endpoint
 * (examples/demo-token-server.js): short-lived JWTs fetched and refreshed in
 * the background, an outage that keeps the last good token until it
 * expires, recovery, AWS SigV4 signing checked by the endpoint's own
 * verifier, and the token reaching checks and held streams. Retry waits run
 * at 100 ms here.
 */
'use strict';

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const { setTimeout: sleep } = require('node:timers/promises');
const { buildMetadata, useTokenSource } = require('../src/auth');
const { checkStream } = require('../src/checker');
const { startHold } = require('../src/hold');
const metrics = require('../src/metrics');
const { LOADER_OPTS } = require('../src/reflection');
const {
  startTokenServer, verifyToken, DEMO_KEY,
} = require('../examples/demo-token-server');

const PROTO = path.join(__dirname, '..', 'examples', 'price.proto');
const proto = grpc.loadPackageDefinition(protoLoader.loadSync(PROTO, LOADER_OPTS));
const FAST = { retryStartMs: 100, retryMaxMs: 400, minRefreshMs: 100 };
const STREAM = {
  name: 'authed', proto: PROTO, package: 'example.v1', service: 'PriceService', method: 'PriceStream', request: { symbol: 'X' },
};

let grpcServer;
let addr;
const seenTokens = []; // the token of every call the gRPC server accepted

// Like demo-server.js --require-token=accesstoken: no valid token, no stream;
// a stream ends with UNAUTHENTICATED when its token expires.
function priceStream(call) {
  const token = call.metadata.get('accesstoken')[0];
  const expiresAt = verifyToken(token);
  if (expiresAt instanceof Error) {
    call.emit('error', { code: grpc.status.UNAUTHENTICATED, details: expiresAt.message });
    return;
  }
  seenTokens.push(token);
  const frames = setInterval(() => call.write({ symbol: 'X', price: 1, ts: Date.now() }), 20);
  const expiry = setTimeout(() => {
    clearInterval(frames);
    call.emit('error', { code: grpc.status.UNAUTHENTICATED, details: 'token expired' });
  }, expiresAt - Date.now());
  call.on('cancelled', () => { clearInterval(frames); clearTimeout(expiry); });
}

// Unary: the same token rule, one tick in the answer.
function getPrice(call, callback) {
  const token = call.metadata.get('accesstoken')[0];
  const expiresAt = verifyToken(token);
  if (expiresAt instanceof Error) return callback({ code: grpc.status.UNAUTHENTICATED, details: expiresAt.message });
  seenTokens.push(token);
  return callback(null, { symbol: 'X', price: 1, ts: Date.now() });
}

before(async () => {
  grpcServer = new grpc.Server();
  grpcServer.addService(proto.example.v1.PriceService.service, { PriceStream: priceStream, GetPrice: getPrice });
  addr = await new Promise((resolve, reject) => {
    grpcServer.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (err, port) => {
      if (err) reject(err); else resolve(`127.0.0.1:${port}`);
    });
  });
});

after(async () => {
  grpcServer.forceShutdown();
  await useTokenSource(undefined);
});

const refreshes = async (result) => (await metrics.authTokenRefreshTotal.get()).values.find((v) => v.labels.result === result).value;
const tokenOf = (auth) => buildMetadata(auth).get('accesstoken')[0];
const close = (server) => new Promise((resolve) => { server.close(resolve); server.closeAllConnections(); });

async function until(cond, ms = 5000) {
  const end = Date.now() + ms;
  while (!(await cond())) {
    if (Date.now() > end) throw new Error('condition not met in time');
    await sleep(20);
  }
}

test('url source: the first token before the first check, refreshed at 80% of a JWT lifetime', async (t) => {
  const issued = [];
  const server = await startTokenServer({ ttlSeconds: 2, onIssue: (token) => issued.push(token) });
  // a failed assertion must not leave the server and the refresh timer holding the test process open
  t.after(async () => { await useTokenSource(undefined); if (server.listening) await close(server); });
  const auth = {
    tokenSource: { url: `http://127.0.0.1:${server.address().port}/token`, method: 'POST', tokenPath: 'data.accessToken' },
    header: 'accesstoken',
    scheme: '',
  };
  await useTokenSource(auth, FAST);
  assert.equal(issued.length, 1, 'fetched before useTokenSource resolves');
  assert.equal(tokenOf(auth), issued[0]);
  assert.deepEqual(buildMetadata(auth).get('authorization'), []);
  assert.equal(await refreshes('ok'), 1);
  assert.equal(await refreshes('error'), 0);

  // exp is whole seconds, so a 2 s token has 1 to 2 s left: refreshes come 0.8 to 1.6 s apart
  // the server records a token when it sends it; the checker takes it once the answer arrives
  await until(() => issued.length >= 3 && tokenOf(auth) === issued.at(-1), 6000);
  assert.ok(await refreshes('ok') >= 3);
  const last = (await metrics.authTokenLastRefresh.get()).values[0].value;
  assert.ok(Math.abs(last - Date.now() / 1000) < 3, `last refresh ${last}`);

  // the same settings on a reload keep the running source (no new fetch)
  const before = issued.length;
  await useTokenSource(JSON.parse(JSON.stringify(auth)), FAST);
  assert.equal(issued.length, before);
  await useTokenSource(undefined);
  await close(server);
});

test('url source outage: the last good token until it expires, then a clear error; recovery without a restart', async () => {
  const issued = [];
  let server = await startTokenServer({ ttlSeconds: 2, onIssue: (t) => issued.push(t) });
  const { port } = server.address();
  const auth = { tokenSource: { url: `http://127.0.0.1:${port}/token`, tokenPath: 'data.accessToken', body: { client: 'checker' } } };
  await useTokenSource(auth, FAST);
  const good = issued[0];
  await close(server);
  const errorsBefore = await refreshes('error');

  // refreshes fail from now on; the token is still sent while it is valid
  await until(async () => (await refreshes('error')) > errorsBefore, 3000);
  assert.equal(buildMetadata(auth).get('authorization')[0], `Bearer ${good}`);
  await until(() => {
    try { buildMetadata(auth); return false; } catch { return true; }
  }, 3000);
  assert.throws(
    () => buildMetadata(auth),
    /^Error: auth: the token expired \d+s ago and no new one could be fetched: token endpoint 127\.0\.0\.1:\d+: ECONNREFUSED$/,
  );
  const out = await checkStream(STREAM, {
    addr, tls: false, timeoutMs: 2000, minFrames: 1, auth,
  });
  assert.equal(out.result, 'error');
  assert.equal(out.code, null);
  assert.match(out.error, /^auth: the token expired/);
  assert.ok(!out.error.includes(good));

  server = await startTokenServer({ port, ttlSeconds: 2, onIssue: (t) => issued.push(t) });
  await until(() => {
    try { return buildMetadata(auth).get('authorization')[0] === `Bearer ${issued.at(-1)}`; } catch { return false; }
  }, 3000);
  assert.notEqual(issued.at(-1), good);
  await useTokenSource(undefined);
  await close(server);
});

test('url source with awsSigV4: the endpoint recomputes the signature, a wrong key gets HTTP 403', async () => {
  const issued = [];
  const server = await startTokenServer({ ttlSeconds: 60, onIssue: (t) => issued.push(t) });
  process.env.TEST_SIGV4_KEY_ID = DEMO_KEY.accessKeyId;
  process.env.TEST_SIGV4_SECRET = DEMO_KEY.secretAccessKey;
  const source = {
    url: `http://127.0.0.1:${server.address().port}/token-sigv4?scope=checker&a=1`,
    method: 'POST',
    headers: { 'x-client': 'grpc-streams-checker' },
    body: { audience: 'demo' },
    tokenPath: 'data.accessToken',
    awsSigV4: {
      region: 'us-east-1', service: 'lambda', accessKeyId: '${TEST_SIGV4_KEY_ID}', secretAccessKey: '${TEST_SIGV4_SECRET}',
    },
  };
  await useTokenSource({ tokenSource: source }, FAST);
  assert.equal(issued.length, 1);
  assert.equal(buildMetadata({ tokenSource: source }).get('authorization')[0], `Bearer ${issued[0]}`);

  const wrong = { ...source, awsSigV4: { ...source.awsSigV4, secretAccessKey: 'not-the-key' } };
  const errorsBefore = await refreshes('error');
  await useTokenSource({ tokenSource: wrong }, FAST);
  assert.equal(issued.length, 1);
  assert.equal(await refreshes('error'), errorsBefore + 1);
  assert.throws(() => buildMetadata({ tokenSource: wrong }), /^Error: auth: no token yet: token endpoint 127\.0\.0\.1:\d+ answered HTTP 403$/);

  // a signed request changed on the way (another body) is refused too
  const tampered = { ...source, body: 'not what was signed' };
  const { signV4 } = require('../src/sigv4');
  const signed = signV4({
    method: 'POST', url: source.url, headers: {}, body: JSON.stringify(source.body),
  }, { ...DEMO_KEY });
  delete signed.headers.host;
  const res = await fetch(source.url, { method: 'POST', headers: signed.headers, body: tampered.body });
  assert.equal(res.status, 403);
  assert.match(await res.text(), /signature does not match/);

  await useTokenSource(undefined);
  await close(server);
  delete process.env.TEST_SIGV4_KEY_ID;
  delete process.env.TEST_SIGV4_SECRET;
});

test('url source answers: plain text without tokenPath, a missing path, not JSON, a token without exp and no refreshSeconds', async () => {
  const http = require('node:http');
  const answers = {
    '/plain': [200, 'opaque-plain-token\n'],
    '/json': [200, '{"data":{}}'],
    '/html': [200, '<html>secret-page</html>'],
    '/redirect': [302, ''],
  };
  const server = http.createServer((req, res) => {
    const [status, body] = answers[req.url];
    if (status === 302) res.setHeader('location', 'http://example.invalid/');
    res.statusCode = status;
    res.end(body);
  });
  await new Promise((resolve) => { server.listen(0, '127.0.0.1', resolve); });
  const base = `http://127.0.0.1:${server.address().port}`;
  const cases = [
    [{ url: `${base}/plain`, refreshSeconds: 60 }, null],
    [{ url: `${base}/plain` }, /the token is not a JWT with "exp": set "refreshSeconds" in auth.tokenSource/],
    [{ url: `${base}/json`, tokenPath: 'data.accessToken' }, /the answer has no string at "data.accessToken"/],
    [{ url: `${base}/html`, tokenPath: 'token' }, /answered with no JSON$/],
    [{ url: `${base}/redirect`, refreshSeconds: 60 }, /answered HTTP 302$/],
  ];
  for (const [tokenSource, error] of cases) {
    await useTokenSource({ tokenSource }, FAST);
    if (!error) {
      assert.equal(buildMetadata({ tokenSource }).get('authorization')[0], 'Bearer opaque-plain-token');
    } else {
      assert.throws(() => buildMetadata({ tokenSource }), (err) => {
        assert.match(err.message, error);
        assert.doesNotMatch(err.message, /secret-page/);
        return true;
      });
    }
    await useTokenSource(undefined);
  }
  await close(server);
});

test('checks and held streams send the current token; a held stream reopens with a fresh one after its token expires', async () => {
  const server = await startTokenServer({ ttlSeconds: 2 });
  const auth = {
    tokenSource: { url: `http://127.0.0.1:${server.address().port}/token`, method: 'POST', tokenPath: 'data.accessToken' },
    header: 'accesstoken',
    scheme: '',
  };
  const opts = {
    addr, tls: false, timeoutMs: 2000, minFrames: 2, auth,
  };

  // without the token the server refuses the stream
  const refused = await checkStream(STREAM, { ...opts, auth: undefined });
  assert.equal(refused.result, 'error');
  assert.equal(refused.code, 'UNAUTHENTICATED');

  const unary = { ...STREAM, method: 'GetPrice' };
  const refusedUnary = await checkStream(unary, { ...opts, auth: undefined });
  assert.equal(refusedUnary.code, 'UNAUTHENTICATED');

  await useTokenSource(auth, FAST);
  const out = await checkStream(STREAM, opts);
  assert.equal(out.result, 'ok', out.error);
  assert.equal(seenTokens.at(-1), tokenOf(auth));
  const unaryOut = await checkStream(unary, opts);
  assert.equal(unaryOut.result, 'ok', unaryOut.error);
  assert.equal(seenTokens.at(-1), tokenOf(auth), 'a unary call sends the current token too');

  seenTokens.length = 0;
  const events = [];
  const stop = startHold({ ...STREAM, hold: { maxSilenceSeconds: 5 } }, opts, (ev) => { if (ev.type !== 'frame') events.push(ev); });
  await until(() => events.filter((e) => e.type === 'delivering').length >= 2, 6000);
  stop();
  const reset = events.find((e) => e.type === 'reset');
  assert.equal(reset.code, 'UNAUTHENTICATED');
  assert.equal(reset.error, 'token expired');
  assert.ok(seenTokens.length >= 2);
  assert.notEqual(seenTokens[0], seenTokens[1], 'the reopened stream carries a fresh token');

  await useTokenSource(undefined);
  await close(server);
});

test('the daemon with a SigV4 token source: the log, the metrics and the landing page never show a token, the key or the body', async () => {
  const fs = require('node:fs');
  const net = require('node:net');
  const os = require('node:os');
  const { spawn } = require('node:child_process');
  const issued = [];
  let tokenServer = await startTokenServer({ ttlSeconds: 2, onIssue: (t) => issued.push(t) });
  const tokenPort = tokenServer.address().port;
  const port = await new Promise((resolve) => {
    const srv = net.createServer().listen(0, '127.0.0.1', () => { const p = srv.address().port; srv.close(() => resolve(p)); });
  });
  const BODY_SECRET = 'body-secret-4f9a1c';
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-auth-')), 'streams.json');
  fs.writeFileSync(file, JSON.stringify({
    addr, tls: false, dc: 'cli', minFrames: 2, intervalSeconds: 1,
    auth: {
      tokenSource: {
        url: `http://127.0.0.1:${tokenPort}/token-sigv4`,
        method: 'POST',
        body: { clientSecret: '${TEST_BODY_SECRET}' },
        tokenPath: 'data.accessToken',
        awsSigV4: {
          region: 'us-east-1', service: 'lambda', accessKeyId: '${TEST_AWS_ACCESS_KEY_ID}', secretAccessKey: '${TEST_AWS_SECRET_ACCESS_KEY}',
        },
      },
      header: 'accesstoken',
      scheme: '',
    },
    streams: [{ ...STREAM, hold: { maxSilenceSeconds: 5 } }],
  }));
  const child = spawn(process.execPath, ['src/index.js'], {
    cwd: path.join(__dirname, '..'),
    env: {
      ...process.env,
      CONFIG: file,
      PORT: String(port),
      TEST_BODY_SECRET: BODY_SECRET,
      TEST_AWS_ACCESS_KEY_ID: DEMO_KEY.accessKeyId,
      TEST_AWS_SECRET_ACCESS_KEY: DEMO_KEY.secretAccessKey,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout.on('data', (c) => { output += c; });
  child.stderr.on('data', (c) => { output += c; });
  const exited = new Promise((resolve) => child.on('exit', resolve));
  let scraped = '';
  try {
    await until(() => output.split('"msg":"stream ok"').length > 3 && issued.length >= 3, 8000);
    // the token endpoint goes away: refreshes fail, then the token expires and the checks fail
    await close(tokenServer);
    await until(() => output.includes('auth: the token expired'), 6000);
    for (const route of ['/', '/metrics', '/healthz']) scraped += await (await fetch(`http://127.0.0.1:${port}${route}`)).text();
    // back again: the checks recover without a restart
    tokenServer = await startTokenServer({ port: tokenPort, ttlSeconds: 2, onIssue: (t) => issued.push(t) });
    const failedAt = output.length;
    await until(() => output.slice(failedAt).includes('"msg":"stream ok"'), 15000);
  } finally {
    child.kill('SIGTERM');
  }
  await exited;
  await close(tokenServer);

  assert.match(output, /"msg":"auth token refreshed"/);
  assert.match(output, /"msg":"auth token refresh failed, keeping the last good token"/);
  assert.match(scraped, /^grpc_streams_checker_auth_token_refresh_total\{result="ok"\} [1-9]\d*$/m);
  assert.match(scraped, /^grpc_streams_checker_auth_token_refresh_total\{result="error"\} [1-9]\d*$/m);
  assert.match(scraped, /^grpc_streams_checker_auth_token_last_refresh_timestamp_seconds \d+(\.\d+)?$/m);
  assert.ok(issued.length >= 4);
  for (const secret of [...issued, DEMO_KEY.secretAccessKey, BODY_SECRET]) {
    assert.ok(!output.includes(secret), 'a token, the secret key or the body is in the log');
    assert.ok(!scraped.includes(secret), 'a token, the secret key or the body is in /metrics or the landing page');
  }
  // the token's signature part alone is not in the log either
  for (const token of issued) assert.ok(!output.includes(token.split('.')[2]));
});
