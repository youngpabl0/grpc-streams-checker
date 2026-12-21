/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { buildMetadata, jwtExpiry, useTokenSource } = require('../src/auth');
const metrics = require('../src/metrics');

test('no auth -> empty metadata', () => {
  const md = buildMetadata(undefined);
  assert.deepEqual(md.get('authorization'), []);
});

test('token becomes a Bearer authorization header', () => {
  const md = buildMetadata({ token: 'abc123' });
  assert.deepEqual(md.get('authorization'), ['Bearer abc123']);
});

test('${ENV} placeholders expand from the environment', () => {
  process.env.TEST_GRPC_TOKEN = 'from-env';
  const md = buildMetadata({ token: '${TEST_GRPC_TOKEN}' });
  assert.deepEqual(md.get('authorization'), ['Bearer from-env']);
  delete process.env.TEST_GRPC_TOKEN;
});

test('unset ${ENV} -> no authorization header', () => {
  delete process.env.TEST_GRPC_TOKEN_MISSING;
  const md = buildMetadata({ token: '${TEST_GRPC_TOKEN_MISSING}' });
  assert.deepEqual(md.get('authorization'), []);
});

test('custom metadata headers are set and expanded', () => {
  process.env.TEST_TENANT = 't-1';
  const md = buildMetadata({ metadata: { 'x-tenant': '${TEST_TENANT}', 'x-static': 'v' } });
  assert.deepEqual(md.get('x-tenant'), ['t-1']);
  assert.deepEqual(md.get('x-static'), ['v']);
  delete process.env.TEST_TENANT;
});

test('auth.header and auth.scheme: a header of choice, an empty scheme sends the bare token', () => {
  assert.deepEqual(buildMetadata({ token: 'abc', header: 'accesstoken', scheme: '' }).get('accesstoken'), ['abc']);
  assert.deepEqual(buildMetadata({ token: 'abc', scheme: 'Token' }).get('authorization'), ['Token abc']);
});

test('a token a header cannot carry fails with an error that does not quote it', () => {
  assert.throws(() => buildMetadata({ token: 'sec\nret' }), (err) => {
    assert.match(err.message, /characters a gRPC header cannot carry/);
    assert.doesNotMatch(err.message, /sec|ret/);
    return true;
  });
});

const jwt = (payload) => `${Buffer.from('{"alg":"none"}').toString('base64url')}.${Buffer.from(JSON.stringify(payload)).toString('base64url')}.sig`;

test('jwtExpiry reads exp of a JWT, null for anything else', () => {
  assert.equal(jwtExpiry(jwt({ exp: 1700000000 })), 1700000000000);
  assert.equal(jwtExpiry(jwt({ sub: 'x' })), null);
  assert.equal(jwtExpiry('opaque-token'), null);
  assert.equal(jwtExpiry('a.b.c'), null);
});

test('tokenSource without a started source -> clear error', () => {
  assert.throws(() => buildMetadata({ tokenSource: { file: '/x' } }), /token source is not started/);
});

const refreshes = async (result) => (await metrics.authTokenRefreshTotal.get()).values.find((v) => v.labels.result === result).value;

test('tokenSource.file: read again when the file changes, the last good token kept when it cannot be read', async () => {
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-token-')), 'token');
  fs.writeFileSync(file, 'first-token\n');
  const auth = { tokenSource: { file }, header: 'accesstoken', scheme: '' };
  await useTokenSource(auth);
  assert.deepEqual(buildMetadata(auth).get('accesstoken'), ['first-token']);
  assert.deepEqual(buildMetadata(auth).get('accesstoken'), ['first-token']);
  assert.equal(await refreshes('ok'), 1);
  assert.equal(await refreshes('error'), 0);

  fs.writeFileSync(file, 'second-token-rotated');
  assert.deepEqual(buildMetadata(auth).get('accesstoken'), ['second-token-rotated']);
  assert.equal(await refreshes('ok'), 2);
  assert.ok((await metrics.authTokenLastRefresh.get()).values[0].value > 0);

  fs.writeFileSync(file, '   \n');
  assert.deepEqual(buildMetadata(auth).get('accesstoken'), ['second-token-rotated']);
  fs.rmSync(file);
  assert.deepEqual(buildMetadata(auth).get('accesstoken'), ['second-token-rotated']);
  assert.equal(await refreshes('error'), 2);

  // an expired JWT is not sent: the check fails with a clear error instead
  fs.writeFileSync(file, jwt({ exp: Math.floor(Date.now() / 1000) - 30 }));
  assert.throws(() => buildMetadata(auth), /auth: the token expired \d+s ago and no new one could be fetched: the token file holds no newer token/);

  // a config without a token source stops exporting its series
  await useTokenSource(undefined);
  assert.equal(metrics.register.getSingleMetric('grpc_streams_checker_auth_token_refresh_total'), undefined);
  assert.throws(() => buildMetadata(auth), /not started/);
});

test('tokenSource.file that does not exist at start: no token yet, checks get a clear error', async () => {
  const auth = { tokenSource: { file: path.join(os.tmpdir(), 'gsc-no-such-token-file') } };
  await useTokenSource(auth);
  assert.throws(() => buildMetadata(auth), /auth: no token yet: cannot read the token file: ENOENT/);
  await useTokenSource(undefined);
});
