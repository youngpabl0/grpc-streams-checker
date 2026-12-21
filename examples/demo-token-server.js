#!/usr/bin/env node
/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * Demo token endpoint for "auth.tokenSource": issues short-lived JWTs that
 * `demo-server.js --require-token=<header>` accepts.
 *
 *   node examples/demo-token-server.js --port=8081 --ttl=60
 *
 *   POST /token        -> {"data":{"accessToken":"<JWT valid --ttl seconds>"}}
 *   POST /token-sigv4  -> the same, only for a request signed with AWS
 *                         Signature Version 4 by the demo key (region
 *                         us-east-1, service lambda, like a Lambda function
 *                         URL with IAM auth); otherwise HTTP 403
 *
 * The JWTs are HS256, signed with DEMO_TOKEN_KEY. The demo key is
 * DEMO_AWS_ACCESS_KEY_ID / DEMO_AWS_SECRET_ACCESS_KEY. All three have demo
 * defaults: this is a demo, not an identity provider.
 */
'use strict';

const crypto = require('node:crypto');
const http = require('node:http');
const { URL } = require('node:url');

const TOKEN_KEY = process.env.DEMO_TOKEN_KEY || 'demo-token-signing-key';
const DEMO_KEY = {
  accessKeyId: process.env.DEMO_AWS_ACCESS_KEY_ID || 'AKIDDEMOEXAMPLE',
  secretAccessKey: process.env.DEMO_AWS_SECRET_ACCESS_KEY || 'demo/secret/access/key/EXAMPLE',
  region: 'us-east-1',
  service: 'lambda',
};

const b64 = (obj) => Buffer.from(JSON.stringify(obj)).toString('base64url');
const sign = (data) => crypto.createHmac('sha256', TOKEN_KEY).update(data).digest('base64url');

/** A JWT valid for `ttlSeconds`. */
function issueToken(ttlSeconds) {
  const now = Math.floor(Date.now() / 1000);
  const data = `${b64({ alg: 'HS256', typ: 'JWT' })}.${b64({
    sub: 'demo', iat: now, exp: now + ttlSeconds, jti: crypto.randomUUID(),
  })}`;
  return `${data}.${sign(data)}`;
}

/** Unix ms at which `token` expires, or an Error saying why it is not valid now. */
function verifyToken(token) {
  const parts = String(token || '').split('.');
  if (parts.length !== 3) return new Error('no token');
  const good = Buffer.from(sign(`${parts[0]}.${parts[1]}`));
  const given = Buffer.from(parts[2]);
  if (good.length !== given.length || !crypto.timingSafeEqual(good, given)) return new Error('bad token signature');
  const { exp } = JSON.parse(Buffer.from(parts[1], 'base64url').toString('utf8'));
  if (!(exp * 1000 > Date.now())) return new Error('token expired');
  return exp * 1000;
}

const sha256 = (data) => crypto.createHash('sha256').update(data).digest('hex');
const hmac = (key, data) => crypto.createHmac('sha256', key).update(data).digest();
const enc = (s) => encodeURIComponent(s).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);

/**
 * Recompute the SigV4 signature of a received request from what arrived (an
 * implementation of its own, apart from the checker's signer) and compare.
 * Returns null for a good signature, else the reason.
 */
function checkSigV4(req, body, key = DEMO_KEY) {
  const m = /^AWS4-HMAC-SHA256 Credential=([^/]+)\/(\d{8})\/([^/]+)\/([^/]+)\/aws4_request, SignedHeaders=([a-z0-9;-]+), Signature=([0-9a-f]{64})$/
    .exec(req.headers.authorization || '');
  if (!m) return 'no SigV4 authorization header';
  const [, accessKeyId, day, region, service, signed, signature] = m;
  if (accessKeyId !== key.accessKeyId || region !== key.region || service !== key.service) return 'unknown key or wrong scope';
  const amzDate = req.headers['x-amz-date'] || '';
  const at = Date.parse(amzDate.replace(/^(\d{4})(\d\d)(\d\d)T(\d\d)(\d\d)(\d\d)Z$/, '$1-$2-$3T$4:$5:$6Z'));
  if (!amzDate.startsWith(day) || !(Math.abs(Date.now() - at) < 5 * 60 * 1000)) return 'x-amz-date missing, off the scope or more than 5 minutes off';
  const names = signed.split(';');
  if (!names.includes('host') || !names.includes('x-amz-date')) return 'host and x-amz-date must be signed';
  const url = new URL(req.url, 'http://local');
  const canonical = [
    req.method,
    url.pathname.split('/').map(enc).join('/'),
    [...url.searchParams].map(([k, v]) => `${enc(k)}=${enc(v)}`).sort().join('&'),
    names.map((n) => `${n}:${String(req.headers[n] ?? '').trim().replace(/\s+/g, ' ')}\n`).join(''),
    signed,
    sha256(body),
  ].join('\n');
  const toSign = ['AWS4-HMAC-SHA256', amzDate, `${day}/${region}/${service}/aws4_request`, sha256(canonical)].join('\n');
  let k = `AWS4${key.secretAccessKey}`;
  for (const part of [day, region, service, 'aws4_request']) k = hmac(k, part);
  const expected = Buffer.from(hmac(k, toSign).toString('hex'));
  return crypto.timingSafeEqual(expected, Buffer.from(signature)) ? null : 'signature does not match';
}

/** Start the token endpoint; `onIssue(token)` sees every token it hands out. */
function startTokenServer({ port = 0, ttlSeconds = 60, key = DEMO_KEY, onIssue = () => {} } = {}) {
  const server = http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      const body = Buffer.concat(chunks).toString('utf8');
      const route = req.url.split('?')[0];
      if (req.method !== 'POST' || !['/token', '/token-sigv4'].includes(route)) {
        res.statusCode = 404;
        return res.end();
      }
      const problem = route === '/token-sigv4' ? checkSigV4(req, body, key) : null;
      if (problem) {
        res.statusCode = 403;
        return res.end(JSON.stringify({ message: problem }));
      }
      const token = issueToken(ttlSeconds);
      onIssue(token);
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify({ data: { accessToken: token, expiresIn: ttlSeconds } }));
    });
  });
  return new Promise((resolve) => { server.listen(port, () => resolve(server)); });
}

if (require.main === module) {
  const flag = (name) => (process.argv.find((a) => a.startsWith(`--${name}=`)) || '').slice(name.length + 3) || undefined;
  const ttlSeconds = Number(flag('ttl') || 60);
  let issued = 0;
  startTokenServer({ port: Number(flag('port') || 8081), ttlSeconds, onIssue: () => { issued += 1; } }).then((server) => {
    console.log(`demo token endpoint on :${server.address().port}, tokens valid ${ttlSeconds}s`);
    setInterval(() => console.log(`tokens issued: ${issued}`), 60000).unref();
  });
}

module.exports = {
  issueToken, verifyToken, checkSigV4, startTokenServer, DEMO_KEY,
};
