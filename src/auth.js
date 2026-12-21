/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const fs = require('node:fs');
const { URL } = require('node:url');
const grpc = require('@grpc/grpc-js');
const logger = require('./logger');
const metrics = require('./metrics');
const { dig } = require('./validate');
const { signV4 } = require('./sigv4');

// A failed fetch from a token URL is tried again after 5 s, doubling up to 60 s;
// the next fetch after a good one comes 1 s later at the soonest. Tests pass shorter ones.
const TIMING = { retryStartMs: 5000, retryMaxMs: 60000, minRefreshMs: 1000 };
const DEFAULT_TIMEOUT_SECONDS = 15;

/**
 * Build gRPC call metadata for a stream.
 *
 * Default behaviour is no auth. The token, `auth.token` or the current one of
 * `auth.tokenSource` (useTokenSource), goes into the header `auth.header`
 * (default `authorization`) as `<auth.scheme> <token>` (default scheme
 * `Bearer`; an empty scheme sends the bare token). `auth.metadata` sets
 * arbitrary headers. `auth.token` and `auth.metadata` support `${ENV_VAR}`
 * expansion so secrets stay out of the config file.
 *
 * Throws, with a message that never carries the token, when the token
 * source has no usable token (none fetched yet, or the last one expired).
 *
 * @param {object} [auth] optional auth config
 * @return {grpc.Metadata}
 */
function buildMetadata(auth) {
  const md = new grpc.Metadata();
  if (!auth) return md;
  const token = auth.tokenSource ? currentToken() : expandEnv(auth.token || '');
  if (token) {
    const scheme = auth.scheme ?? 'Bearer';
    try {
      md.set(auth.header || 'authorization', scheme ? `${scheme} ${token}` : token);
    } catch {
      // grpc-js would quote the value in its error
      throw new Error('auth: the token has characters a gRPC header cannot carry');
    }
  }
  if (auth.metadata) {
    for (const [key, value] of Object.entries(auth.metadata)) {
      md.set(key, expandEnv(String(value)));
    }
  }
  return md;
}

function expandEnv(value, env = process.env) {
  return value.replace(/\$\{([A-Za-z0-9_]+)\}/g, (_, name) => env[name] || '');
}

/** `value` with every string in it expanded (the JSON body of a token request). */
function expandDeep(value) {
  if (typeof value === 'string') return expandEnv(value);
  if (Array.isArray(value)) return value.map(expandDeep);
  if (value && typeof value === 'object') return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, expandDeep(v)]));
  return value;
}

/** Unix ms of the `exp` claim of a JWT, or null for any other token. */
function jwtExpiry(token) {
  const parts = token.split('.');
  if (parts.length !== 3) return null;
  try {
    const { exp } = JSON.parse(Buffer.from(parts[1], 'base64url').toString('utf8'));
    return typeof exp === 'number' && Number.isFinite(exp) ? exp * 1000 : null;
  } catch {
    return null;
  }
}

// ---- token sources (auth.tokenSource) ------------------------------------------

let active = null; // the running source: { key, token(), stop() }

/** The token of the running source; throws a clear error when there is none to use. */
function currentToken() {
  if (!active) throw new Error('auth: the token source is not started');
  return active.token();
}

/** The held token, or an error that says why there is none (never the token itself). */
function usable(held, lastError, pending) {
  if (!held) throw new Error(`auth: no token yet: ${lastError || pending}`);
  if (held.expiresAt !== null && Date.now() >= held.expiresAt) {
    const ago = Math.round((Date.now() - held.expiresAt) / 1000);
    throw new Error(`auth: the token expired ${ago}s ago and no new one could be fetched: ${lastError || pending}`);
  }
  return held.value;
}

/** A token as a header can carry it: printable ASCII, no spaces. */
function checkTokenText(value, where) {
  if (!value) throw new Error(`${where} is empty`);
  if (!/^[\x21-\x7e]+$/.test(value)) throw new Error(`${where} has characters a header cannot carry`);
  return value;
}

/**
 * Token from a file, read again whenever its mtime or size changes, so a
 * sidecar or a mounted secret can rotate it. A failed read keeps the last
 * good token.
 */
function fileSource(spec) {
  let held = null;
  let lastError = null;
  let seen = null; // mtime and size of the file the held token came from
  const read = () => {
    try {
      const st = fs.statSync(spec.file);
      const stamp = `${st.mtimeMs}:${st.size}`;
      if (held && stamp === seen) return;
      const value = checkTokenText(fs.readFileSync(spec.file, 'utf8').trim(), 'the token file');
      held = { value, expiresAt: jwtExpiry(value) };
      seen = stamp;
      lastError = null;
      metrics.authTokenRefreshTotal.inc({ result: 'ok' });
      metrics.authTokenLastRefresh.set(Date.now() / 1000);
      logger.info({ expiresAt: held.expiresAt && new Date(held.expiresAt).toISOString() }, 'auth token read from file');
    } catch (err) {
      const reason = err.code ? `cannot read the token file: ${err.code}` : err.message;
      if (reason !== lastError) logger.warn({ err: reason }, 'auth token file read failed, keeping the last good token');
      lastError = reason;
      metrics.authTokenRefreshTotal.inc({ result: 'error' });
    }
  };
  read();
  return {
    ready: Promise.resolve(),
    token() {
      read();
      return usable(held, lastError, 'the token file holds no newer token');
    },
    stop() {},
  };
}

/**
 * Fetch one token from `spec.url`. Errors name the host and what went wrong,
 * never the URL, a header, the body or the answer: they may carry secrets.
 */
async function fetchToken(spec) {
  const url = expandEnv(spec.url);
  const host = new URL(url).host;
  const method = spec.method || (spec.body === undefined ? 'GET' : 'POST');
  let headers = Object.fromEntries(Object.entries(spec.headers || {}).map(([k, v]) => [k.toLowerCase(), expandEnv(v)]));
  let body;
  if (typeof spec.body === 'string') {
    body = expandEnv(spec.body);
  } else if (spec.body !== undefined) {
    body = JSON.stringify(expandDeep(spec.body));
    headers['content-type'] ??= 'application/json';
  }
  if (spec.awsSigV4) {
    const a = spec.awsSigV4;
    headers = signV4({
      method, url, headers, body,
    }, {
      region: a.region,
      service: a.service,
      accessKeyId: expandEnv(a.accessKeyId),
      secretAccessKey: expandEnv(a.secretAccessKey),
      sessionToken: a.sessionToken ? expandEnv(a.sessionToken) : '',
    }).headers;
    delete headers.host; // fetch sends the same one, from the URL
  }

  const timeoutSeconds = spec.timeoutSeconds || DEFAULT_TIMEOUT_SECONDS;
  let res;
  let text;
  try {
    // A redirect is an error: the signed or secret headers stay with the host they were meant for.
    res = await fetch(url, {
      method, headers, body, redirect: 'manual', signal: AbortSignal.timeout(timeoutSeconds * 1000),
    });
    text = await res.text();
  } catch (err) {
    const reason = err.name === 'TimeoutError' ? `no answer within ${timeoutSeconds}s` : (err.cause && err.cause.code) || 'request failed';
    throw new Error(`token endpoint ${host}: ${reason}`, { cause: err });
  }
  if (!res.ok) throw new Error(`token endpoint ${host} answered HTTP ${res.status}`);
  let value = text;
  if (spec.tokenPath) {
    let doc;
    try { doc = JSON.parse(text); } catch { throw new Error(`token endpoint ${host} answered with no JSON`); }
    value = dig(doc, spec.tokenPath);
    if (typeof value !== 'string') throw new Error(`token endpoint ${host}: the answer has no string at "${spec.tokenPath}"`);
  }
  return checkTokenText(value.trim(), `the token from ${host}`);
}

/**
 * Token from an HTTP(S) endpoint, fetched at start and again before it
 * expires: every `refreshSeconds`, or at 80% of the remaining life of a JWT
 * with `exp`. A failed fetch keeps the last good token (until its `exp`) and
 * is tried again after 5 s, doubling up to 60 s.
 */
function urlSource(spec, timing) {
  let held = null;
  let lastError = null;
  let stopped = false;
  let timer;
  let retryMs = timing.retryStartMs;
  const later = (ms, fn) => {
    timer = setTimeout(fn, ms);
    timer.unref();
  };

  const run = async () => {
    try {
      const value = await fetchToken(spec);
      if (stopped) return;
      const expiresAt = jwtExpiry(value);
      if (expiresAt !== null && expiresAt <= Date.now()) throw new Error('the token endpoint gave a token that has expired already');
      if (!spec.refreshSeconds && expiresAt === null) {
        throw new Error('the token is not a JWT with "exp": set "refreshSeconds" in auth.tokenSource');
      }
      const nextMs = Math.max(spec.refreshSeconds ? spec.refreshSeconds * 1000 : 0.8 * (expiresAt - Date.now()), timing.minRefreshMs);
      held = { value, expiresAt };
      lastError = null;
      retryMs = timing.retryStartMs;
      metrics.authTokenRefreshTotal.inc({ result: 'ok' });
      metrics.authTokenLastRefresh.set(Date.now() / 1000);
      logger.info({
        expiresAt: expiresAt && new Date(expiresAt).toISOString(), nextRefreshInSeconds: Math.round(nextMs / 1000),
      }, 'auth token refreshed');
      later(nextMs, run);
    } catch (err) {
      if (stopped) return;
      lastError = err.message;
      metrics.authTokenRefreshTotal.inc({ result: 'error' });
      logger.warn({
        err: lastError,
        retryInSeconds: retryMs / 1000,
        tokenExpiresAt: held && held.expiresAt ? new Date(held.expiresAt).toISOString() : null,
      }, held ? 'auth token refresh failed, keeping the last good token' : 'auth token fetch failed, no token yet');
      later(retryMs, run);
      retryMs = Math.min(retryMs * 2, timing.retryMaxMs);
    }
  };

  return {
    ready: run(),
    token: () => usable(held, lastError, 'the next fetch is still running'),
    stop() {
      stopped = true;
      clearTimeout(timer);
    },
  };
}

/**
 * Run the token source of `auth.tokenSource`, if any: start it when it is new
 * or its settings changed (the running one keeps serving until the new one
 * has made its first fetch), keep it when unchanged, stop it when the config
 * has none. Resolves once the first fetch of a new source has succeeded or
 * failed; a failure is logged and retried in the background.
 *
 * @param {object} [auth] auth config
 * @param {object} [timing] { retryStartMs, retryMaxMs, minRefreshMs }
 */
async function useTokenSource(auth, timing = TIMING) {
  const spec = auth && auth.tokenSource;
  const key = spec ? JSON.stringify(spec) : null;
  if (active && active.key === key) return;
  if (!spec) {
    if (active) active.stop();
    active = null;
    metrics.removeAuthSeries();
    return;
  }
  metrics.startAuthSeries();
  const next = spec.file ? fileSource(spec) : urlSource(spec, timing);
  next.key = key;
  await next.ready;
  if (active) active.stop();
  active = next;
}

module.exports = {
  buildMetadata, expandEnv, useTokenSource, jwtExpiry, TIMING,
};
