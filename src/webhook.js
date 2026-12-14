/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const { URL } = require('node:url');
const logger = require('./logger');

const TIMEOUT_MS = 5000;

/**
 * Track the state of each stream ('ok' or 'failing') and tell whether a
 * check result is a change worth a notification: ok -> failing,
 * failing -> ok, or a first check that fails. A first check that passes is
 * silent.
 *
 * @return {{update: Function, drop: Function}} update(key, result) returns
 *   { previousState, state } on a change, else null; drop(key) forgets a stream
 */
function stateTracker() {
  const states = new Map();
  return {
    update(key, result) {
      const state = result === 'ok' ? 'ok' : 'failing';
      const previousState = states.has(key) ? states.get(key) : null;
      states.set(key, state);
      if (state === previousState || (previousState === null && state === 'ok')) return null;
      return { previousState, state };
    },
    drop: (key) => states.delete(key),
  };
}

/**
 * POST `body` as JSON to `webhook.url`. Never rejects: a timeout, a network
 * error or a non-2xx answer is logged as a warning with the URL's host only
 * (the URL and the headers often carry tokens).
 *
 * @param {{url: string, headers?: object}} webhook validated config
 * @param {object} body notification
 * @return {Promise<boolean>} true if the receiver answered 2xx
 */
async function notify(webhook, body) {
  const host = new URL(webhook.url).host;
  try {
    const res = await fetch(webhook.url, {
      method: 'POST',
      headers: { ...webhook.headers, 'content-type': 'application/json' },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
    await res.arrayBuffer().catch(() => {});
    if (!res.ok) {
      logger.warn({ stream: body.stream, host, status: res.status }, 'webhook notification rejected');
      return false;
    }
    logger.debug({ stream: body.stream, host, state: body.state }, 'webhook notified');
    return true;
  } catch (err) {
    const reason = err.cause && err.cause.code ? err.cause.code : err.message;
    logger.warn({ stream: body.stream, host, err: reason }, 'webhook notification failed');
    return false;
  }
}

module.exports = { stateTracker, notify, TIMEOUT_MS };
