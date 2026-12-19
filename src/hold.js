/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const grpc = require('@grpc/grpc-js');
const { buildMetadata } = require('./auth');
const { validateFrame } = require('./validate');
const { streamContext, loadService, findMethod } = require('./checker');

// Wait before reopening: 1 s, doubling up to 30 s, back to 1 s once a frame arrives.
const BACKOFF_START_MS = 1000;
const BACKOFF_MAX_MS = 30000;

const VALID = { rule: null, detail: null };

const codeName = (code) => (code === undefined ? null : grpc.status[code] || String(code));

/**
 * Hold one server-streaming subscription open, the way a long-lived client
 * does, and report what happens to it. The stream opens with the target, TLS,
 * auth metadata, request and schema of the check (`streamDef`, `opts` as for
 * checkStream), on its own connection and with no deadline, and is read until
 * it ends. It ends by `silence` (no frame for `streamDef.hold.maxSilenceSeconds`;
 * the hold cancels it), `ended` (the server closed it with status OK) or
 * `error` (any other status). Then it is opened again after a backoff.
 * With `streamDef.expect` every frame is also checked against its `fields`,
 * `match` and `range` rules (validateFrame); an invalid frame neither ends
 * nor resets the stream. `expect.changes` and `freshness` are left to the
 * periodic check.
 *
 * `onEvent(event)` gets:
 * - `{ type: 'frame', time, rule, error }` for every frame (unix ms); `rule`
 *   and `error` name the first `expect` rule the frame failed, both null for
 *   a valid frame or a stream without `expect`;
 * - `{ type: 'delivering' }` on the first frame of every opened stream;
 * - `{ type: 'reset', reason, code, error, ageSeconds, frames }` when a stream
 *   that delivered at least one frame ends (`ageSeconds` since it was opened);
 * - `{ type: 'retry', failures, code, error, delayMs }` when an attempt ends
 *   without a frame (target down, permanent silence); `failures` counts such
 *   attempts in a row, `delayMs` is the wait before the next one;
 * - `{ type: 'unsupported', error }` when the method is not server-streaming;
 *   the hold then stops for good.
 *
 * A cancel by stop() reports nothing.
 *
 * @param {object} streamDef stream definition from config, with `hold`
 * @param {object} opts { addr, tls, timeoutMs, auth, includeDirs }
 * @param {Function} onEvent event callback
 * @param {object} [timers] { setTimeout, clearTimeout }, replaceable in tests
 * @return {Function} stop()
 */
function startHold(streamDef, opts, onEvent, timers = { setTimeout, clearTimeout }) {
  const silenceMs = streamDef.hold.maxSilenceSeconds * 1000;
  const ctx = streamContext(streamDef, opts);
  let stopped = false;
  let delayMs = BACKOFF_START_MS;
  let failures = 0;
  let reopenTimer;
  let cancel = () => {};

  const reopen = () => {
    reopenTimer = timers.setTimeout(open, delayMs);
    delayMs = Math.min(delayMs * 2, BACKOFF_MAX_MS);
  };
  const noFrame = (code, error) => {
    failures += 1;
    onEvent({ type: 'retry', failures, code, error, delayMs });
    reopen();
  };

  async function open() {
    let ServiceCtor;
    try {
      ServiceCtor = await loadService(streamDef, ctx);
    } catch (err) {
      if (!stopped) noFrame(codeName(err.code), err.message);
      return;
    }
    if (stopped) return;
    const method = findMethod(ServiceCtor, streamDef.method);
    if (!method || method.requestStream || !method.responseStream) {
      const kind = !method ? 'not found' : method.requestStream ? 'not server-streaming' : 'unary';
      onEvent({ type: 'unsupported', error: `method "${streamDef.method}" is ${kind}; hold needs a server-streaming method` });
      return;
    }

    // Own connection: through the global subchannel pool grpc-js would put this
    // stream on the connection of the checks of the same target.
    const client = new ServiceCtor(ctx.target, ctx.creds, { 'grpc.use_local_subchannel_pool': 1 });
    const openedAt = Date.now();
    let lastFrameAt = openedAt;
    let frames = 0;
    let done = false;
    let silenceTimer;
    let call;

    const end = (reason, code, error) => {
      if (done) return;
      done = true;
      timers.clearTimeout(silenceTimer);
      try { if (call) call.cancel(); } catch { /* ignore */ }
      client.close();
      if (stopped) return;
      if (frames === 0) return noFrame(code, error);
      failures = 0;
      onEvent({
        type: 'reset', reason, code, error, ageSeconds: (Date.now() - openedAt) / 1000, frames,
      });
      reopen();
    };
    cancel = () => end();

    // One timer per silence window, not one per frame: it fires when the window
    // since the last frame may be over and waits on if a frame came meanwhile.
    const watch = () => {
      const quietMs = Date.now() - lastFrameAt;
      if (quietMs >= silenceMs) return end('silence', null, `no frame for ${streamDef.hold.maxSilenceSeconds}s`);
      silenceTimer = timers.setTimeout(watch, silenceMs - quietMs);
    };
    silenceTimer = timers.setTimeout(watch, silenceMs);

    try {
      call = client[streamDef.method](streamDef.request || {}, buildMetadata(opts.auth));
    } catch (err) {
      return end('error', null, err.message);
    }
    call.on('data', (frame) => {
      if (done) return;
      frames += 1;
      lastFrameAt = Date.now();
      if (frames === 1) {
        delayMs = BACKOFF_START_MS;
        onEvent({ type: 'delivering' });
      }
      const verdict = streamDef.expect ? validateFrame(frame, streamDef.expect) : VALID;
      onEvent({
        type: 'frame', time: lastFrameAt, rule: verdict.rule, error: verdict.detail,
      });
    });
    call.on('error', () => {}); // the status event carries the outcome
    call.on('status', (s) => {
      if (s.code === grpc.status.OK) end('ended', 'OK', null);
      else end('error', codeName(s.code), s.details);
    });
  }

  open();
  return () => {
    stopped = true;
    timers.clearTimeout(reopenTimer);
    cancel();
  };
}

module.exports = { startHold, BACKOFF_START_MS, BACKOFF_MAX_MS };
