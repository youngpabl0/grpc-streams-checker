/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const path = require('path');
const dns = require('node:dns').promises;
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const { buildMetadata } = require('./auth');
const { validateFrame, dig, infoValues } = require('./validate');
const { LOADER_OPTS, resolveViaReflection } = require('./reflection');
const { checkFreshness } = require('./freshness');
const { serverStreamCall } = require('./grpcweb');

// Proto definitions are parsed once per (proto, includeDirs) and cached across checks.
const packageCache = new Map();

// Descriptors fetched through server reflection, cached per (address, TLS, service).
// The value is a Promise so concurrent checks of one service share one lookup.
const reflectionCache = new Map();

function parseProto(streamDef, includeDirs) {
  return protoLoader.loadSync(path.resolve(streamDef.proto), {
    ...LOADER_OPTS,
    // lets your proto `import "common/types.proto";` resolve
    includeDirs: (includeDirs || []).map((d) => path.resolve(d)),
  });
}

function loadFromProto(streamDef, includeDirs) {
  const cacheKey = `${streamDef.proto}::${(includeDirs || []).join(',')}`;
  let packageDef = packageCache.get(cacheKey);
  if (!packageDef) {
    packageDef = parseProto(streamDef, includeDirs);
    packageCache.set(cacheKey, packageDef);
  }
  return packageDef;
}

function reflectionKey(target, useTls, fqService) {
  return `${target}|${useTls ? 'tls' : 'plain'}|${fqService}`;
}

function loadFromReflection(streamDef, target, useTls, creds, opts) {
  const fqService = `${streamDef.package}.${streamDef.service}`;
  const key = reflectionKey(target, useTls, fqService);
  let pending = reflectionCache.get(key);
  if (!pending) {
    pending = resolveViaReflection({
      target,
      creds,
      symbol: fqService,
      metadata: buildMetadata(opts.auth),
      timeoutMs: opts.timeoutMs,
    });
    reflectionCache.set(key, pending);
    // A failed lookup is not kept: the next caller (a check or a held stream) asks again.
    pending.catch(() => { if (reflectionCache.get(key) === pending) reflectionCache.delete(key); });
  }
  return pending;
}

/** Forget every parsed proto and every descriptor fetched through reflection (tests, config reloads). */
function clearCaches() {
  packageCache.clear();
  reflectionCache.clear();
}

/** Target, TLS and credentials of a stream, the stream's settings over the config's. */
function streamContext(streamDef, opts) {
  const target = streamDef.addr || opts.addr;
  const useTls = streamDef.tls !== undefined ? streamDef.tls : opts.tls;
  const creds = useTls ? grpc.credentials.createSsl() : grpc.credentials.createInsecure();
  return { target, useTls, creds, opts };
}

/**
 * Host and port of a target "host:port", "[ipv6]:port" or "host" (port 443,
 * as grpc-js assumes), or null for other forms (a scheme such as dns:///,
 * unix:, ipv4:).
 */
function splitTarget(target) {
  const m = /^(?:\[([^\]\s]+)\]|([^\s:/[\]]+))(?::(\d{1,5}))?$/.exec(String(target));
  return m ? { host: m[1] || m[2], port: m[3] || '443' } : null;
}

/**
 * Every address of the target's host, IPv4 and IPv6, as sorted, unique
 * "ip:port" ("[ip]:port" for IPv6) strings. The lookup is the one grpc-js
 * makes for the name (dns.lookup, all addresses), so /etc/hosts and search
 * domains count. Rejects with "cannot resolve <host>: <code>".
 */
async function resolveEndpoints(target) {
  const { host, port } = splitTarget(target);
  let found;
  try {
    found = await dns.lookup(host, { all: true });
  } catch (err) {
    throw new Error(`cannot resolve ${host}: ${err.code || err.message}`, { cause: err });
  }
  if (!found.length) throw new Error(`cannot resolve ${host}: no addresses`);
  const endpoints = found.map(({ address, family }) => (family === 6 ? `[${address}]:${port}` : `${address}:${port}`));
  return [...new Set(endpoints)].sort();
}

/** The method descriptor of `name` (as in the config or as in the proto), or undefined. */
function findMethod(ServiceCtor, name) {
  return ServiceCtor.service[name] || Object.values(ServiceCtor.service).find((m) => m.originalName === name);
}

/** "unary", "server-streaming", "client-streaming" or "bidirectional", from a method descriptor. */
function methodKind(method) {
  if (method.requestStream) return method.responseStream ? 'bidirectional' : 'client-streaming';
  return method.responseStream ? 'server-streaming' : 'unary';
}

/**
 * Settings of `streamDef` that the method cannot honour, as messages ([] if
 * none). A unary or client-streaming method returns one response, so the
 * settings that compare frames and a per-stream `minFrames` above 1 do not
 * fit it. The checker fails such a check with result error; config.js stops
 * at startup when the method is known from the proto file.
 */
function methodProblems(streamDef, method) {
  const kind = methodKind(method);
  const name = streamDef.method;
  const problems = [];
  if (streamDef.transport === 'grpc-web' && method.requestStream) {
    problems.push(`grpc-web has no client-streaming or bidirectional calls; ${name} is ${kind}`);
  }
  if (!method.requestStream && streamDef.requests) {
    problems.push(`"requests" needs a client-streaming or bidirectional method; ${name} is ${kind} and takes one "request"`);
  }
  if (kind !== 'bidirectional' && streamDef.teardown) {
    problems.push(`"teardown" needs a bidirectional method; ${name} is ${kind}`);
  }
  if (!method.responseStream) {
    const set = [
      ['maxGapMs', streamDef.maxGapMs !== undefined], ['expectedGapMs', streamDef.expectedGapMs !== undefined],
      ['expect.changes', Boolean(streamDef.expect && streamDef.expect.changes)],
    ].filter(([, on]) => on).map(([key]) => `"${key}"`);
    if (set.length) problems.push(`${set.join(', ')} ${set.length > 1 ? 'compare' : 'compares'} response frames; ${name} is ${kind} and returns one response`);
    if (streamDef.minFrames > 1) problems.push(`"minFrames" ${streamDef.minFrames} needs a streaming response; ${name} is ${kind} and returns one response`);
  }
  return problems;
}

/**
 * The method descriptor of a stream with a `proto` file, read from that file,
 * or undefined when the service or method is not in it. Throws when the file
 * does not load. The file is read anew, not from the cache of the checks, so a
 * config reload sees a changed file. Reflection streams learn their method
 * only from the server.
 */
function protoMethod(streamDef, includeDirs) {
  const ServiceCtor = dig(grpc.loadPackageDefinition(parseProto(streamDef, includeDirs)), `${streamDef.package}.${streamDef.service}`);
  return typeof ServiceCtor === 'function' ? findMethod(ServiceCtor, streamDef.method) : undefined;
}

/** The client constructor of the stream's service, from its proto or through server reflection. */
async function loadService(streamDef, ctx) {
  const packageDef = streamDef.reflection
    ? await loadFromReflection(streamDef, ctx.target, ctx.useTls, ctx.creds, ctx.opts)
    : loadFromProto(streamDef, ctx.opts.includeDirs);
  const root = grpc.loadPackageDefinition(packageDef);
  const ServiceCtor = dig(root, `${streamDef.package}.${streamDef.service}`);
  if (typeof ServiceCtor !== 'function') {
    const source = streamDef.reflection ? `server reflection at ${ctx.target}` : streamDef.proto;
    throw new Error(`service "${streamDef.package}.${streamDef.service}" not found in ${source}`);
  }
  return ServiceCtor;
}

/**
 * Open one RPC and consume it like a real client.
 *
 * The method descriptor picks the call shape. A server-streaming or unary
 * method gets `streamDef.request`. A bidirectional or client-streaming method
 * gets the frames in `streamDef.requests` (or `request` as a single frame),
 * written `requestDelayMs` apart; a client stream then half-closes.
 *
 * The check collects up to `minFrames` frames (default 1; always 1 for a
 * unary or client-streaming method, whose one response counts as the one
 * frame) within `timeoutMs`, validating
 * each frame's payload against `streamDef.expect`, and passes once every
 * request frame has been sent too. It measures time-to-first-frame and the
 * largest inter-frame gap, then cancels the stream. With `maxFirstFrameMs`
 * or `maxGapMs` the check ends as soon as the first frame, or the next frame
 * while frames are still missing, is later than the limit (`slow_first_frame`,
 * `frame_gap`); `expect.changes` fails a check in which a listed field kept
 * one value in every frame. A bidirectional stream
 * is left like a real client leaves it: the `teardown` frames, if any, then a
 * half-close and a wait for the server to end the call (the call deadline
 * bounds the wait).
 *
 * Never rejects: always resolves to a structured result so one bad stream
 * cannot take down the whole run.
 *
 * The schema comes from `streamDef.proto` or, with `streamDef.reflection`,
 * from the server reflection API of the target (cached per address).
 *
 * With `streamDef.transport` "grpc-web" a server-streaming or unary call goes over
 * grpc-web (HTTP, `application/grpc-web+proto`) like a browser client's,
 * with the same assertions.
 *
 * With `streamDef.probesPerRun` K above 1 the run makes K calls at once, each
 * on its own connection, and resolves to their merged outcome (mergeProbes).
 *
 * With `opts.endpoint` ("ip:port", one address of the target from
 * resolveEndpoints) the call connects to that address and still names the
 * target's host in TLS (server name and certificate check) and in the
 * HTTP/2 authority, so certificates and virtual hosts work as through the name.
 *
 * @param {object} streamDef stream definition from config
 * @param {object} opts { addr, tls, timeoutMs, minFrames, auth, includeDirs, endpoint }
 * @return {Promise<{
 *   result: 'ok'|'timeout'|'insufficient_frames'|'slow_first_frame'|'frame_gap'|
 *           'validation_failed'|'stale'|'error',
 *   firstFrameMs: number, maxGapMs: number, frames: number,
 *   code: ?string, error: ?string, failedRule: ?string,
 *   dataAgeSeconds: ?number  (largest data age seen, only with streamDef.freshness),
 *   probes, probesOk, framesReceived: number  (only with probesPerRun above 1),
 *   info: object  (only for a passed check of a stream with infoLabels: the
 *                  label values from its last frame, infoValues())
 * }>}
 */
function checkStream(streamDef, opts) {
  const probes = streamDef.probesPerRun || 1;
  // Several probes each take their own connection: grpc-js otherwise shares one
  // connection between clients of the same target through its global subchannel
  // pool, and a balancer that picks a backend per connection would see one client.
  const ctx = { ...streamContext(streamDef, opts), ownConnection: probes > 1, endpoint: opts.endpoint };
  const { target, useTls } = ctx;

  return loadService(streamDef, ctx).then(
    (ServiceCtor) => Promise.all(Array.from({ length: probes }, () => runStream(ServiceCtor, streamDef, ctx))),
    (err) => Array(probes).fill({
      result: 'error', firstFrameMs: 0, maxGapMs: 0, frames: 0,
      code: err.code !== undefined && grpc.status[err.code] ? grpc.status[err.code] : null,
      error: err.message, failedRule: null, dataAgeSeconds: null,
    }),
  ).then(mergeProbes).then((out) => {
    // Any error drops the cached descriptors: a failed lookup is retried and a
    // server redeployed with a changed schema is re-resolved on the next run.
    if (streamDef.reflection && out.result === 'error') {
      reflectionCache.delete(reflectionKey(target, useTls, `${streamDef.package}.${streamDef.service}`));
    }
    return out;
  });
}

/**
 * One outcome for a run of several probes (`probesPerRun`); a single probe's
 * outcome is returned as it is. The run is ok only if every probe is ok;
 * otherwise result, code, error and failedRule come from the first failed
 * probe. The timings and the data age are the largest any probe measured,
 * `frames` the fewest any probe got, so the first-frame histogram and the gap
 * gauge, which need `frames`, are fed only when every probe measured them.
 * Added: `framesReceived` (all probes together), `probes` and `probesOk`.
 */
function mergeProbes(outs) {
  if (outs.length === 1) return outs[0];
  const failed = outs.find((o) => o.result !== 'ok');
  const ages = outs.map((o) => o.dataAgeSeconds).filter((a) => a != null);
  return {
    ...(failed || outs[0]),
    firstFrameMs: Math.max(...outs.map((o) => o.firstFrameMs)),
    maxGapMs: Math.max(...outs.map((o) => o.maxGapMs)),
    frames: Math.min(...outs.map((o) => o.frames)),
    framesReceived: outs.reduce((sum, o) => sum + o.frames, 0),
    dataAgeSeconds: ages.length ? Math.max(...ages) : null,
    probes: outs.length,
    probesOk: outs.filter((o) => o.result === 'ok').length,
  };
}

function runStream(ServiceCtor, streamDef, ctx) {
  const { target, useTls, creds, opts } = ctx;
  return new Promise((resolvePromise) => {
    const method = findMethod(ServiceCtor, streamDef.method) || {};
    const clientStream = Boolean(method.requestStream);
    const bidi = clientStream && Boolean(method.responseStream);
    const unary = !clientStream && !method.responseStream;
    const requests = clientStream ? streamDef.requests || [streamDef.request || {}] : [];
    // A unary or client-streaming call returns one response; minFrames is for streamed responses.
    const minFrames = method.responseStream ? streamDef.minFrames || opts.minFrames || 1 : 1;
    const grpcWeb = streamDef.transport === 'grpc-web';
    const channelOpts = ctx.ownConnection ? { 'grpc.use_local_subchannel_pool': 1 } : {};
    if (ctx.endpoint) {
      channelOpts['grpc.ssl_target_name_override'] = splitTarget(target).host;
      channelOpts['grpc.default_authority'] = target;
    }
    const clientInstance = grpcWeb ? null : new ServiceCtor(ctx.endpoint || target, creds, channelOpts);
    // expect.changes: the first value of each listed field, and the fields seen with another value since
    const changes = (streamDef.expect && streamDef.expect.changes) || [];
    const firstValues = new Map();
    const changed = new Set();

    const startedNs = process.hrtime.bigint();
    let lastFrameNs = startedNs;
    let firstFrameMs = 0;
    let maxGapMs = 0;
    let frames = 0;
    let sent = 0;
    let dataAgeSeconds = null;
    let lastFrame;
    let settled = false;
    let closed = false; // the call already has its final status
    let sendTimer;
    let limitTimer; // maxFirstFrameMs until the first frame, then maxGapMs after each frame
    let call;

    const finish = (out) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      clearTimeout(sendTimer);
      clearTimeout(limitTimer);
      const close = () => {
        try { if (call) call.cancel(); } catch { /* ignore */ }
        try { if (clientInstance) clientInstance.close(); } catch { /* ignore */ }
        resolvePromise(out);
      };
      if (!bidi || !call || closed) return close();
      // Leave a bidirectional stream like a real client: teardown frames, half-close,
      // then let the server end the call (the deadline ends it if the server does not).
      // A cancel here could overtake request frames the server has not read yet.
      call.on('status', close);
      for (const frame of streamDef.teardown || []) call.write(frame);
      call.end();
    };

    const fail = (result, err, rule) => finish({
      result,
      firstFrameMs,
      maxGapMs,
      frames,
      code: err && err.code !== undefined ? (grpc.status[err.code] || String(err.code)) : null,
      error: err ? (err.message || String(err)) : null,
      failedRule: rule || null,
      dataAgeSeconds,
    });

    const maybeFinish = () => {
      if (frames >= minFrames && sent === requests.length) {
        const frozen = changes.find((p) => !changed.has(p));
        if (frozen !== undefined) {
          return fail('validation_failed', new Error(`field "${frozen}" kept the value ${firstValues.get(frozen)} in all ${frames} frames`), 'frozen');
        }
        const out = {
          result: 'ok', firstFrameMs, maxGapMs, frames, code: null, error: null, failedRule: null, dataAgeSeconds,
        };
        if (streamDef.infoLabels) out.info = infoValues(lastFrame, streamDef.infoLabels);
        return finish(out);
      }
    };

    const onFrame = (frame) => {
      if (settled) return;
      clearTimeout(limitTimer);
      frames += 1;
      const now = process.hrtime.bigint();
      if (frames === 1) {
        firstFrameMs = Number(now - startedNs) / 1e6;
        if (firstFrameMs > streamDef.maxFirstFrameMs) {
          return fail('slow_first_frame', new Error(`first frame after ${Math.round(firstFrameMs)}ms, limit ${streamDef.maxFirstFrameMs}ms`), null);
        }
      } else {
        const gapMs = Number(now - lastFrameNs) / 1e6;
        maxGapMs = Math.max(maxGapMs, gapMs);
        if (gapMs > streamDef.maxGapMs) {
          return fail('frame_gap', new Error(`${Math.round(gapMs)}ms between frames ${frames - 1} and ${frames}, limit ${streamDef.maxGapMs}ms`), null);
        }
      }
      lastFrameNs = now;
      lastFrame = frame;

      for (const p of changes) {
        const value = JSON.stringify(dig(frame, p));
        if (frames === 1) firstValues.set(p, value);
        else if (value !== firstValues.get(p)) changed.add(p);
      }

      const verdict = validateFrame(frame, streamDef.expect);
      if (!verdict.ok) return fail('validation_failed', new Error(verdict.detail), verdict.rule);

      // Freshness: a stream that keeps pushing cached data passes every other check.
      if (streamDef.freshness) {
        const fresh = checkFreshness(frame, streamDef.freshness);
        if (fresh.ageSeconds !== null) {
          dataAgeSeconds = dataAgeSeconds === null ? fresh.ageSeconds : Math.max(dataAgeSeconds, fresh.ageSeconds);
        }
        if (!fresh.ok) return fail(fresh.result, new Error(fresh.detail), fresh.rule);
      }

      maybeFinish();
      // Still waiting for frames: the next one must come within maxGapMs.
      if (!settled && streamDef.maxGapMs && frames < minFrames) {
        limitTimer = setTimeout(() => {
          maxGapMs = Math.max(maxGapMs, Number(process.hrtime.bigint() - lastFrameNs) / 1e6);
          fail('frame_gap', new Error(`no frame within ${streamDef.maxGapMs}ms after frame ${frames}, limit ${streamDef.maxGapMs}ms`), null);
        }, streamDef.maxGapMs);
      }
    };

    const onError = (err) => {
      closed = true;
      fail('error', err, null);
    };

    const timer = setTimeout(() => {
      if (frames === 0) fail('timeout', new Error(`no frame within ${opts.timeoutMs}ms`), null);
      else fail('insufficient_frames', new Error(`only ${frames}/${minFrames} frames within ${opts.timeoutMs}ms`), null);
    }, opts.timeoutMs);
    // The limits end the check when they run out, not when a late frame arrives.
    if (streamDef.maxFirstFrameMs) {
      limitTimer = setTimeout(() => fail('slow_first_frame', new Error(`no frame within ${streamDef.maxFirstFrameMs}ms, limit ${streamDef.maxFirstFrameMs}ms`), null), streamDef.maxFirstFrameMs);
    }

    try {
      if (!method.path) {
        throw new Error(`method "${streamDef.method}" not found in ${streamDef.package}.${streamDef.service}`);
      }
      const problems = methodProblems(streamDef, method);
      if (problems.length) throw new Error(problems.join('; '));
      const metadata = buildMetadata(opts.auth);
      // deadline caps the call at the gRPC layer too, not only our timer
      const options = { deadline: new Date(Date.now() + opts.timeoutMs + 1000) };
      // grpc-web frames a unary call like a server-streaming one: one response frame, then trailers.
      if (grpcWeb) call = serverStreamCall(target, useTls, method, streamDef.request || {}, metadata, opts.timeoutMs + 1000);
      else if (unary) call = clientInstance[streamDef.method](streamDef.request || {}, metadata, options, (err, res) => (err ? onError(err) : onFrame(res)));
      else if (!clientStream) call = clientInstance[streamDef.method](streamDef.request || {}, metadata, options);
      else if (bidi) call = clientInstance[streamDef.method](metadata, options);
      else call = clientInstance[streamDef.method](metadata, options, (err, res) => (err ? onError(err) : onFrame(res)));
    } catch (err) {
      return fail('error', err, null);
    }

    call.on('data', onFrame);
    // cancel() after success surfaces here as CANCELLED; the `settled` guard drops it
    call.on('error', onError);
    call.on('status', () => { closed = true; });
    call.on('end', () => fail('error', new Error(`stream ended after ${frames}/${minFrames} frames`), null));

    // Request frames go out in order, requestDelayMs apart; a client stream then half-closes.
    // A frame counts as sent once gRPC has written it, so a cancel cannot overtake it.
    const sendNext = () => {
      if (settled) return;
      call.write(requests[sent], (err) => {
        if (settled) return;
        if (err) return onError(err);
        sent += 1;
        if (sent < requests.length) sendTimer = setTimeout(sendNext, streamDef.requestDelayMs || 0);
        else if (!bidi) call.end();
        maybeFinish();
      });
    };
    if (requests.length) sendNext();
  });
}

module.exports = {
  checkStream, clearCaches, mergeProbes, streamContext, loadService, findMethod, splitTarget, resolveEndpoints,
  methodKind, methodProblems, protoMethod,
};
