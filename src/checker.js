/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const path = require('path');
const dns = require('node:dns').promises;
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const { randomUUID } = require('node:crypto');
const { buildMetadata } = require('./auth');
const {
  validateFrame, dig, infoValues, PLACEHOLDER, TIME_PLACEHOLDER, splitExpect,
} = require('./validate');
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
  if (streamDef.trigger && kind !== 'server-streaming') {
    problems.push(`"trigger" needs a server-streaming method; ${name} is ${kind}`);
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

// ---- scenario checks (trigger and cleanup) ---------------------------------

const WHOLE_TRIGGER_FIELD = /^\$\{trigger\.([A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*)\}$/;
const WHOLE_TIME = new RegExp(`^${TIME_PLACEHOLDER.source}$`);

// The trigger goes out this long after the stream's call starts when the
// stream has shown no sign of being open (trigger.delayMs).
const TRIGGER_DELAY_MS = 1000;
// A cleanup call gets this long unless it sets cleanup.timeoutMs.
const CLEANUP_TIMEOUT_MS = 5000;

/** The field at `p` of the trigger's response; throws when it is missing or empty. */
function triggerField(response, p) {
  const v = response === undefined ? undefined : dig(response, p);
  if (v === undefined || v === null || v === '') throw new Error(`the trigger's response has no field "${p}"`);
  return v;
}

/**
 * The time `offset` seconds after `nowMs` (Unix ms) as the placeholder `name`
 * gives it: NOW_SECONDS whole Unix seconds, NOW_MS Unix milliseconds,
 * NOW_RFC3339 an RFC 3339 UTC timestamp with milliseconds.
 */
function timeValue(name, offset, nowMs) {
  const ms = nowMs + offset * 1000;
  if (name === 'NOW_SECONDS') return Math.floor(ms / 1000);
  if (name === 'NOW_MS') return ms;
  return new Date(ms).toISOString();
}

/**
 * `value` (any JSON) with its placeholders filled: NOW_SECONDS, NOW_MS and
 * NOW_RFC3339 (with an optional offset in seconds) with the time `vars.now`
 * (Unix ms, default the moment of the call), CHECK_ID with `vars.checkId`,
 * trigger.<path> with that field of `vars.trigger`, any other name from
 * `vars.env` as `${ENV_VAR}` expands elsewhere (left as written without
 * `vars.env`). A string that is a single trigger placeholder takes the field
 * as it is, so a number, a boolean or a message keeps its type; a string that
 * is only ${NOW_SECONDS} or ${NOW_MS} becomes a number. Throws when a trigger
 * field is missing.
 */
function fill(value, vars) {
  if (vars.now === undefined) return fill(value, { ...vars, now: Date.now() });
  if (typeof value === 'string') {
    const time = WHOLE_TIME.exec(value);
    if (time) return timeValue(time[1], Number(time[2] || 0), vars.now);
    const whole = WHOLE_TRIGGER_FIELD.exec(value);
    if (whole) return triggerField(vars.trigger, whole[1]);
    return value
      .replace(TIME_PLACEHOLDER, (text, name, offset) => String(timeValue(name, Number(offset || 0), vars.now)))
      .replace(PLACEHOLDER, (text, name) => {
        if (name === 'CHECK_ID') return vars.checkId;
        if (name.startsWith('trigger.')) {
          const v = triggerField(vars.trigger, name.slice('trigger.'.length));
          return typeof v === 'object' ? JSON.stringify(v) : String(v);
        }
        return vars.env ? vars.env[name] || '' : text;
      });
  }
  if (Array.isArray(value)) return value.map((v) => fill(v, vars));
  if (value && typeof value === 'object') return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, fill(v, vars)]));
  return value;
}

/**
 * The trigger or cleanup `spec` of a stream as a definition loadService
 * understands: the stream's package, service and schema (its `proto`, or
 * server reflection) unless the call names its own.
 */
function callDef(spec, streamDef) {
  const proto = spec.proto || streamDef.proto;
  return {
    package: spec.package || streamDef.package, service: spec.service || streamDef.service, method: spec.method, proto, reflection: !proto,
  };
}

/** Why the method of a trigger or cleanup (`what`) cannot be called, or null. */
function callProblem(what, def, method) {
  if (!method) return `"${what}": method "${def.method}" not found in ${def.package}.${def.service}`;
  const kind = methodKind(method);
  return kind === 'unary' ? null : `"${what}" needs a unary method; ${def.method} is ${kind}`;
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
 * With `streamDef.trigger` the check is a scenario: once the stream is open
 * (response headers, a first frame, or `trigger.delayMs` after the call
 * starts) it makes one unary call, the trigger, and passes when a frame
 * that matches the expect.match rules with ${CHECK_ID} or ${trigger.<path>}
 * comes within the budget and passes the other rules; other frames are
 * ignored. The time to first frame then runs from the trigger's answer to
 * that frame. `streamDef.cleanup`, if set, is called after the check, pass
 * or fail, whenever the trigger answered.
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
 *                  label values from its last frame, infoValues()),
 *   cleanups: Array<{result: 'ok'|'error', code: ?string, error: ?string}>
 *             (only for a stream with a cleanup whose trigger answered)
 * }>}
 */
function checkStream(streamDef, opts) {
  const probes = streamDef.probesPerRun || 1;
  // Several probes each take their own connection: grpc-js otherwise shares one
  // connection between clients of the same target through its global subchannel
  // pool, and a balancer that picks a backend per connection would see one client.
  const ctx = { ...streamContext(streamDef, opts), ownConnection: probes > 1, endpoint: opts.endpoint };
  // The trigger and cleanup calls of a scenario check. Without an addr of
  // their own they go where the stream goes, with perEndpoint to its endpoint.
  const calls = ['trigger', 'cleanup'].filter((what) => streamDef[what]).map((what) => {
    const spec = streamDef[what];
    const callCtx = spec.addr ? { ...streamContext({ ...streamDef, addr: spec.addr }, opts), ownConnection: ctx.ownConnection } : ctx;
    return { what, spec, def: callDef(spec, streamDef), ctx: callCtx };
  });
  const loadCall = (c) => loadService(c.def, c.ctx).then((Ctor) => {
    const problem = callProblem(c.what, c.def, findMethod(Ctor, c.def.method));
    if (problem) throw new Error(problem);
    return { ...c, Ctor };
  }, (err) => {
    throw Object.assign(new Error(`"${c.what}": ${err.message}`), { code: err.code });
  });

  return Promise.all([loadService(streamDef, ctx), ...calls.map(loadCall)]).then(
    ([ServiceCtor, ...loaded]) => {
      const scenario = loaded.length ? {
        ...splitExpect(streamDef.expect),
        trigger: loaded.find((c) => c.what === 'trigger'),
        cleanup: loaded.find((c) => c.what === 'cleanup'),
      } : null;
      return Promise.all(Array.from({ length: probes }, () => runStream(ServiceCtor, streamDef, ctx, scenario)));
    },
    (err) => Array(probes).fill({
      result: 'error', firstFrameMs: 0, maxGapMs: 0, frames: 0,
      code: err.code !== undefined && grpc.status[err.code] ? grpc.status[err.code] : null,
      error: err.message, failedRule: null, dataAgeSeconds: null,
    }),
  ).then(mergeProbes).then((out) => {
    // Any error drops the cached descriptors: a failed lookup is retried and a
    // server redeployed with a changed schema is re-resolved on the next run.
    if (out.result === 'error') {
      for (const { def, ctx: c } of [{ def: streamDef, ctx }, ...calls]) {
        if (def.reflection) reflectionCache.delete(reflectionKey(c.target, c.useTls, `${def.package}.${def.service}`));
      }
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
 * Added: `framesReceived` (all probes together), `probes` and `probesOk`;
 * `cleanups` holds the cleanup outcomes of every probe.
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
    ...(outs.some((o) => o.cleanups) ? { cleanups: outs.flatMap((o) => o.cleanups || []) } : {}),
    probes: outs.length,
    probesOk: outs.filter((o) => o.result === 'ok').length,
  };
}

function runStream(ServiceCtor, streamDef, ctx, calls) {
  const { target, useTls, opts } = ctx;
  // A scenario check gets its own clients for the trigger and the cleanup.
  const scenario = calls && {
    ...calls,
    trigger: { ...calls.trigger, client: newClient(calls.trigger.Ctor, calls.trigger.ctx) },
    cleanup: calls.cleanup && { ...calls.cleanup, client: newClient(calls.cleanup.Ctor, calls.cleanup.ctx) },
  };
  let end; // ends a scenario check at once (endScenarios), so its cleanup still runs
  const run = new Promise((resolvePromise) => {
    const method = findMethod(ServiceCtor, streamDef.method) || {};
    const clientStream = Boolean(method.requestStream);
    const bidi = clientStream && Boolean(method.responseStream);
    const unary = !clientStream && !method.responseStream;
    const requests = clientStream ? streamDef.requests || [streamDef.request || {}] : [];
    // A unary or client-streaming call returns one response, and a scenario
    // check waits for one matching frame; minFrames is for streamed responses.
    const minFrames = method.responseStream && !scenario ? streamDef.minFrames || opts.minFrames || 1 : 1;
    const grpcWeb = streamDef.transport === 'grpc-web';
    const clientInstance = grpcWeb ? null : newClient(ServiceCtor, ctx);
    // expect.changes: the first value of each listed field, and the fields seen with another value since
    const changes = (streamDef.expect && streamDef.expect.changes) || [];
    const firstValues = new Map();
    const changed = new Set();
    const expect = scenario ? scenario.rest : streamDef.expect;

    let startedNs = process.hrtime.bigint(); // with a trigger: from its answer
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
    let openTimer; // a scenario check: sends the trigger if the stream shows no sign of being open
    let call;

    // A scenario check (trigger): its id, the trigger's state, the frames that
    // came after the trigger was sent and before it answered, and how many
    // frames came after it was sent.
    const t = scenario && {
      checkId: randomUUID(), sentAt: 0, done: null, response: undefined, identity: null, early: [], after: 0,
    };
    const triggerName = scenario && `${scenario.trigger.def.service}/${scenario.trigger.def.method}`;

    const finish = (out) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      clearTimeout(sendTimer);
      clearTimeout(limitTimer);
      clearTimeout(openTimer);
      const close = () => {
        try { if (call) call.cancel(); } catch { /* ignore */ }
        try { if (clientInstance) clientInstance.close(); } catch { /* ignore */ }
        if (!scenario) return resolvePromise(out);
        return cleanUp(scenario, t, opts).then((cleanups) => resolvePromise(cleanups.length ? { ...out, cleanups } : out));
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

    end = () => fail('error', new Error('the checker is shutting down'), null);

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

    // One frame that counts: a frame of the stream, or with a trigger the frame
    // that matched it (one that came before the trigger answered counts at its answer).
    const take = (frame, atNs) => {
      clearTimeout(limitTimer);
      frames += 1;
      const now = atNs ?? process.hrtime.bigint();
      if (frames === 1) {
        firstFrameMs = Math.max(0, Number(now - startedNs) / 1e6);
        if (firstFrameMs > streamDef.maxFirstFrameMs) {
          const late = scenario ? `matching frame ${Math.round(firstFrameMs)}ms after the trigger answered` : `first frame after ${Math.round(firstFrameMs)}ms`;
          return fail('slow_first_frame', new Error(`${late}, limit ${streamDef.maxFirstFrameMs}ms`), null);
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

      const verdict = validateFrame(frame, expect);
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

    // The first-frame limit runs from the start of the call, with a trigger from its answer.
    const startLimit = () => {
      if (!streamDef.maxFirstFrameMs) return;
      const what = scenario ? `no matching frame within ${streamDef.maxFirstFrameMs}ms after the trigger answered` : `no frame within ${streamDef.maxFirstFrameMs}ms`;
      limitTimer = setTimeout(() => fail('slow_first_frame', new Error(`${what}, limit ${streamDef.maxFirstFrameMs}ms`), null), streamDef.maxFirstFrameMs);
    };

    // Scenario check: once the stream is open (response headers, a first frame
    // or trigger.delayMs), make the one trigger call. Frames before it are not
    // its frames; frames that come while it is in flight wait for its answer,
    // which fills the placeholders of the rules that recognise the frame.
    const fireTrigger = () => {
      if (settled || t.sentAt) return;
      clearTimeout(openTimer);
      t.sentAt = Date.now();
      const { spec, client } = scenario.trigger;
      let request;
      try {
        request = fill(spec.request || {}, { checkId: t.checkId, env: process.env });
      } catch (err) {
        return fail('error', new Error(`trigger ${triggerName}: ${err.message}`), null);
      }
      t.done = new Promise((resolveTrigger) => {
        const answer = (err, res) => {
          resolveTrigger(err ? undefined : res);
          if (settled) return;
          if (err) return fail('error', { code: err.code, message: `trigger ${triggerName} failed: ${err.message}` }, null);
          t.response = res;
          try {
            t.identity = fill(scenario.identity, { checkId: t.checkId, trigger: res });
          } catch (fillErr) {
            return fail('error', new Error(`trigger ${triggerName}: ${fillErr.message}`), null);
          }
          startedNs = process.hrtime.bigint();
          lastFrameNs = startedNs;
          startLimit();
          for (const frame of t.early.splice(0)) if (!settled) offer(frame, startedNs);
        };
        try {
          // The trigger may run until the end of the check budget.
          const deadline = new Date(callStartedAt + opts.timeoutMs);
          client[spec.method](request, buildMetadata(opts.auth), { deadline }, answer);
        } catch (err) {
          answer(err);
        }
      });
    };

    // A frame after the trigger answered: the one that matches its rules counts, others are another client's traffic.
    const offer = (frame, atNs) => {
      if (validateFrame(frame, t.identity).ok) take(frame, atNs);
    };

    const onFrame = (frame) => {
      if (settled) return;
      if (!scenario) return take(frame);
      if (!t.sentAt) return fireTrigger();
      t.after += 1;
      if (t.response === undefined) return void t.early.push(frame);
      return offer(frame);
    };

    const onError = (err) => {
      closed = true;
      fail('error', err, null);
    };

    const callStartedAt = Date.now();
    const timer = setTimeout(() => {
      if (scenario && t.sentAt && t.response === undefined) {
        return fail('error', { code: grpc.status.DEADLINE_EXCEEDED, message: `trigger ${triggerName} failed: no answer within ${Date.now() - t.sentAt}ms, the rest of the ${opts.timeoutMs}ms check budget` }, null);
      }
      if (scenario && t.response !== undefined) {
        const why = t.after === 0
          ? 'the stream sent no frame after the trigger'
          : `none of the ${t.after} frames after the trigger matched`;
        return fail('timeout', new Error(`no frame matching the trigger within ${opts.timeoutMs}ms: ${why} (check id ${t.checkId})`), null);
      }
      if (frames === 0) fail('timeout', new Error(`no frame within ${opts.timeoutMs}ms`), null);
      else fail('insufficient_frames', new Error(`only ${frames}/${minFrames} frames within ${opts.timeoutMs}ms`), null);
    }, opts.timeoutMs);
    // The limits end the check when they run out, not when a late frame arrives.
    if (!scenario) startLimit();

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
    if (scenario) {
      // The response headers say the server has taken the call: the subscription is open.
      call.on('metadata', fireTrigger);
      openTimer = setTimeout(fireTrigger, scenario.trigger.spec.delayMs ?? TRIGGER_DELAY_MS);
    }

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
  if (!scenario) return run;
  const entry = { end, run };
  running.add(entry);
  return run.finally(() => running.delete(entry));
}

// Scenario checks in progress: { end(), run }.
const running = new Set();

/**
 * End every scenario check in progress (shutdown): each fails with result
 * error and makes its cleanup if its trigger answered. Resolves when all of
 * them have finished, cleanups included.
 */
function endScenarios() {
  const all = [...running];
  for (const { end } of all) end();
  return Promise.all(all.map(({ run }) => run));
}

/** A client of `ServiceCtor` on the context's target (or endpoint), its own connection when the context says so. */
function newClient(ServiceCtor, ctx) {
  const channelOpts = ctx.ownConnection ? { 'grpc.use_local_subchannel_pool': 1 } : {};
  if (ctx.endpoint) {
    channelOpts['grpc.ssl_target_name_override'] = splitTarget(ctx.target).host;
    channelOpts['grpc.default_authority'] = ctx.target;
  }
  return new ServiceCtor(ctx.endpoint || ctx.target, ctx.creds, channelOpts);
}

/**
 * After a scenario check: wait for the trigger if it is still in flight, then,
 * if it answered and the stream has a cleanup, make the cleanup call with its
 * own deadline. Closes the trigger and cleanup clients. Never rejects.
 *
 * @return {Promise<Array<{result: 'ok'|'error', code: ?string, error: ?string}>>}
 *   the cleanup's outcome, or [] when there was none to make
 */
async function cleanUp(scenario, t, opts) {
  const response = t.done ? await t.done : undefined;
  const outcomes = [];
  const { cleanup } = scenario;
  if (response !== undefined && cleanup) {
    const name = `${cleanup.def.service}/${cleanup.def.method}`;
    const timeoutMs = cleanup.spec.timeoutMs || CLEANUP_TIMEOUT_MS;
    outcomes.push(await new Promise((resolveCleanup) => {
      const done = (err) => resolveCleanup(err
        ? { result: 'error', code: err.code !== undefined ? grpc.status[err.code] || String(err.code) : null, error: `cleanup ${name} failed: ${err.message}` }
        : { result: 'ok', code: null, error: null });
      try {
        const request = fill(cleanup.spec.request || {}, { checkId: t.checkId, trigger: response, env: process.env });
        cleanup.client[cleanup.spec.method](request, buildMetadata(opts.auth), { deadline: new Date(Date.now() + timeoutMs) }, done);
      } catch (err) {
        done(err);
      }
    }));
  }
  for (const c of [scenario.trigger, cleanup]) {
    try { if (c) c.client.close(); } catch { /* ignore */ }
  }
  return outcomes;
}

module.exports = {
  checkStream, clearCaches, mergeProbes, streamContext, loadService, findMethod, splitTarget, resolveEndpoints,
  methodKind, methodProblems, protoMethod, fill, timeValue, callDef, callProblem, endScenarios,
  TRIGGER_DELAY_MS,
};
