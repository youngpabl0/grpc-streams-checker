/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const fs = require('fs');
const path = require('path');
const { URL } = require('node:url');
const { UNITS } = require('./freshness');
const { expandEnv } = require('./auth');
const {
  splitTarget, methodKind, methodProblems, protoMethod,
} = require('./checker');

// `proto` is required unless the stream resolves its schema through server reflection.
const REQUIRED_STREAM_FIELDS = ['name', 'package', 'service', 'method'];

// "grpc" (default) calls the server natively; "grpc-web" goes through a grpc-web proxy over HTTP.
const TRANSPORTS = ['grpc', 'grpc-web'];

// Node runs a timer with a longer delay after 1 ms, so larger values are rejected too.
const MAX_TIMER_MS = 2 ** 31 - 1;

// Numeric settings: [config key, env override, default, must be an integer, upper bound].
const NUMBERS = [
  ['firstFrameTimeoutMs', 'TIMEOUT_MS', 5000, false, MAX_TIMER_MS],
  ['intervalSeconds', 'INTERVAL_SECONDS', 30, false, MAX_TIMER_MS / 1000],
  ['minFrames', 'MIN_FRAMES', 1, true, Infinity],
];

// A per-stream budget above the default one, with no limit on the first frame, lets a late first frame pass.
const LATE_FIRST_FRAME_WARN_MS = 5000;

// probesPerRun opens that many streams at once on every run; the cap stops a typo.
const MAX_PROBES_PER_RUN = 100;

// Custom labels ("labels", "infoLabels"): Prometheus label names, other than
// the labels the checker sets on per-stream series and the scrape labels of
// Prometheus. Every per-stream series carries every name used in the config,
// so the number of names is capped.
const LABEL_NAME = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
const RESERVED_LABELS = ['stream', 'method', 'addr', 'dc', 'endpoint', 'result', 'code', 'rule', 'reason', 'le', 'job', 'instance'];
const MAX_LABEL_NAMES = 10;

/** Why `value` is not a usable positive number, or null if it is. */
function numberProblem(value, integer, max) {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) return 'must be a positive number';
  if (integer && !Number.isInteger(value)) return 'must be a positive integer';
  if (value > max) return `must be at most ${max}`;
  return null;
}

const isObject = (v) => Boolean(v) && typeof v === 'object' && !Array.isArray(v);

/**
 * Problems of `what` (a "labels" or "infoLabels" object): it must map label
 * names to strings, non-empty ones when `paths`.
 */
function labelProblems(what, map, paths) {
  const kind = paths ? 'field paths like "meta.version"' : 'string values';
  if (!isObject(map) || !Object.values(map).every((v) => typeof v === 'string' && (!paths || v))) {
    return [`${what} must be an object of label names to ${kind}`];
  }
  const problems = [];
  for (const name of Object.keys(map)) {
    if (!LABEL_NAME.test(name) || name.startsWith('__')) {
      problems.push(`${what}: "${name}" is not a label name (letters, digits and "_", not starting with a digit or "__")`);
    } else if (RESERVED_LABELS.includes(name)) {
      problems.push(`${what}: "${name}" is taken by the checker or by the Prometheus scrape (${RESERVED_LABELS.join(', ')})`);
    }
  }
  return problems;
}

const URL_SOURCE_KEYS = ['url', 'method', 'headers', 'body', 'tokenPath', 'refreshSeconds', 'timeoutSeconds', 'awsSigV4'];
const SIGV4_KEYS = ['region', 'service', 'accessKeyId', 'secretAccessKey', 'sessionToken'];

/**
 * Problems of the `auth` block. Values are expanded only to check them and
 * never printed: they carry tokens and keys.
 */
function authProblems(auth, env) {
  if (!isObject(auth)) return ['"auth" must be an object like { "token": "${API_TOKEN}" }'];
  const problems = [];
  const src = auth.tokenSource;
  if (auth.token !== undefined && typeof auth.token !== 'string') problems.push('auth.token must be a string');
  if (auth.token !== undefined && src !== undefined) problems.push('auth: set either "token" or "tokenSource", not both');
  if (auth.header !== undefined && !(typeof auth.header === 'string' && /^[0-9a-z_.-]+$/i.test(auth.header) && !/-bin$/i.test(auth.header))) {
    problems.push('auth.header must be a gRPC header name (letters, digits, "_", "-", "."; not ending in "-bin")');
  }
  if (auth.scheme !== undefined && !(typeof auth.scheme === 'string' && /^[\x21-\x7e]*$/.test(auth.scheme))) {
    problems.push('auth.scheme must be a word such as "Bearer", or "" to send the bare token');
  }
  if (src === undefined) return problems;
  if (!isObject(src) || (src.file === undefined) === (src.url === undefined)) {
    return [...problems, 'auth.tokenSource must be an object with exactly one of "file" or "url"'];
  }
  if (src.file !== undefined) {
    if (typeof src.file !== 'string' || !src.file) problems.push('auth.tokenSource.file must be a file path');
    const extra = Object.keys(src).filter((k) => k !== 'file');
    if (extra.length) problems.push(`auth.tokenSource: ${extra.map((k) => `"${k}"`).join(', ')} cannot be used with "file"`);
    return problems;
  }
  const unknown = Object.keys(src).filter((k) => !URL_SOURCE_KEYS.includes(k));
  if (unknown.length) problems.push(`auth.tokenSource: unknown setting ${unknown.map((k) => `"${k}"`).join(', ')}`);
  let url = null;
  if (typeof src.url === 'string') {
    try { url = new URL(expandEnv(src.url, env)); } catch { url = null; }
  }
  if (!url || !['http:', 'https:'].includes(url.protocol)) {
    problems.push('auth.tokenSource.url must be an http or https URL (after ${ENV_VAR} expansion)');
  }
  if (src.method !== undefined && !(typeof src.method === 'string' && /^[A-Z]+$/.test(src.method))) {
    problems.push('auth.tokenSource.method must be an HTTP method in capitals, such as "POST"');
  }
  if (src.body !== undefined) {
    if (typeof src.body !== 'string' && !isObject(src.body)) problems.push('auth.tokenSource.body must be a string or a JSON object');
    if (src.method === 'GET' || src.method === 'HEAD') problems.push(`auth.tokenSource.body cannot be sent with "method": "${src.method}"`);
  }
  if (src.headers !== undefined) {
    if (!isObject(src.headers) || !Object.values(src.headers).every((v) => typeof v === 'string')) {
      problems.push('auth.tokenSource.headers must be an object of header names to string values');
    } else {
      try {
        new Headers(Object.entries(src.headers).map(([k, v]) => [k, expandEnv(v, env)]));
      } catch {
        problems.push('auth.tokenSource.headers has an invalid header name or value');
      }
    }
  }
  if (src.tokenPath !== undefined && (typeof src.tokenPath !== 'string' || !src.tokenPath)) {
    problems.push('auth.tokenSource.tokenPath must be a non-empty string like "data.accessToken"');
  }
  for (const key of ['refreshSeconds', 'timeoutSeconds']) {
    const problem = src[key] === undefined ? null : numberProblem(src[key], false, MAX_TIMER_MS / 1000);
    if (problem) problems.push(`auth.tokenSource.${key} ${problem}, got ${JSON.stringify(src[key])}`);
  }
  if (src.awsSigV4 !== undefined) {
    const a = src.awsSigV4;
    if (!isObject(a)) {
      problems.push('auth.tokenSource.awsSigV4 must be an object with "region", "service", "accessKeyId" and "secretAccessKey"');
    } else {
      const extra = Object.keys(a).filter((k) => !SIGV4_KEYS.includes(k));
      if (extra.length) problems.push(`auth.tokenSource.awsSigV4: unknown setting ${extra.map((k) => `"${k}"`).join(', ')}`);
      for (const key of SIGV4_KEYS.slice(0, 4)) {
        if (typeof a[key] !== 'string' || !expandEnv(a[key], env)) {
          problems.push(`auth.tokenSource.awsSigV4.${key} must be a non-empty string (after \${ENV_VAR} expansion)`);
        }
      }
      // A session token is optional: one that expands to nothing is not sent.
      if (a.sessionToken !== undefined && typeof a.sessionToken !== 'string') {
        problems.push('auth.tokenSource.awsSigV4.sessionToken must be a string');
      }
    }
  }
  return problems;
}

/**
 * Load and validate the checker config. Fails fast with a precise message:
 * a typo in the config should kill startup, not surface as a cryptic
 * per-check runtime error an hour later.
 *
 * @param {string} configPath path to streams.json
 * @param {object} [env] environment (defaults to process.env; injectable for tests)
 * Settings that load but cannot work as meant (a budget too short for the
 * stream's own limits, a long budget with no first-frame limit) are not
 * errors: they are listed in `warnings` of the returned config.
 *
 * @return {object} validated config, with `warnings` (strings)
 */
function loadConfig(configPath, env = process.env) {
  const resolved = path.resolve(configPath);
  if (!fs.existsSync(resolved)) {
    throw new Error(`config not found: ${resolved} (set CONFIG=/path/to/streams.json)`);
  }

  let cfg;
  try {
    cfg = JSON.parse(fs.readFileSync(resolved, 'utf8'));
  } catch (err) {
    throw new Error(`config is not valid JSON: ${resolved}: ${err.message}`, { cause: err });
  }
  if (!isObject(cfg)) {
    throw new Error(`config must be a JSON object: ${resolved}`);
  }

  cfg.addr = env.ADDR || cfg.addr;
  cfg.dc = env.DC || cfg.dc || 'default';
  cfg.tls = cfg.tls !== false;
  cfg.protoIncludeDirs = cfg.protoIncludeDirs || [];
  cfg.streams = cfg.streams || [];

  const problems = [];
  const warnings = [];

  for (const [key, envName, fallback, integer, max] of NUMBERS) {
    const raw = env[envName] || cfg[key] || fallback;
    cfg[key] = Number(raw);
    const problem = numberProblem(cfg[key], integer, max);
    if (problem) problems.push(`"${key}" (or env ${envName}) ${problem}, got ${JSON.stringify(raw)}`);
  }
  const rawPort = env.PORT || 4777;
  cfg.port = Number(rawPort);
  const portProblem = numberProblem(cfg.port, true, 65535);
  if (portProblem) problems.push(`PORT ${portProblem}, got ${JSON.stringify(rawPort)}`);

  if (!Array.isArray(cfg.protoIncludeDirs)) {
    problems.push('"protoIncludeDirs" must be an array of directories');
    cfg.protoIncludeDirs = [];
  }
  if (!Array.isArray(cfg.streams)) {
    problems.push('"streams" must be an array of stream definitions');
    cfg.streams = [];
  } else if (cfg.streams.length === 0) {
    problems.push('config has no streams: nothing to check');
  }

  const defaultLabels = cfg.labels === undefined ? {} : cfg.labels;
  const defaultLabelProblems = labelProblems('"labels"', defaultLabels, false);
  problems.push(...defaultLabelProblems);

  const seen = new Set();
  cfg.streams.forEach((s, i) => {
    if (!isObject(s)) {
      problems.push(`streams[${i}]: must be an object`);
      return;
    }
    const tag = s.name ? `stream "${s.name}"` : `streams[${i}]`;
    const minFrames = s.minFrames || cfg.minFrames;
    // The kind of the method, when the proto file names it: a unary or
    // client-streaming method returns one response, and the settings that
    // compare frames stop the checker here. A file that does not load, or a
    // stream with server reflection, is left to the checks.
    let method;
    if (!s.reflection && typeof s.proto === 'string' && s.package && s.service && s.method && fs.existsSync(path.resolve(s.proto))) {
      try { method = protoMethod(s, cfg.protoIncludeDirs); } catch { method = undefined; }
    }
    const oneResponse = Boolean(method) && !method.responseStream;
    // expectedGapMs, the normal time between two frames, derives the limits the stream does not set.
    const derivedFirst = s.expectedGapMs !== undefined && s.maxFirstFrameMs === undefined;
    if (!oneResponse && numberProblem(s.expectedGapMs, false, MAX_TIMER_MS) === null && Number.isInteger(minFrames) && minFrames >= 2) {
      if (s.maxGapMs === undefined) s.maxGapMs = 1.5 * s.expectedGapMs;
      if (s.maxFirstFrameMs === undefined) s.maxFirstFrameMs = cfg.firstFrameTimeoutMs;
      if (s.timeoutMs === undefined && typeof s.maxGapMs === 'number' && typeof s.maxFirstFrameMs === 'number') {
        s.timeoutMs = s.maxFirstFrameMs + (minFrames - 1) * s.maxGapMs + 1000;
      }
    }
    const streamNumbers = [
      ['timeoutMs', false, MAX_TIMER_MS], ['minFrames', true, Infinity],
      ['requestDelayMs', false, MAX_TIMER_MS], ['intervalSeconds', false, MAX_TIMER_MS / 1000],
      ['maxFirstFrameMs', false, MAX_TIMER_MS], ['maxGapMs', false, MAX_TIMER_MS],
      ['probesPerRun', true, MAX_PROBES_PER_RUN], ['expectedGapMs', false, MAX_TIMER_MS],
    ];
    for (const [key, integer, max] of streamNumbers) {
      const problem = s[key] === undefined ? null : numberProblem(s[key], integer, max);
      if (problem) problems.push(`${tag}: "${key}" ${problem}, got ${JSON.stringify(s[key])}`);
    }
    const budgetMs = s.timeoutMs || cfg.firstFrameTimeoutMs;
    // Frames for client-streaming and bidirectional methods (the method decides at run time).
    for (const key of ['requests', 'teardown']) {
      const list = s[key];
      if (list !== undefined && !(Array.isArray(list) && list.length > 0 && list.every(isObject))) {
        problems.push(`${tag}: "${key}" must be a non-empty array of messages (JSON objects)`);
      }
    }
    if (s.request !== undefined && s.requests !== undefined) {
      problems.push(`${tag}: set either "request" or "requests", not both`);
    }
    if (s.requestDelayMs !== undefined && !Array.isArray(s.requests)) {
      problems.push(`${tag}: "requestDelayMs" needs "requests" (the delay goes between their frames)`);
    } else if (Array.isArray(s.requests) && typeof s.requestDelayMs === 'number') {
      const sendMs = (s.requests.length - 1) * s.requestDelayMs;
      if (sendMs >= budgetMs) {
        problems.push(`${tag}: sending "requests" ${s.requestDelayMs} ms apart takes ${sendMs} ms, not less than the ${budgetMs} ms check budget`);
      }
    }
    for (const field of REQUIRED_STREAM_FIELDS) {
      if (!s[field]) problems.push(`${tag}: missing required field "${field}"`);
    }
    if (s.reflection !== undefined && typeof s.reflection !== 'boolean') {
      problems.push(`${tag}: "reflection" must be true or false`);
    }
    if (s.reflection === true && s.proto) {
      problems.push(`${tag}: set either "proto" or "reflection": true, not both`);
    }
    if (s.transport !== undefined && !TRANSPORTS.includes(s.transport)) {
      problems.push(`${tag}: "transport" must be one of ${TRANSPORTS.join(', ')}, got ${JSON.stringify(s.transport)}`);
    }
    if (s.transport === 'grpc-web') {
      // Browsers cannot stream requests, so grpc-web has server-streaming calls only;
      // server reflection is a bidirectional call and needs native gRPC.
      for (const key of ['requests', 'teardown']) {
        if (s[key] !== undefined) problems.push(`${tag}: "${key}" cannot be used with "transport": "grpc-web" (server-streaming calls only)`);
      }
      if (s.reflection === true) {
        problems.push(`${tag}: "transport": "grpc-web" needs a "proto" file; server reflection is not available over grpc-web`);
      }
    }
    // Per-check timing and content assertions; all off unless set.
    if (typeof s.maxFirstFrameMs === 'number' && s.maxFirstFrameMs >= budgetMs) {
      problems.push(`${tag}: "maxFirstFrameMs" ${s.maxFirstFrameMs} must be below the ${budgetMs} ms check budget ("timeoutMs"), or a slow first frame ends as a timeout${derivedFirst ? ' (with "expectedGapMs" it is "firstFrameTimeoutMs" unless set)' : ''}`);
    }
    if (!oneResponse && typeof s.maxGapMs === 'number' && Number.isInteger(minFrames) && minFrames >= 2) {
      const first = typeof s.maxFirstFrameMs === 'number' ? s.maxFirstFrameMs : 0;
      const needMs = first + (minFrames - 1) * s.maxGapMs;
      if (budgetMs < needMs) {
        const parts = `${first ? `"maxFirstFrameMs" ${first} + ` : ''}${minFrames - 1} x "maxGapMs" ${s.maxGapMs}`;
        warnings.push(`${tag}: the ${budgetMs} ms check budget is below ${parts} = ${needMs} ms: a healthy stream at its limits cannot pass; raise "timeoutMs" or set "expectedGapMs"`);
      }
    }
    if (typeof s.timeoutMs === 'number' && s.timeoutMs > LATE_FIRST_FRAME_WARN_MS && s.maxFirstFrameMs === undefined) {
      warnings.push(`${tag}: "timeoutMs" ${s.timeoutMs} with no "maxFirstFrameMs": a first frame up to ${s.timeoutMs} ms late passes unnoticed; set "maxFirstFrameMs" or "expectedGapMs"`);
    }
    const expect = isObject(s.expect) ? s.expect : {};
    const { changes, range } = expect;
    if (changes !== undefined && !(Array.isArray(changes) && changes.length > 0 && changes.every((p) => typeof p === 'string' && p))) {
      problems.push(`${tag}: expect.changes must be a non-empty array of field paths like ["seq", "ts"]`);
    }
    for (const [key, set] of [['maxGapMs', s.maxGapMs !== undefined], ['expectedGapMs', s.expectedGapMs !== undefined], ['expect.changes', changes !== undefined]]) {
      if (set && minFrames < 2 && !oneResponse) {
        problems.push(`${tag}: "${key}" compares frames with each other and needs "minFrames" of 2 or more, got ${minFrames}`);
      }
    }
    // A "/.../" value of expect.match is a regex; a broken one would throw on every frame.
    for (const [field, v] of Object.entries(isObject(expect.match) ? expect.match : {})) {
      if (typeof v !== 'string' || v.length <= 2 || !v.startsWith('/') || !v.endsWith('/')) continue;
      try { new RegExp(v.slice(1, -1)); } catch (err) {
        problems.push(`${tag}: expect.match."${field}" is not a valid regex: ${err.message}`);
      }
    }
    if (range !== undefined) {
      if (!isObject(range)) {
        problems.push(`${tag}: expect.range must be an object like { "price": { "min": 0, "max": 1000000 } }`);
      } else {
        for (const [field, b] of Object.entries(range)) {
          const bad = (v) => v !== undefined && (typeof v !== 'number' || !Number.isFinite(v));
          if (!isObject(b) || (b.min === undefined && b.max === undefined) || bad(b.min) || bad(b.max)) {
            problems.push(`${tag}: expect.range."${field}" must be an object with a numeric "min", "max" or both`);
          } else if (b.min > b.max) {
            problems.push(`${tag}: expect.range."${field}" has "min" ${b.min} above "max" ${b.max}`);
          }
        }
      }
    }
    if (s.freshness !== undefined) {
      const f = s.freshness;
      if (!isObject(f)) {
        problems.push(`${tag}: "freshness" must be an object like { "field": "ts", "maxAgeSeconds": 10 }`);
      } else {
        if (typeof f.field !== 'string' || !f.field) problems.push(`${tag}: freshness.field must be a non-empty string`);
        if (typeof f.maxAgeSeconds !== 'number' || !(f.maxAgeSeconds > 0)) {
          problems.push(`${tag}: freshness.maxAgeSeconds must be a positive number`);
        }
        if (f.unit !== undefined && !UNITS.includes(f.unit)) {
          problems.push(`${tag}: freshness.unit must be one of ${UNITS.join(', ')}`);
        }
      }
    }
    // hold: one long-lived subscription next to the checks, server-streaming methods only.
    if (s.hold !== undefined) {
      const h = s.hold;
      if (!isObject(h) || Object.keys(h).some((k) => k !== 'maxSilenceSeconds')) {
        problems.push(`${tag}: "hold" must be an object like { "maxSilenceSeconds": 10 }`);
      } else {
        const problem = numberProblem(h.maxSilenceSeconds, false, MAX_TIMER_MS / 1000);
        if (problem) problems.push(`${tag}: hold.maxSilenceSeconds ${problem}, got ${JSON.stringify(h.maxSilenceSeconds)}`);
      }
      for (const key of ['requests', 'teardown']) {
        if (s[key] !== undefined) problems.push(`${tag}: "hold" needs a server-streaming method and cannot be used with "${key}"`);
      }
      if (s.transport === 'grpc-web') problems.push(`${tag}: "hold" needs native gRPC and cannot be used with "transport": "grpc-web"`);
    }
    if (method) {
      for (const problem of methodProblems(s, method)) problems.push(`${tag}: ${problem}`);
      if (s.hold !== undefined && methodKind(method) !== 'server-streaming') {
        problems.push(`${tag}: "hold" needs a server-streaming method; ${s.method} is ${methodKind(method)}`);
      }
    }
    // perEndpoint: check every address of the stream's host on its own, one series per address.
    if (s.perEndpoint !== undefined && typeof s.perEndpoint !== 'boolean') {
      problems.push(`${tag}: "perEndpoint" must be true or false`);
    } else if (s.perEndpoint) {
      const target = s.addr || cfg.addr;
      if (target && !splitTarget(target)) {
        problems.push(`${tag}: "perEndpoint" needs "addr" as host:port (a DNS name or an IP address, no scheme such as dns:/// or unix:), got ${JSON.stringify(target)}`);
      }
      if (s.transport === 'grpc-web') {
        problems.push(`${tag}: "perEndpoint" cannot be used with "transport": "grpc-web": the grpc-web client connects by URL and cannot pin one address while keeping the host name for TLS and the Host header`);
      }
      if (typeof s.probesPerRun === 'number' && s.probesPerRun > 1) {
        problems.push(`${tag}: "perEndpoint" cannot be used with "probesPerRun" above 1: it already reaches every address on every run; "probesPerRun" is for replicas hidden behind one address`);
      }
    }
    if (!s.reflection && !s.proto) {
      problems.push(`${tag}: missing required field "proto" (or set "reflection": true to load the schema from the server)`);
    }
    // labels: the config's default labels, the stream's own over them, sorted by name.
    const own = s.labels === undefined ? {} : s.labels;
    const ownProblems = labelProblems(`${tag}: "labels"`, own, false);
    problems.push(...ownProblems);
    const merged = { ...(defaultLabelProblems.length ? {} : defaultLabels), ...(ownProblems.length ? {} : own) };
    s.labels = Object.fromEntries(Object.entries(merged).sort(([a], [b]) => (a < b ? -1 : 1)));
    if (s.infoLabels !== undefined) problems.push(...labelProblems(`${tag}: "infoLabels"`, s.infoLabels, true));
    if (s.name) {
      if (seen.has(s.name)) problems.push(`duplicate stream name "${s.name}": metric series would collide`);
      seen.add(s.name);
    }
    if (s.proto && !fs.existsSync(path.resolve(s.proto))) {
      problems.push(`${tag}: proto file not found: ${path.resolve(s.proto)}`);
    }
    if (!s.addr && !cfg.addr) {
      problems.push(`${tag}: no addr: set a top-level "addr" or a per-stream override`);
    }
  });

  // Every per-stream series carries every custom label name of the config
  // (empty where a stream does not set it), and the info series also every
  // name of "infoLabels"; an "infoLabels" name must not repeat a "labels" one.
  const streams = cfg.streams.filter(isObject);
  const namesOf = (key) => [...new Set(streams.flatMap((s) => (isObject(s[key]) ? Object.keys(s[key]) : [])))].sort();
  cfg.labelNames = namesOf('labels');
  cfg.infoLabelNames = namesOf('infoLabels');
  for (const [key, names] of [['labels', cfg.labelNames], ['infoLabels', cfg.infoLabelNames]]) {
    if (names.length > MAX_LABEL_NAMES) {
      problems.push(`"${key}" use ${names.length} label names over all streams, at most ${MAX_LABEL_NAMES}: ${names.join(', ')}`);
    }
  }
  cfg.streams.forEach((s, i) => {
    const clash = isObject(s) && isObject(s.infoLabels) ? Object.keys(s.infoLabels).filter((name) => cfg.labelNames.includes(name)) : [];
    if (clash.length) {
      problems.push(`${s.name ? `stream "${s.name}"` : `streams[${i}]`}: "infoLabels" ${clash.map((n) => `"${n}"`).join(', ')} also used in "labels"`);
    }
  });

  // The URL and header values expand ${ENV_VARS} here, so the check uses what
  // the notification will use. Problems never print the values: they often carry tokens.
  if (cfg.webhook !== undefined) {
    const w = cfg.webhook;
    if (!isObject(w)) {
      problems.push('"webhook" must be an object like { "url": "https://..." }');
    } else {
      let url = null;
      if (typeof w.url === 'string') {
        try { url = new URL(expandEnv(w.url, env)); } catch { url = null; }
      }
      if (!url || !['http:', 'https:'].includes(url.protocol)) {
        problems.push('webhook.url must be an http or https URL (after ${ENV_VAR} expansion)');
      } else {
        w.url = url.href;
      }
      if (w.headers !== undefined) {
        if (!isObject(w.headers) || !Object.values(w.headers).every((v) => typeof v === 'string')) {
          problems.push('webhook.headers must be an object of header names to string values');
        } else {
          w.headers = Object.fromEntries(Object.entries(w.headers).map(([k, v]) => [k, expandEnv(v, env)]));
          try { new Headers(w.headers); } catch { problems.push('webhook.headers has an invalid header name or value'); }
        }
      }
    }
  }

  if (cfg.auth !== undefined) problems.push(...authProblems(cfg.auth, env));

  for (const dir of cfg.protoIncludeDirs) {
    if (!fs.existsSync(path.resolve(dir))) {
      problems.push(`protoIncludeDirs entry not found: ${path.resolve(dir)}`);
    }
  }

  if (problems.length) {
    throw new Error(`invalid config (${resolved}):\n  - ${problems.join('\n  - ')}`);
  }
  cfg.warnings = warnings;
  return cfg;
}

module.exports = { loadConfig };
