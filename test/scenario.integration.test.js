/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * Scenario checks: a stream with a "trigger" makes one unary call once the
 * stream is open and passes when the frame about what it made arrives; a
 * "cleanup" undoes it. An in-process server serves the alert methods of
 * examples/price.proto; the symbol of each alert picks how the server
 * behaves, and `watch` how WatchAlerts behaves.
 */
'use strict';

process.env.LOG_LEVEL = 'silent';

const { test, before, after, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const { ReflectionService } = require('@grpc/reflection');
const {
  checkStream, clearCaches, fill, timeValue, endScenarios,
} = require('../src/checker');
const { splitExpect } = require('../src/validate');
const { useTokenSource } = require('../src/auth');
const metrics = require('../src/metrics');
const { checkOnce } = require('../src/index');
const { LOADER_OPTS } = require('../src/reflection');

const PROTO = path.join(__dirname, '..', 'examples', 'price.proto');
const packageDef = protoLoader.loadSync(PROTO, LOADER_OPTS);
const proto = grpc.loadPackageDefinition(packageDef);

let server;
let addr;
let port;
const alerts = new Map(); // id -> alert, what the server holds
const watchers = new Set();
const calls = []; // [method, authorization header, :authority, request] of every unary call
let seq = 0;
// WatchAlerts: send the response headers at once, and a heartbeat every 30 ms;
// endAfterMs ends every stream with UNAVAILABLE that long after it opens.
let watch;

// The symbol of the new alert picks the behaviour: FAIL answers UNAVAILABLE,
// DROP sends no event, OTHER_FIRST sends an event of another alert first,
// LATE_EVENT sends the event 300 ms after the answer, LATE_ANSWER answers
// after 300 ms, KEEP refuses to be deleted (INTERNAL).
function createAlert(call, callback) {
  const { symbol } = call.request;
  calls.push(['CreateAlert', call.metadata.get('authorization')[0], call.getHost(), call.request]);
  if (symbol === 'FAIL') return callback({ code: grpc.status.UNAVAILABLE, details: 'alerts are down' });
  seq += 1;
  const alert = { ...call.request, id: `a-${seq}` };
  alerts.set(alert.id, alert);
  const send = (a) => { for (const w of watchers) w.write({ type: 'created', alert: a, ts: Date.now() }); };
  if (symbol === 'OTHER_FIRST') send({ id: 'someone-else', symbol, note: 'not ours' });
  if (symbol === 'LATE_EVENT') setTimeout(() => send(alert), 300);
  else if (symbol !== 'DROP') send(alert);
  return setTimeout(() => callback(null, alert), symbol === 'LATE_ANSWER' ? 300 : 0);
}

function deleteAlert(call, callback) {
  const { id } = call.request;
  calls.push(['DeleteAlert', call.metadata.get('authorization')[0], call.getHost(), call.request]);
  if (!alerts.has(id)) return callback({ code: grpc.status.NOT_FOUND, details: `no alert ${id}` });
  if (alerts.get(id).symbol === 'KEEP') return callback({ code: grpc.status.INTERNAL, details: 'cannot delete' });
  alerts.delete(id);
  return callback(null, { remaining: alerts.size });
}

function watchAlerts(call) {
  if (watch.headers) call.sendMetadata(new grpc.Metadata());
  watchers.add(call);
  const timer = watch.heartbeat ? setInterval(() => call.write({ type: 'heartbeat', ts: Date.now() }), 30) : null;
  const end = watch.endAfterMs ? setTimeout(() => call.emit('error', { code: grpc.status.UNAVAILABLE, details: 'watch ended' }), watch.endAfterMs) : null;
  const stop = () => {
    clearInterval(timer);
    clearTimeout(end);
    watchers.delete(call);
  };
  call.on('cancelled', stop);
  call.on('error', stop);
}

before(async () => {
  server = new grpc.Server();
  server.addService(proto.example.v1.PriceService.service, {
    CreateAlert: createAlert, DeleteAlert: deleteAlert, WatchAlerts: watchAlerts,
  });
  new ReflectionService(packageDef).addToServer(server);
  port = await new Promise((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (err, p) => (err ? reject(err) : resolve(p)));
  });
  addr = `127.0.0.1:${port}`;
});

after(() => server.forceShutdown());

beforeEach(() => {
  watch = { headers: true, heartbeat: true, endAfterMs: 0 };
  calls.length = 0;
});

const scenario = (symbol, extra = {}) => ({
  name: 'alert_scenario',
  proto: PROTO,
  package: 'example.v1',
  service: 'PriceService',
  method: 'WatchAlerts',
  trigger: { method: 'CreateAlert', request: { symbol, above: 100, note: 'check ${CHECK_ID}' } },
  cleanup: { method: 'DeleteAlert', request: { id: '${trigger.id}' } },
  expect: { fields: ['ts'], match: { type: 'created', 'alert.id': '${trigger.id}', 'alert.note': 'check ${CHECK_ID}' } },
  infoLabels: { id: 'alert.id', note: 'alert.note' },
  ...extra,
});

const opts = (over = {}) => ({ addr, tls: false, timeoutMs: 1500, minFrames: 3, ...over });
const methodsCalled = () => calls.map(([m]) => m);

test('fill: CHECK_ID, trigger fields with their own type, the environment, a missing field', () => {
  const vars = { checkId: 'c1', trigger: { id: 'a-1', n: 7, flag: false, nested: { x: 1 } }, env: { TEAM: 'pricing' } };
  assert.deepEqual(fill({
    id: '${trigger.id}', n: '${trigger.n}', flag: '${trigger.flag}', nested: '${trigger.nested}',
    text: '${TEAM}/${CHECK_ID}/${trigger.n}/${NOPE}', list: ['${CHECK_ID}', 3],
  }, vars), {
    id: 'a-1', n: 7, flag: false, nested: { x: 1 }, text: 'pricing/c1/7/', list: ['c1', 3],
  });
  assert.equal(fill('${TEAM}', { checkId: 'c1' }), '${TEAM}', 'no env: left as written (expect.match)');
  assert.throws(() => fill({ id: '${trigger.missing}' }, vars), /trigger's response has no field "missing"/);
  assert.throws(() => fill('x-${trigger.id}', { checkId: 'c1', trigger: { id: '' } }), /no field "id"/, 'an empty field is missing');
});

test('fill: time placeholders from the clock of the call, numbers when alone, text inside text, never the environment', () => {
  const now = Date.UTC(2026, 11, 21, 12, 0, 0, 250);
  const env = { NOW_SECONDS: 'from-env', NOW_MS: '1' };
  assert.deepEqual(fill({
    s: '${NOW_SECONDS}', later: '${NOW_SECONDS+180}', ms: '${NOW_MS-5}', iso: '${NOW_RFC3339+180}',
    text: 'at ${NOW_SECONDS} / ${NOW_RFC3339} / ${CHECK_ID}', ts: { seconds: '${NOW_SECONDS+60}', nanos: 0 },
  }, { checkId: 'c1', env, now }), {
    s: 1797854400, later: 1797854580, ms: now - 5000, iso: '2026-12-21T12:03:00.250Z',
    text: 'at 1797854400 / 2026-12-21T12:00:00.250Z / c1', ts: { seconds: 1797854460, nanos: 0 },
  });
  assert.equal(timeValue('NOW_SECONDS', -1, 1999), 0, 'whole seconds, rounded down');
  // without an injected clock: the moment of the call, one value for the whole request
  const before = Date.now();
  const filled = fill({ a: '${NOW_MS}', b: '${NOW_MS}' }, { checkId: 'c1' });
  assert.ok(filled.a >= before && filled.a <= Date.now());
  assert.equal(filled.a, filled.b);
});

test('time placeholders encode into int64 and google.protobuf.Timestamp fields, as numbers and as numeric text', () => {
  const FIXTURES = path.join(__dirname, 'fixtures');
  const clock = grpc.loadPackageDefinition(protoLoader.loadSync(path.join(FIXTURES, 'clock.proto'), { ...LOADER_OPTS, includeDirs: [FIXTURES] }));
  const { responseSerialize, responseDeserialize } = clock.test.v1.ClockService.service.Ticks;
  const now = Date.UTC(2026, 11, 21, 12, 0, 0, 250);
  const request = { at: { seconds: '${NOW_SECONDS+180}', nanos: 0 }, epoch_ms: '${NOW_MS+180}', iso: '${NOW_RFC3339+180}' };
  const filled = fill(request, { checkId: 'c1', now });
  assert.equal(typeof filled.at.seconds, 'number');
  assert.equal(typeof filled.epoch_ms, 'number');
  const expected = { at: { seconds: '1797854580', nanos: 0 }, epoch_ms: '1797854580250', iso: '2026-12-21T12:03:00.250Z', epoch_s: 0 };
  assert.deepEqual(responseDeserialize(responseSerialize(filled)), expected);
  // The same values as text (what an environment variable would give) encode the same.
  const asText = { ...filled, at: { seconds: String(filled.at.seconds), nanos: 0 }, epoch_ms: String(filled.epoch_ms) };
  assert.deepEqual(responseDeserialize(responseSerialize(asText)), expected);
});

test('time placeholders reach the server as the time of each call: the value moves between checks', async () => {
  const s = scenario('OK', { trigger: { method: 'CreateAlert', request: { symbol: 'OK', above: 100, note: 'check ${CHECK_ID} at ${NOW_RFC3339}', expires_at: '${NOW_SECONDS+180}' } },
    expect: { fields: ['ts'], match: { type: 'created', 'alert.id': '${trigger.id}' } },
  });
  const seen = [];
  for (let i = 0; i < 2; i += 1) {
    if (i) await new Promise((r) => { setTimeout(r, 1100); });
    calls.length = 0;
    const out = await checkStream(s, opts());
    assert.equal(out.result, 'ok', out.error);
    const [, , , request] = calls.find(([m]) => m === 'CreateAlert');
    const expiresAt = Number(request.expires_at); // int64 arrives as a string
    const target = Date.now() / 1000 + 180;
    assert.ok(Math.abs(expiresAt - target) < 5, `expires_at ${expiresAt} is within 5 s of now + 180 (${target})`);
    const noteTime = Date.parse(request.note.split(' at ')[1]);
    assert.ok(Math.abs(noteTime - Date.now()) < 5000, `RFC 3339 text ${request.note} is near now`);
    seen.push(expiresAt);
  }
  assert.ok(seen[1] > seen[0], `the second check sends a later time: ${seen.join(', ')}`);
  assert.equal(alerts.size, 0);
});

test('freshness on the frame of the scenario: a time ahead passes without maxFutureSeconds and fails beyond it', async () => {
  const s = (maxFutureSeconds) => scenario('OK', {
    trigger: { method: 'CreateAlert', request: { symbol: 'OK', above: 100, note: 'check ${CHECK_ID}', expires_at: '${NOW_SECONDS+180}' } },
    freshness: { field: 'alert.expires_at', maxAgeSeconds: 10, ...(maxFutureSeconds === undefined ? {} : { maxFutureSeconds }) },
  });
  const unbounded = await checkStream(s(), opts());
  assert.equal(unbounded.result, 'ok', unbounded.error);
  assert.ok(unbounded.dataAgeSeconds < -170, `dataAgeSeconds=${unbounded.dataAgeSeconds}`);
  const bounded = await checkStream(s(60), opts());
  assert.equal(bounded.result, 'validation_failed');
  assert.equal(bounded.failedRule, 'invalid_timestamp');
  assert.match(bounded.error, /^data in "alert\.expires_at" is 1\d\d\.\ds in the future, limit 60s$/);
  assert.deepEqual(bounded.cleanups.map((c) => c.result), ['ok'], 'the cleanup still runs');
  assert.equal(alerts.size, 0);
});

test('splitExpect: the match entries with CHECK_ID or a trigger field recognise the frame, the rest is checked on it', () => {
  const { identity, rest } = splitExpect({
    fields: ['ts'], match: { type: 'created', 'alert.id': '${trigger.id}', 'alert.note': 'n ${CHECK_ID}', env: '${HOME}' },
  });
  assert.deepEqual(identity, { match: { 'alert.id': '${trigger.id}', 'alert.note': 'n ${CHECK_ID}' } });
  assert.deepEqual(rest, { fields: ['ts'], match: { type: 'created', env: '${HOME}' } });
});

test('the frame about the alert the trigger made arrives -> ok, cleanup deletes it', async () => {
  const out = await checkStream(scenario('OK'), opts());
  assert.equal(out.result, 'ok', out.error);
  assert.equal(out.frames, 1, 'one matching frame; the global minFrames does not apply');
  assert.match(out.info.id, /^a-\d+$/);
  assert.match(out.info.note, /^check [0-9a-f-]{36}$/, 'CHECK_ID is a fresh random id');
  assert.deepEqual(out.cleanups, [{ result: 'ok', code: null, error: null }]);
  assert.deepEqual(methodsCalled(), ['CreateAlert', 'DeleteAlert']);
  assert.equal(alerts.size, 0);
  const again = await checkStream(scenario('OK'), opts());
  assert.notEqual(again.info.note, out.info.note, 'every check has its own id');
});

test('frames of other alerts and heartbeats are ignored, not validation failures', async () => {
  const out = await checkStream(scenario('OTHER_FIRST'), opts());
  assert.equal(out.result, 'ok', out.error);
  assert.match(out.info.id, /^a-\d+$/, 'the matched frame is the one about our alert');
  assert.equal(alerts.size, 0);
});

test('a failed trigger -> error with the trigger and its status; nothing to clean up', async () => {
  const out = await checkStream(scenario('FAIL'), opts());
  assert.equal(out.result, 'error');
  assert.equal(out.code, 'UNAVAILABLE');
  assert.match(out.error, /^trigger PriceService\/CreateAlert failed: 14 UNAVAILABLE: alerts are down$/);
  assert.equal(out.cleanups, undefined);
  assert.deepEqual(methodsCalled(), ['CreateAlert'], 'no cleanup without a made object');
});

test('no matching frame while other frames flow -> timeout naming them; cleanup still runs', async () => {
  const out = await checkStream(scenario('DROP'), opts({ timeoutMs: 600 }));
  assert.equal(out.result, 'timeout');
  assert.equal(out.frames, 0);
  assert.match(out.error, /^no frame matching the trigger within 600ms: none of the \d+ frames after the trigger matched \(check id [0-9a-f-]{36}\)$/);
  assert.deepEqual(out.cleanups, [{ result: 'ok', code: null, error: null }]);
  assert.equal(alerts.size, 0);
});

test('a stream that sends nothing after the trigger -> timeout that says so', async () => {
  watch.heartbeat = false;
  const out = await checkStream(scenario('DROP'), opts({ timeoutMs: 600 }));
  assert.equal(out.result, 'timeout');
  assert.match(out.error, /: the stream sent no frame after the trigger \(check id /);
  assert.equal(alerts.size, 0);
});

test('maxFirstFrameMs runs from the trigger\'s answer: a late event -> slow_first_frame, cleaned up', async () => {
  const late = await checkStream(scenario('LATE_EVENT', { maxFirstFrameMs: 100 }), opts());
  assert.equal(late.result, 'slow_first_frame');
  assert.equal(late.error, 'no matching frame within 100ms after the trigger answered, limit 100ms');
  assert.equal(alerts.size, 0);
  const inTime = await checkStream(scenario('LATE_EVENT', { maxFirstFrameMs: 1000 }), opts());
  assert.equal(inTime.result, 'ok', inTime.error);
  assert.ok(inTime.firstFrameMs >= 250 && inTime.firstFrameMs < 1000, `time from the answer to the frame, got ${inTime.firstFrameMs}`);
});

test('an event that comes before the trigger answers counts, at 0 ms', async () => {
  const out = await checkStream(scenario('LATE_ANSWER'), opts());
  assert.equal(out.result, 'ok', out.error);
  assert.equal(out.firstFrameMs, 0);
});

test('the check ends while the trigger is in flight: the cleanup waits for its answer and deletes', async () => {
  watch.endAfterMs = 100;
  const out = await checkStream(scenario('LATE_ANSWER'), opts());
  assert.equal(out.result, 'error');
  assert.match(out.error, /watch ended/);
  assert.deepEqual(out.cleanups, [{ result: 'ok', code: null, error: null }]);
  assert.deepEqual(methodsCalled(), ['CreateAlert', 'DeleteAlert']);
  assert.equal(alerts.size, 0);
});

test('a trigger that does not answer within the budget -> error DEADLINE_EXCEEDED naming the trigger', async () => {
  const out = await checkStream(scenario('LATE_ANSWER'), opts({ timeoutMs: 150 }));
  assert.equal(out.result, 'error');
  assert.equal(out.code, 'DEADLINE_EXCEEDED');
  assert.match(out.error, /^trigger PriceService\/CreateAlert failed: /);
  // The server made the alert after the deadline; the client never learnt its id.
  await new Promise((r) => { setTimeout(r, 300); });
  alerts.clear();
});

test('no response headers: the trigger goes out after trigger.delayMs (default 1 s)', async () => {
  watch.headers = false;
  watch.heartbeat = false;
  const quick = await checkStream(scenario('OK', { trigger: { ...scenario('OK').trigger, delayMs: 100 } }), opts());
  assert.equal(quick.result, 'ok', quick.error);
  const started = Date.now();
  const byDefault = await checkStream(scenario('OK'), opts({ timeoutMs: 2500 }));
  assert.equal(byDefault.result, 'ok', byDefault.error);
  assert.ok(Date.now() - started >= 950, 'waited for the default delay');
  watch.heartbeat = true;
  const t0 = Date.now();
  const byFrame = await checkStream(scenario('OK'), opts({ timeoutMs: 2500 }));
  assert.equal(byFrame.result, 'ok', byFrame.error);
  assert.ok(Date.now() - t0 < 700, 'a first frame shows the stream is open');
  assert.equal(alerts.size, 0);
});

test('a failed cleanup does not change the result; it is logged and counted with the custom labels', async (t) => {
  metrics.useLabelNames(['team'], ['id', 'note']);
  t.after(() => metrics.useLabelNames([], []));
  const cfg = {
    addr, tls: false, dc: 'scn', firstFrameTimeoutMs: 1500, minFrames: 1, protoIncludeDirs: [],
  };
  const s = scenario('KEEP', { labels: { team: 'pricing' } });
  const labels = {
    stream: s.name, method: 'WatchAlerts', addr, dc: 'scn', team: 'pricing',
  };
  metrics.startStreamSeries(labels, s);
  const out = await checkOnce(cfg, s);
  assert.equal(out.result, 'ok', out.error);
  assert.equal(out.cleanups[0].result, 'error');
  assert.equal(out.cleanups[0].code, 'INTERNAL');
  assert.match(out.cleanups[0].error, /^cleanup PriceService\/DeleteAlert failed: 13 INTERNAL: cannot delete$/);
  const counted = (await metrics.cleanupTotal.get()).values.filter((v) => v.labels.dc === 'scn');
  const by = Object.fromEntries(counted.map((v) => [v.labels.result, v.value]));
  assert.deepEqual(by, { ok: 0, error: 1 });
  assert.ok(counted.every((v) => v.labels.team === 'pricing'));
  assert.equal(alerts.size, 1, 'the alert is left on the server');
  alerts.clear();
});

test('a trigger field the response does not have -> error (identity) or a failed cleanup', async () => {
  const noField = await checkStream(scenario('OK', {
    expect: { match: { 'alert.id': '${trigger.nope}' } },
  }), opts());
  assert.equal(noField.result, 'error');
  assert.equal(noField.error, 'trigger PriceService/CreateAlert: the trigger\'s response has no field "nope"');
  assert.equal(noField.cleanups[0].result, 'ok', 'the trigger made the alert, so the cleanup runs');
  const badCleanup = await checkStream(scenario('OK', { cleanup: { method: 'DeleteAlert', request: { id: '${trigger.nope}' } } }), opts());
  assert.equal(badCleanup.result, 'ok');
  assert.match(badCleanup.cleanups[0].error, /^cleanup PriceService\/DeleteAlert failed: the trigger's response has no field "nope"$/);
  alerts.clear();
});

test('server reflection: the stream and its trigger and cleanup get their schema from the server', async () => {
  clearCaches();
  const s = scenario('OK');
  delete s.proto;
  s.reflection = true;
  const out = await checkStream(s, opts());
  assert.equal(out.result, 'ok', out.error);
  assert.equal(alerts.size, 0);
  const notUnary = await checkStream({ ...s, cleanup: { method: 'WatchAlerts' } }, opts());
  assert.equal(notUnary.result, 'error');
  assert.equal(notUnary.error, '"cleanup" needs a unary method; WatchAlerts is server-streaming');
  assert.deepEqual(methodsCalled(), ['CreateAlert', 'DeleteAlert'], 'a call that cannot be made stops the check before the trigger');
});

test('auth: the trigger and the cleanup carry the token, a token source\'s too', async (t) => {
  const plain = await checkStream(scenario('OK'), opts({ auth: { token: 'tok-1' } }));
  assert.equal(plain.result, 'ok', plain.error);
  assert.deepEqual(calls.map(([, a]) => a), ['Bearer tok-1', 'Bearer tok-1']);
  calls.length = 0;
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-')), 'token');
  fs.writeFileSync(file, 'tok-from-file\n');
  const auth = { tokenSource: { file } };
  await useTokenSource(auth);
  t.after(() => useTokenSource(undefined));
  const sourced = await checkStream(scenario('OK'), opts({ auth }));
  assert.equal(sourced.result, 'ok', sourced.error);
  assert.deepEqual(calls.map(([, a]) => a), ['Bearer tok-from-file', 'Bearer tok-from-file']);
});

test('probesPerRun: every probe makes and deletes its own alert', async () => {
  const out = await checkStream(scenario('OK', { probesPerRun: 2 }), opts());
  assert.equal(out.result, 'ok', out.error);
  assert.equal(out.probesOk, 2);
  assert.equal(out.cleanups.length, 2);
  assert.deepEqual(methodsCalled().sort(), ['CreateAlert', 'CreateAlert', 'DeleteAlert', 'DeleteAlert']);
  assert.equal(alerts.size, 0);
});

test('perEndpoint: the trigger and cleanup go to the stream\'s endpoint, a trigger with its own addr to that addr', async () => {
  // The host name does not resolve: only calls pinned to the endpoint can connect.
  const pinned = { addr: `scenario.invalid:${port}`, endpoint: addr };
  const out = await checkStream(scenario('OK'), opts(pinned));
  assert.equal(out.result, 'ok', out.error);
  assert.deepEqual(calls.map(([, , host]) => host), [`scenario.invalid:${port}`, `scenario.invalid:${port}`]);
  calls.length = 0;
  const own = scenario('OK');
  own.trigger = { ...own.trigger, addr: `localhost:${port}` };
  const viaName = await checkStream(own, opts(pinned));
  assert.equal(viaName.result, 'ok', viaName.error);
  assert.deepEqual(calls.map(([, , host]) => host), [`localhost:${port}`, `scenario.invalid:${port}`]);
  assert.equal(alerts.size, 0);
});

test('a trigger on a stream that is not server-streaming -> error at run time (method from reflection)', async () => {
  clearCaches();
  const s = scenario('OK', { method: 'GetPrice' });
  delete s.proto;
  s.reflection = true;
  const out = await checkStream(s, opts());
  assert.equal(out.result, 'error');
  assert.match(out.error, /"trigger" needs a server-streaming method; GetPrice is unary/);
  assert.deepEqual(methodsCalled(), []);
});

test('endScenarios (shutdown) ends the checks in progress, which still clean up', async (t) => {
  const pending = checkStream(scenario('DROP'), opts({ timeoutMs: 10000 }));
  t.after(() => endScenarios());
  await new Promise((r) => { setTimeout(r, 300); });
  assert.equal(alerts.size, 1, 'the trigger made its alert');
  const started = Date.now();
  await endScenarios();
  assert.ok(Date.now() - started < 2000);
  const out = await pending;
  assert.equal(out.result, 'error');
  assert.equal(out.error, 'the checker is shutting down');
  assert.deepEqual(out.cleanups, [{ result: 'ok', code: null, error: null }]);
  assert.equal(alerts.size, 0);
  await endScenarios(); // nothing in progress: resolves at once
});
