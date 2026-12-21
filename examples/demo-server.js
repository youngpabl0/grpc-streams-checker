#!/usr/bin/env node
/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * Tiny demo gRPC server so you can try the checker end-to-end:
 *
 *   node examples/demo-server.js          # serves PriceService on :50051: PriceStream
 *                                         # (server stream), WatchPrices (bidirectional),
 *                                         # RecordTicks (client stream), GetPrice (unary),
 *                                         # CreateAlert / DeleteAlert (unary) and
 *                                         # WatchAlerts (server stream of alert events)
 *   cp streams.example.json streams.json
 *   node src/index.js --once              # all checks should pass
 *
 * Flags for failure-mode demos:
 *   --silent      open the stream but never send a frame  -> result: timeout
 *   --broken      send frames with missing fields         -> result: validation_failed
 *   --slow=2000   delay between frames, ms                -> watch max_inter_frame_gap_seconds
 *   --stale       keep sending one cached tick, 60s old    -> result: stale (with a freshness rule)
 *   --error=UNAVAILABLE   end every stream with this gRPC status -> result: error{code}
 *   --stall=20    send frames for 20 s, then keep each stream open and silent
 *                 -> checks pass, a held stream ("hold") resets with reason silence
 *   --drop-alerts CreateAlert answers but no "created" event goes out on WatchAlerts
 *                 (heartbeats still do) -> a scenario check ("trigger") ends with timeout
 *
 * Extra knobs (used by the docker-compose demo stack):
 *   --port=50051  listen port
 *   --jitter=300  add a random 0..N ms to every frame delay
 *   --cycle=120   rotate through normal, slow, broken, silent, error,
 *                 spending N seconds in each phase (failures and recoveries)
 *   --reflection  also serve the gRPC server reflection API (v1 and v1alpha),
 *                 so a stream config can use "reflection": true instead of a .proto
 *   --require-token=accesstoken   accept only calls whose header "accesstoken"
 *                 carries a valid JWT of demo-token-server.js (else
 *                 UNAUTHENTICATED); a stream ends with UNAUTHENTICATED when
 *                 the token it was opened with expires
 */
'use strict';

const os = require('os');
const path = require('path');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const { LOADER_OPTS } = require('../src/reflection');

const packageDef = protoLoader.loadSync(path.join(__dirname, 'price.proto'), LOADER_OPTS);
const proto = grpc.loadPackageDefinition(packageDef);

function flag(name) {
  const arg = process.argv.find((a) => a.startsWith(`--${name}=`));
  return arg ? arg.slice(name.length + 3) : undefined;
}

const silent = process.argv.includes('--silent');
const broken = process.argv.includes('--broken');
const stale = process.argv.includes('--stale');
const errorCode = flag('error');
const delayMs = flag('slow') ? Number(flag('slow')) : 200;
const jitterMs = Number(flag('jitter') || 0);
const port = Number(flag('port') || 50051);
const cycleSeconds = Number(flag('cycle') || 0);
const reflection = process.argv.includes('--reflection');
const stallMs = Number(flag('stall') || 0) * 1000;
const tokenHeader = flag('require-token');
const dropAlerts = process.argv.includes('--drop-alerts');
// Sent in every tick: tells which replica answered ("infoLabels" in the demo stack).
const hostname = os.hostname();

const CYCLE = ['normal', 'slow', 'broken', 'silent', 'error'];
const startedAt = Date.now();

// The mode in force right now: fixed by flags, or rotating with --cycle.
function currentMode() {
  if (cycleSeconds > 0) {
    const phase = Math.floor((Date.now() - startedAt) / 1000 / cycleSeconds);
    return CYCLE[phase % CYCLE.length];
  }
  if (silent) return 'silent';
  if (broken) return 'broken';
  if (stale) return 'stale';
  if (errorCode) return 'error';
  return 'normal';
}

// Write ticks into `call` in the mode in force; nextSymbol() names each tick.
// Returns a function that stops the ticks.
function pushTicks(call, nextSymbol) {
  const mode = currentMode();
  if (mode === 'silent') return () => {}; // stream stays open, no frames: the failure uptime checks miss

  if (mode === 'error') {
    const name = errorCode || 'UNAVAILABLE';
    const code = grpc.status[name] !== undefined ? grpc.status[name] : grpc.status.UNAVAILABLE;
    call.emit('error', { code, details: `demo server: ${name}` });
    return () => {};
  }

  // In --cycle mode the "slow" phase has its own pace; otherwise --slow sets it.
  const baseDelay = mode === 'slow' ? 1500 : delayMs;
  const openedAt = Date.now();
  let timer;
  const next = () => {
    if (stallMs && Date.now() - openedAt >= stallMs) return; // --stall: open and silent from now on
    timer = setTimeout(() => {
      const symbol = nextSymbol();
      if (mode === 'broken') {
        call.write({ symbol: '', price: 0, ts: 0 }); // fails "fields" validation
      } else if (mode === 'stale') {
        // the same snapshot over and over: frames flow, payloads are valid, data is old
        call.write({ symbol, price: 50123.45, ts: startedAt - 60000, server: hostname });
      } else {
        call.write({ symbol, price: 50000 + Math.random() * 1000, ts: Date.now(), server: hostname });
      }
      next();
    }, baseDelay + Math.random() * jitterMs);
  };
  next();
  return () => clearTimeout(timer);
}

function priceStream(call) {
  const stop = pushTicks(call, () => call.request.symbol || 'BTCUSD');
  call.on('cancelled', stop);
  call.on('error', stop);
}

// {"action": "subscribe", "symbols": [...]} starts ticks for those symbols (in
// turn), any other action stops them; the server ends the stream when the client
// half-closes.
function watchPrices(call) {
  let stop = () => {};
  call.on('data', (req) => {
    stop();
    const symbols = req.symbols.length ? req.symbols : ['BTCUSD'];
    let i = 0;
    if (req.action === 'subscribe') stop = pushTicks(call, () => symbols[i++ % symbols.length]);
  });
  call.on('end', () => { stop(); call.end(); });
  call.on('cancelled', () => stop());
  call.on('error', () => stop());
}

// Counts the ticks the client sends and answers once the client half-closes.
function recordTicks(call, callback) {
  let count = 0;
  call.on('data', () => { count += 1; });
  call.on('end', () => callback(null, { count, ts: Date.now() }));
}

// Answers one tick in the mode in force: never in silent mode, the status in
// error mode, an empty tick in broken mode, the cached tick in stale mode,
// after the --slow delay otherwise (the "slow" phase of --cycle waits 1.5 s).
function getPrice(call, callback) {
  const mode = currentMode();
  if (mode === 'silent') return;
  if (mode === 'error') {
    const name = errorCode || 'UNAVAILABLE';
    callback({ code: grpc.status[name] ?? grpc.status.UNAVAILABLE, details: `demo server: ${name}` });
    return;
  }
  const symbol = call.request.symbol || 'BTCUSD';
  const timer = setTimeout(() => {
    if (mode === 'broken') callback(null, { symbol: '', price: 0, ts: 0 });
    else if (mode === 'stale') callback(null, { symbol, price: 50123.45, ts: startedAt - 60000, server: hostname });
    else callback(null, { symbol, price: 50000 + Math.random() * 1000, ts: Date.now(), server: hostname });
  }, (mode === 'slow' ? 1500 : delayMs) + Math.random() * jitterMs);
  call.on('cancelled', () => clearTimeout(timer));
}

// Price alerts, by id, and the open WatchAlerts streams. CreateAlert and
// DeleteAlert log the number of alerts held, so leftovers of scenario checks
// whose cleanup failed are easy to see. Alerts do not depend on the mode.
const alerts = new Map();
const alertWatchers = new Set();
let alertSeq = 0;

function createAlert(call, callback) {
  // int64 arrives as a string; a missing field as "0"
  const expiresAt = Number(call.request.expires_at);
  const now = Math.floor(Date.now() / 1000);
  if (!(expiresAt > now)) {
    return callback({ code: grpc.status.INVALID_ARGUMENT, details: `demo server: expires_at ${call.request.expires_at} is missing or not in the future (now ${now})` });
  }
  alertSeq += 1;
  const alert = { ...call.request, id: `alert-${alertSeq}` };
  alerts.set(alert.id, alert);
  console.log(`alert ${alert.id} created, ${alerts.size} held, expires_at ${expiresAt} (in ${expiresAt - now} s)`);
  if (!dropAlerts) for (const w of alertWatchers) w.write({ type: 'created', alert, ts: Date.now() });
  return callback(null, alert);
}

function deleteAlert(call, callback) {
  const { id } = call.request;
  if (!alerts.delete(id)) return callback({ code: grpc.status.NOT_FOUND, details: `demo server: no alert ${id}` });
  console.log(`alert ${id} deleted, ${alerts.size} held`);
  return callback(null, { remaining: alerts.size });
}

// The response headers go out at once: they tell the client the subscription
// is registered, so an event created from now on reaches this stream.
function watchAlerts(call) {
  call.sendMetadata(new grpc.Metadata());
  alertWatchers.add(call);
  const timer = setInterval(() => call.write({ type: 'heartbeat', ts: Date.now() }), 1000);
  const stop = () => {
    clearInterval(timer);
    alertWatchers.delete(call);
  };
  call.on('cancelled', stop);
  call.on('error', stop);
}

// --require-token: refuse a call without a valid token; end it when the token expires.
function withToken(handler) {
  if (!tokenHeader) return handler;
  const { verifyToken } = require('./demo-token-server');
  return (call, callback) => {
    let timer;
    let answered = false;
    const cb = callback && ((...args) => {
      if (answered) return;
      answered = true;
      clearTimeout(timer);
      callback(...args);
    });
    const refuse = (details) => {
      const err = { code: grpc.status.UNAUTHENTICATED, details: `demo server: ${details}` };
      if (cb) cb(err); else call.emit('error', err);
    };
    const expiresAt = verifyToken(call.metadata.get(tokenHeader)[0]);
    if (expiresAt instanceof Error) return refuse(expiresAt.message);
    timer = setTimeout(() => refuse('token expired'), expiresAt - Date.now());
    for (const ev of ['cancelled', 'error', 'finish']) call.on(ev, () => clearTimeout(timer));
    return handler(call, cb);
  };
}

const server = new grpc.Server();
server.addService(proto.example.v1.PriceService.service, {
  PriceStream: withToken(priceStream),
  WatchPrices: withToken(watchPrices),
  RecordTicks: withToken(recordTicks),
  GetPrice: withToken(getPrice),
  CreateAlert: withToken(createAlert),
  DeleteAlert: withToken(deleteAlert),
  WatchAlerts: withToken(watchAlerts),
});
if (reflection) {
  // required lazily: @grpc/reflection is a dev dependency, only this flag needs it
  const { ReflectionService } = require('@grpc/reflection');
  new ReflectionService(packageDef).addToServer(server);
}
server.bindAsync(`0.0.0.0:${port}`, grpc.ServerCredentials.createInsecure(), (err) => {
  if (err) { console.error(err); process.exit(1); }
  const mode = cycleSeconds > 0 ? `cycle (${CYCLE.join(' > ')}, ${cycleSeconds}s each)` : currentMode();
  const stall = stallMs ? `, every stream stalls after ${stallMs / 1000}s` : '';
  const token = tokenHeader ? `, token required in "${tokenHeader}"` : '';
  const drop = dropAlerts ? ', alert events dropped' : '';
  console.log(`demo PriceService on :${port}, mode: ${mode}${stall}${reflection ? ', reflection on' : ''}${token}${drop}`);
});
