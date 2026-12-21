/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * The bundled Grafana dashboard. Counters that start at 0 must not fill the
 * legends of the per-minute bar panels with rows that never moved.
 */
'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const dashboard = JSON.parse(fs.readFileSync(
  path.join(__dirname, '..', 'deploy', 'grafana', 'grpc-streams-checker-dashboard.json'), 'utf8'));

test('every per-minute increase() panel leaves out zero rows', () => {
  const perMinute = dashboard.panels.flatMap((p) => (p.targets || []).map((t) => ({ title: p.title, expr: t.expr })))
    .filter(({ expr }) => /increase\([^)]*\[\$__interval\]\)/.test(expr));
  assert.deepEqual(perMinute.map(({ title }) => title), [
    'Checks by result', 'gRPC error codes', 'Validation failures by rule',
    'Held stream resets by reason', 'Invalid held frames by rule',
  ]);
  for (const { title, expr } of perMinute) assert.match(expr, /\) > 0$/, title);
});

test('the gap panel reads the seconds gauge with a 5 s threshold, as GrpcStreamStuttering', () => {
  const panel = dashboard.panels.find((p) => p.title === 'Max inter-frame gap');
  assert.match(panel.targets[0].expr, /grpc_stream_max_inter_frame_gap_seconds/);
  assert.equal(panel.fieldConfig.defaults.unit, 's');
  assert.deepEqual(panel.fieldConfig.defaults.thresholds.steps.map((s) => s.value), [null, 5]);
  const rules = fs.readFileSync(path.join(__dirname, '..', 'deploy', 'helm', 'grpc-streams-checker', 'files',
    'grpc-streams-checker.rules.yml'), 'utf8');
  assert.match(rules, /expr: grpc_stream_max_inter_frame_gap_seconds > 5\n/);
});

test('per-stream panels keep the endpoints of a perEndpoint stream apart and name them in the legend', () => {
  const targets = dashboard.panels.flatMap((p) => (p.targets || []).map((t) => ({ title: p.title, ...t })));
  const perStream = targets.filter((t) => /\b(max|sum) by \(stream[,)]/.test(t.expr) && !/hold_/.test(t.expr) && !/\[\$__interval\]/.test(t.expr));
  assert.ok(perStream.length >= 7, `${perStream.length} per-stream targets`);
  for (const t of perStream) {
    for (const by of t.expr.match(/by \(stream[^)]*\)/g)) assert.match(by, /\bendpoint\b/, t.title);
    assert.match(t.legendFormat, /^\{\{stream\}\} \{\{endpoint\}\}/, t.title);
  }
  const alerts = dashboard.panels.find((p) => p.title === 'Firing alerts' && p.type === 'table');
  assert.match(alerts.targets[0].expr, /by \(alertname, severity, stream, endpoint\)/);
});
