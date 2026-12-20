/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * recordCheck(): what one check leaves in the registry. The last-value gauges
 * of a check's measurements must not keep a good value while a stream is down.
 */
'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const metrics = require('../src/metrics');

const labels = { stream: 'm', method: 'PriceStream', addr: 'x:1', dc: 'test' };

const result = (over) => ({
  result: 'ok', firstFrameMs: 120, maxGapMs: 300, frames: 3, code: null, error: null, failedRule: null, dataAgeSeconds: 0.5, ...over,
});

async function series(name) {
  const metric = await metrics.register.getSingleMetric(name).get();
  return metric.values.filter((v) => v.labels.stream === labels.stream);
}

test('a passing check sets the gap and data-age gauges', async () => {
  metrics.recordCheck(labels, result());
  assert.deepEqual((await series('grpc_stream_max_inter_frame_ms')).map((v) => v.value), [300]);
  assert.deepEqual((await series('grpc_stream_data_age_seconds')).map((v) => v.value), [0.5]);
});

test('a check that measured nothing removes the gap and data-age series; counters and histogram keep counting', async () => {
  metrics.recordCheck(labels, result());
  metrics.recordCheck(labels, result({
    result: 'timeout', firstFrameMs: 0, maxGapMs: 0, frames: 0, error: 'no frame', dataAgeSeconds: null,
  }));
  assert.deepEqual(await series('grpc_stream_max_inter_frame_ms'), []);
  assert.deepEqual(await series('grpc_stream_data_age_seconds'), []);
  assert.deepEqual((await series('grpc_stream_up')).map((v) => v.value), [0]);
  assert.deepEqual((await series('grpc_stream_frames_last_check')).map((v) => v.value), [0]);
  assert.ok((await series('grpc_stream_frames_total'))[0].value >= 6);
  const count = (await series('grpc_stream_first_frame_duration_seconds'))
    .find((v) => v.metricName === 'grpc_stream_first_frame_duration_seconds_count');
  assert.ok(count.value >= 2);

  // the next good check brings the series back
  metrics.recordCheck(labels, result({ maxGapMs: 250, dataAgeSeconds: 1 }));
  assert.deepEqual((await series('grpc_stream_max_inter_frame_ms')).map((v) => v.value), [250]);
  assert.deepEqual((await series('grpc_stream_data_age_seconds')).map((v) => v.value), [1]);
});

test('a failed check reports what it measured itself: the data age of a stale frame, no gap after one frame', async () => {
  metrics.recordCheck(labels, result());
  metrics.recordCheck(labels, result({
    result: 'stale', frames: 1, maxGapMs: 0, error: 'too old', failedRule: null, dataAgeSeconds: 60,
  }));
  assert.deepEqual(await series('grpc_stream_max_inter_frame_ms'), []);
  assert.deepEqual((await series('grpc_stream_data_age_seconds')).map((v) => v.value), [60]);
});

test('slow_first_frame and frame_gap checks keep what they measured: the first-frame time and the gap', async () => {
  const firstFrameCount = async () => (await series('grpc_stream_first_frame_duration_seconds'))
    .find((v) => v.metricName === 'grpc_stream_first_frame_duration_seconds_count').value;
  metrics.recordCheck(labels, result());
  const before = await firstFrameCount();
  metrics.recordCheck(labels, result({
    result: 'slow_first_frame', firstFrameMs: 2100, maxGapMs: 0, frames: 1, error: 'first frame after 2100ms', dataAgeSeconds: null,
  }));
  assert.equal(await firstFrameCount(), before + 1);
  assert.deepEqual(await series('grpc_stream_max_inter_frame_ms'), []);
  assert.deepEqual((await series('grpc_stream_up')).map((v) => v.value), [0]);

  metrics.recordCheck(labels, result({ result: 'frame_gap', maxGapMs: 2500, frames: 3, error: '2500ms between frames 2 and 3' }));
  assert.deepEqual((await series('grpc_stream_max_inter_frame_ms')).map((v) => v.value), [2500]);
  const byResult = (await metrics.register.getSingleMetric('grpc_stream_check_total').get()).values
    .filter((v) => v.labels.stream === labels.stream && ['slow_first_frame', 'frame_gap'].includes(v.labels.result));
  assert.equal(byResult.length, 2);
});

test('the gauge grpc_stream_first_frame_ms is gone; the histogram replaces it', async () => {
  assert.equal(metrics.register.getSingleMetric('grpc_stream_first_frame_ms'), undefined);
  assert.ok(metrics.register.getSingleMetric('grpc_stream_first_frame_duration_seconds'));
});

test('the probe success ratio follows the last check of several probes and goes when a check has one probe', async () => {
  const framesTotal = async () => (await series('grpc_stream_frames_total'))[0].value;
  metrics.recordCheck(labels, result());
  assert.deepEqual(await series('grpc_stream_probe_success_ratio'), []);
  const before = await framesTotal();
  metrics.recordCheck(labels, result({ result: 'timeout', frames: 0, framesReceived: 10, probes: 6, probesOk: 5 }));
  assert.deepEqual((await series('grpc_stream_probe_success_ratio')).map((v) => v.value), [5 / 6]);
  assert.equal(await framesTotal(), before + 10, 'frames of all probes count');
  metrics.recordCheck(labels, result({ result: 'error', frames: 0, framesReceived: 0, probes: 6, probesOk: 0 }));
  assert.deepEqual((await series('grpc_stream_probe_success_ratio')).map((v) => v.value), [0]);
  metrics.recordCheck(labels, result());
  assert.deepEqual(await series('grpc_stream_probe_success_ratio'), []);
});

test('the help text of every metric with a unit in its name states that unit', async () => {
  const families = (await metrics.register.getMetricsAsJSON()).filter((m) => m.name.startsWith('grpc_stream_'));
  const unit = (name) => {
    if (name.endsWith('_timestamp_seconds')) return /Unix timestamp/;
    if (name.endsWith('_seconds')) return /in seconds/;
    if (name.endsWith('_ms')) return /in milliseconds/;
    return null;
  };
  const withUnit = families.filter((m) => unit(m.name));
  assert.ok(withUnit.length >= 7, `found ${withUnit.length}`);
  for (const m of withUnit) assert.match(m.help, unit(m.name), m.name);
});
