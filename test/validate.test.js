/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { validateFrame } = require('../src/validate');

test('passes a frame with no rules', () => {
  const v = validateFrame({ price: 1 }, undefined);
  assert.equal(v.ok, true);
});

test('passes a message without fields (google.protobuf.Empty heartbeat)', () => {
  const v = validateFrame({}, {});
  assert.equal(v.ok, true);
});

test('fields: rejects missing field', () => {
  const v = validateFrame({ price: 1 }, { fields: ['symbol'] });
  assert.equal(v.ok, false);
  assert.equal(v.rule, 'missing_field');
  assert.match(v.detail, /symbol/);
});

test('fields: rejects empty-string field', () => {
  const v = validateFrame({ symbol: '' }, { fields: ['symbol'] });
  assert.equal(v.ok, false);
  assert.equal(v.rule, 'missing_field');
});

test('fields: accepts zero as a present value', () => {
  const v = validateFrame({ price: 0 }, { fields: ['price'] });
  assert.equal(v.ok, true);
});

test('fields: dotted paths reach nested values', () => {
  const ok = validateFrame({ meta: { ts: 5 } }, { fields: ['meta.ts'] });
  assert.equal(ok.ok, true);
  const bad = validateFrame({ meta: {} }, { fields: ['meta.ts'] });
  assert.equal(bad.ok, false);
});

test('match: exact value passes, wrong value fails', () => {
  const ok = validateFrame({ symbol: 'BTCUSD' }, { match: { symbol: 'BTCUSD' } });
  assert.equal(ok.ok, true);
  const bad = validateFrame({ symbol: 'ETHUSD' }, { match: { symbol: 'BTCUSD' } });
  assert.equal(bad.ok, false);
  assert.equal(bad.rule, 'mismatch');
});

test('match: /regex/ values are treated as regexes', () => {
  const ok = validateFrame({ symbol: 'BTCUSD' }, { match: { symbol: '/^BTC/' } });
  assert.equal(ok.ok, true);
  const bad = validateFrame({ symbol: 'ETHUSD' }, { match: { symbol: '/^BTC/' } });
  assert.equal(bad.ok, false);
});

test('match: numbers compare loosely as strings', () => {
  const v = validateFrame({ code: 42 }, { match: { code: '42' } });
  assert.equal(v.ok, true);
});

test('range: a number within the bounds passes, either bound may be left out', () => {
  assert.equal(validateFrame({ price: 5 }, { range: { price: { min: 0, max: 10 } } }).ok, true);
  assert.equal(validateFrame({ price: 0 }, { range: { price: { min: 0 } } }).ok, true);
  assert.equal(validateFrame({ price: -3 }, { range: { price: { max: 10 } } }).ok, true);
});

test('range: below min, above max, not a number or missing -> out_of_range', () => {
  for (const frame of [{ price: -1 }, { price: 11 }, { price: 'abc' }, { price: '' }, { price: true }, { price: NaN }, {}]) {
    const v = validateFrame(frame, { range: { price: { min: 0, max: 10 } } });
    assert.equal(v.ok, false, JSON.stringify(frame));
    assert.equal(v.rule, 'out_of_range');
  }
  assert.match(validateFrame({ price: -1 }, { range: { price: { min: 0 } } }).detail, /"price"=-1 is not a number >= 0$/);
});

test('range: an int64 field decoded as a string compares as a number', () => {
  const rule = { range: { 'meta.ts': { min: 1700000000000, max: 9007199254740991 } } };
  assert.equal(validateFrame({ meta: { ts: '1766100000000' } }, rule).ok, true);
  assert.equal(validateFrame({ meta: { ts: '-5' } }, rule).rule, 'out_of_range');
  // compared as numbers, not as text: "10" > 9
  assert.equal(validateFrame({ n: '10' }, { range: { n: { max: 9 } } }).rule, 'out_of_range');
});

test('timePlaceholders: names with optional signed second offsets; malformed ones and huge offsets named; longer names left alone', () => {
  const { timePlaceholders } = require('../src/validate');
  assert.deepEqual(timePlaceholders({ a: '${NOW_SECONDS}', b: ['x ${NOW_MS-5} ${NOW_RFC3339+180} y'], n: 3 }), [
    { text: '${NOW_SECONDS}', name: 'NOW_SECONDS', offset: 0 },
    { text: '${NOW_MS-5}', name: 'NOW_MS', offset: -5 },
    { text: '${NOW_RFC3339+180}', name: 'NOW_RFC3339', offset: 180 },
  ]);
  assert.deepEqual(timePlaceholders('${NOW_SECONDS_LATER} ${NOW_MSG} ${HOME} ${NOW}'), [], 'other names are environment variables');
  for (const text of ['${NOW_SECONDS + 180}', '${NOW_MS+1.5}', '${NOW_MS+}', '${NOW_RFC3339+3m}', '${NOW_SECONDS++5}', '${NOW_MS.x}']) {
    const name = text.match(/NOW_(SECONDS|MS|RFC3339)/)[0];
    assert.deepEqual(timePlaceholders(text), [{
      text, problem: `"${text}" is not a time placeholder: write \${${name}}, or \${${name}+N} or \${${name}-N} with a whole number of seconds N`,
    }], text);
  }
  assert.equal(timePlaceholders('${NOW_SECONDS+3153600001}')[0].problem, '"${NOW_SECONDS+3153600001}": the offset is at most 3153600000 seconds (about 100 years)');
  assert.equal(timePlaceholders('${NOW_SECONDS-3153600000}')[0].offset, -3153600000);
});
