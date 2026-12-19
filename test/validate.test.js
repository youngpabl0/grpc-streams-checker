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
