/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

// Compiled `match` regexes by their config string: a held stream validates every frame.
const regexes = new Map();

/**
 * Validate one decoded frame against the stream's `expect` rules.
 *
 * Supported rules:
 *   expect.fields: array of dotted paths that must exist and be non-empty
 *                  (e.g. ["price", "meta.ts"]).
 *   expect.match:  object of dotted path -> expected value. String values
 *                  starting and ending with "/" are treated as regexes.
 *   expect.range:  object of dotted path -> { min, max } (either bound may be
 *                  left out). The value must be a finite number or a numeric
 *                  string (int64 fields arrive as strings) within the bounds.
 *
 * @param {object} frame decoded protobuf message (plain object)
 * @param {object} [expect] validation rules from the stream config
 * @return {{ok: boolean, rule: ?string, detail: ?string}}
 */
function validateFrame(frame, expect) {
  const rules = expect || {};

  for (const path of rules.fields || []) {
    const value = dig(frame, path);
    if (value === undefined || value === null || value === '') {
      return { ok: false, rule: 'missing_field', detail: `field "${path}" is missing or empty` };
    }
  }

  for (const [path, expected] of Object.entries(rules.match || {})) {
    const actual = dig(frame, path);
    if (typeof expected === 'string' && expected.length > 2 && expected.startsWith('/') && expected.endsWith('/')) {
      let re = regexes.get(expected);
      if (!re) regexes.set(expected, (re = new RegExp(expected.slice(1, -1))));
      if (!re.test(String(actual))) {
        return { ok: false, rule: 'mismatch', detail: `field "${path}"="${actual}" !~ ${expected}` };
      }
    } else if (String(actual) !== String(expected)) {
      return { ok: false, rule: 'mismatch', detail: `field "${path}"="${actual}" != "${expected}"` };
    }
  }

  for (const [path, { min, max }] of Object.entries(rules.range || {})) {
    const actual = dig(frame, path);
    const n = typeof actual === 'number' || (typeof actual === 'string' && actual.trim() !== '') ? Number(actual) : NaN;
    if (!Number.isFinite(n) || n < min || n > max) {
      const bounds = [min !== undefined && `>= ${min}`, max !== undefined && `<= ${max}`].filter(Boolean).join(' and ');
      return { ok: false, rule: 'out_of_range', detail: `field "${path}"=${JSON.stringify(actual)} is not a number ${bounds}` };
    }
  }

  return { ok: true, rule: null, detail: null };
}

function dig(obj, dotted) {
  return dotted.split('.').reduce((node, key) => (node == null ? undefined : node[key]), obj);
}

// ${NAME} in the requests of a trigger and a cleanup, and in expect.match of
// a stream with a trigger: CHECK_ID (a random id made for each check),
// trigger.<dotted.path> (a field of the trigger's response) or, in the
// requests only, an environment variable.
const PLACEHOLDER = /\$\{([A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*)\}/g;

/** The names of the placeholders in `value` (strings at any depth), in order. */
function placeholders(value) {
  if (typeof value === 'string') return [...value.matchAll(PLACEHOLDER)].map((m) => m[1]);
  if (value && typeof value === 'object') return Object.values(value).flatMap(placeholders);
  return [];
}

/** True for a placeholder only a scenario check fills: CHECK_ID or trigger.<path>. */
const isScenarioName = (name) => name === 'CHECK_ID' || name.startsWith('trigger.');

/**
 * The `expect` of a stream with a trigger in two: `identity`, the
 * expect.match entries with CHECK_ID or a trigger field, which tell the
 * check's own frame from the other traffic on the stream, and `rest`, every
 * other rule, which that frame must then pass.
 */
function splitExpect(expect = {}) {
  const identity = {};
  const restMatch = {};
  for (const [field, v] of Object.entries(expect.match || {})) {
    (placeholders(v).some(isScenarioName) ? identity : restMatch)[field] = v;
  }
  const rest = { ...expect };
  delete rest.match;
  if (Object.keys(restMatch).length) rest.match = restMatch;
  return { identity: { match: identity }, rest };
}

// Longest value of an info label; a longer one is cut to this many characters.
const MAX_INFO_VALUE_LENGTH = 100;

/**
 * Values of the info labels of a stream from one frame: for each label of
 * `infoLabels` ({ label: "dotted.path" }) the field's value as a string, cut
 * to MAX_INFO_VALUE_LENGTH characters. A missing field gives "", bytes their
 * base64, a message or a list its JSON.
 *
 * @param {object} frame decoded frame
 * @param {object} infoLabels label name -> dotted path
 * @return {object} label name -> value
 */
function infoValues(frame, infoLabels) {
  return Object.fromEntries(Object.entries(infoLabels).map(([label, p]) => {
    const v = dig(frame, p);
    let text;
    if (v == null) text = '';
    else if (Buffer.isBuffer(v)) text = v.toString('base64');
    else text = typeof v === 'object' ? JSON.stringify(v) : String(v);
    return [label, text.slice(0, MAX_INFO_VALUE_LENGTH)];
  }));
}

module.exports = {
  validateFrame, dig, infoValues, MAX_INFO_VALUE_LENGTH, PLACEHOLDER, placeholders, isScenarioName, splitExpect,
};
