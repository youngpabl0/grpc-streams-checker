/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createFrameParser, parseTrailers, statusOf, encodeFrame } = require('../src/grpcweb');

const msg = (text) => encodeFrame(Buffer.from(text));
const trailers = (text) => encodeFrame(Buffer.from(text), 0x80);
const show = (frames) => frames.map((f) => `${f.trailers ? 'T' : 'M'}:${f.data.toString()}`);

test('a frame split over chunks is returned once it is complete', () => {
  const parser = createFrameParser();
  const bytes = msg('hello');
  assert.deepEqual(parser.push(bytes.subarray(0, 3)), []); // inside the prefix
  assert.deepEqual(parser.push(bytes.subarray(3, 7)), []); // inside the message
  assert.equal(parser.pendingBytes, 7);
  assert.deepEqual(show(parser.push(bytes.subarray(7))), ['M:hello']);
  assert.equal(parser.pendingBytes, 0);
});

test('one chunk with several frames, the last one cut short', () => {
  const parser = createFrameParser();
  const tail = msg('three');
  const chunk = Buffer.concat([msg('one'), msg(''), msg('two'), tail.subarray(0, 6)]);
  assert.deepEqual(show(parser.push(chunk)), ['M:one', 'M:', 'M:two']);
  assert.deepEqual(show(parser.push(tail.subarray(6))), ['M:three']);
});

test('trailers frame: flag 0x80, header lines parsed and grpc-message decoded', () => {
  const parser = createFrameParser();
  const frames = parser.push(Buffer.concat([
    msg('tick'),
    trailers('grpc-status: 14\r\nGrpc-Message: upstream%20gone: 50%25\r\nx-extra: a:b\r\n'),
  ]));
  assert.deepEqual(frames.map((f) => f.trailers), [false, true]);
  const fields = parseTrailers(frames[1].data);
  assert.equal(fields['x-extra'], 'a:b');
  assert.deepEqual(statusOf(fields), { code: 14, details: 'upstream gone: 50%' });
  assert.deepEqual(statusOf(parseTrailers(Buffer.from('grpc-status: 0\r\n'))), { code: 0, details: '' });
});

test('trailers-only response: status read from the response headers', () => {
  assert.deepEqual(statusOf({ 'grpc-status': '7', 'grpc-message': 'denied' }), { code: 7, details: 'denied' });
  assert.equal(statusOf({ 'content-type': 'application/grpc-web+proto' }), null);
  assert.equal(statusOf({ 'grpc-status': 'x' }).code, 2); // UNKNOWN
});

test('a compressed frame is rejected', () => {
  const frame = msg('zip');
  frame[0] = 0x01;
  assert.throws(() => createFrameParser().push(frame), /compressed/);
});
