/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

/**
 * A server-streaming or unary call over grpc-web, the way a browser client makes it:
 * HTTP POST with `application/grpc-web+proto` framing, usually through a proxy
 * such as Envoy's grpc_web filter.
 *
 * Every frame has a 5-byte prefix: one flag byte and a 4-byte big-endian
 * length. Flag 0x80 marks the trailers frame, which carries grpc-status and
 * grpc-message as HTTP/1-style header lines. A trailers-only response puts
 * them in the response headers instead.
 *
 * The returned call emits the events the checker reads from a grpc-js call
 * ('data', 'error', 'status', 'end') and has cancel(), so the checker runs the
 * same assertions on both transports.
 */

const http = require('node:http');
const https = require('node:https');
const { EventEmitter } = require('node:events');
const { URL } = require('node:url');
const grpc = require('@grpc/grpc-js');

const TRAILERS_FLAG = 0x80;
const COMPRESSED_FLAG = 0x01;

// HTTP status of a response without grpc-status, as gRPC maps it
// (https://github.com/grpc/grpc/blob/master/doc/http-grpc-status-mapping.md).
const STATUS_FOR_HTTP = {
  400: grpc.status.INTERNAL,
  401: grpc.status.UNAUTHENTICATED,
  403: grpc.status.PERMISSION_DENIED,
  404: grpc.status.UNIMPLEMENTED,
  429: grpc.status.UNAVAILABLE,
  502: grpc.status.UNAVAILABLE,
  503: grpc.status.UNAVAILABLE,
  504: grpc.status.UNAVAILABLE,
};

/** Error shaped like a grpc-js call error: numeric `code`, "<code> <NAME>: <details>" message. */
function grpcError(code, details) {
  const err = new Error(`${code} ${grpc.status[code] || 'UNKNOWN'}: ${details}`);
  err.code = code;
  err.details = details;
  return err;
}

function encodeFrame(message, flag = 0) {
  const prefix = Buffer.alloc(5);
  prefix[0] = flag;
  prefix.writeUInt32BE(message.length, 1);
  return Buffer.concat([prefix, message]);
}

/**
 * Incremental frame parser: push() takes chunks as they arrive (a frame may be
 * split over chunks, a chunk may carry several frames) and returns the frames
 * completed so far as { trailers: boolean, data: Buffer }.
 */
function createFrameParser() {
  let pending = Buffer.alloc(0);
  return {
    push(chunk) {
      pending = pending.length ? Buffer.concat([pending, chunk]) : chunk;
      const frames = [];
      while (pending.length >= 5) {
        const length = pending.readUInt32BE(1);
        if (pending.length < 5 + length) break;
        const flag = pending[0];
        if (flag & COMPRESSED_FLAG) throw new Error('compressed grpc-web frame (no compression was offered)');
        frames.push({ trailers: Boolean(flag & TRAILERS_FLAG), data: pending.subarray(5, 5 + length) });
        pending = pending.subarray(5 + length);
      }
      return frames;
    },
    get pendingBytes() {
      return pending.length;
    },
  };
}

/** Header lines of a trailers frame ("grpc-status: 0\r\n...") as a lowercase-keyed object. */
function parseTrailers(data) {
  const fields = {};
  for (const line of data.toString('utf8').split('\r\n')) {
    const colon = line.indexOf(':');
    if (colon > 0) fields[line.slice(0, colon).trim().toLowerCase()] = line.slice(colon + 1).trim();
  }
  return fields;
}

/** { code, details } from trailers or response headers, or null when grpc-status is absent. */
function statusOf(fields) {
  const raw = fields['grpc-status'];
  if (raw === undefined) return null;
  const code = Number(raw);
  let details = fields['grpc-message'] || '';
  try { details = decodeURIComponent(details); } catch { /* keep it as sent */ }
  return Number.isInteger(code) ? { code, details } : { code: grpc.status.UNKNOWN, details: `bad grpc-status "${raw}"` };
}

/**
 * Start a server-streaming or unary call over grpc-web (a unary response is
 * one frame before the trailers).
 *
 * @param {string} target host:port of the grpc-web endpoint
 * @param {boolean} useTls https when true, http otherwise
 * @param {object} method grpc-js method definition (path, requestSerialize, responseDeserialize)
 * @param {object} request request message
 * @param {grpc.Metadata} metadata sent as HTTP headers
 * @param {number} deadlineMs sent as grpc-timeout
 * @return {EventEmitter} call with cancel()
 */
function serverStreamCall(target, useTls, method, request, metadata, deadlineMs) {
  const headers = {
    'content-type': 'application/grpc-web+proto',
    accept: 'application/grpc-web+proto',
    'x-grpc-web': '1',
    'grpc-timeout': `${Math.ceil(deadlineMs / 1000)}S`,
  };
  for (const [key, value] of Object.entries(metadata.getMap())) {
    headers[key] = typeof value === 'string' ? value : Buffer.from(value).toString('base64');
  }

  const call = new EventEmitter();
  const url = new URL(method.path, `${useTls ? 'https' : 'http'}://${target}`);
  const req = (useTls ? https : http).request(url, { method: 'POST', headers });
  let done = false;

  const close = (err) => {
    if (done) return;
    done = true;
    req.destroy();
    if (err) {
      call.emit('error', err);
    } else {
      call.emit('status', { code: grpc.status.OK });
      call.emit('end');
    }
  };
  const closeWith = (status) => close(status.code === grpc.status.OK ? null : grpcError(status.code, status.details));

  req.on('error', (err) => close(grpcError(grpc.status.UNAVAILABLE, err.message)));
  req.on('response', (res) => {
    res.on('error', (err) => close(grpcError(grpc.status.UNAVAILABLE, err.message)));
    const headerStatus = statusOf(res.headers);
    if (headerStatus) return closeWith(headerStatus); // trailers-only response
    if (res.statusCode !== 200) {
      const code = STATUS_FOR_HTTP[res.statusCode] || grpc.status.UNKNOWN;
      return close(grpcError(code, `HTTP ${res.statusCode} ${res.statusMessage || ''}`.trim()));
    }
    const parser = createFrameParser();
    res.on('data', (chunk) => {
      if (done) return;
      let frames;
      try {
        frames = parser.push(chunk);
      } catch (err) {
        return close(grpcError(grpc.status.INTERNAL, err.message));
      }
      for (const frame of frames) {
        if (done) return; // a frame decided the check and cancelled the call
        if (frame.trailers) {
          const status = statusOf(parseTrailers(frame.data));
          return closeWith(status || { code: grpc.status.INTERNAL, details: 'trailers frame without grpc-status' });
        }
        let message;
        try {
          message = method.responseDeserialize(frame.data);
        } catch (err) {
          return close(grpcError(grpc.status.INTERNAL, `cannot decode response frame: ${err.message}`));
        }
        call.emit('data', message);
      }
    });
    res.on('end', () => close(grpcError(
      grpc.status.INTERNAL,
      parser.pendingBytes ? 'grpc-web response ended inside a frame' : 'grpc-web response ended without trailers',
    )));
  });
  req.end(encodeFrame(method.requestSerialize(request)));

  call.cancel = () => {
    done = true;
    req.destroy();
  };
  return call;
}

module.exports = { serverStreamCall, createFrameParser, parseTrailers, statusOf, encodeFrame };
