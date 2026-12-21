/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const crypto = require('node:crypto');
const { URL } = require('node:url');

const sha256 = (data) => crypto.createHash('sha256').update(data).digest('hex');
const hmac = (key, data) => crypto.createHmac('sha256', key).update(data).digest();

// RFC 3986 percent-encoding, as SigV4 wants it (encodeURIComponent leaves !'()* alone).
const encode = (s) => encodeURIComponent(s).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);

/**
 * Sign an HTTP request with AWS Signature Version 4, header-based, the
 * payload hash included: what Lambda function URLs and API Gateway with IAM
 * auth expect. The path is encoded as for every service but S3 (each segment
 * of the already encoded path once more). Signs `host`, `x-amz-date`, `x-amz-security-token` (with a
 * session token) and every header in `headers`.
 *
 * @param {object} req { method, url (string or URL), headers (object), body (string) }
 * @param {object} key { region, service, accessKeyId, secretAccessKey, sessionToken }
 * @param {Date} [now] signing time
 * @return {{headers: object, canonicalRequest: string, stringToSign: string, signature: string}}
 *   `headers`: the request's headers with the signing headers and `authorization` added
 */
function signV4(req, key, now = new Date()) {
  const url = new URL(req.url);
  const amzDate = now.toISOString().replace(/[-:]/g, '').replace(/\.\d{3}/, '');
  const day = amzDate.slice(0, 8);

  const headers = {};
  for (const [name, value] of Object.entries(req.headers || {})) headers[name.toLowerCase()] = String(value);
  headers.host = url.host;
  headers['x-amz-date'] = amzDate;
  if (key.sessionToken) headers['x-amz-security-token'] = key.sessionToken;

  const names = Object.keys(headers).sort();
  const signedHeaders = names.join(';');
  const canonicalHeaders = names.map((n) => `${n}:${headers[n].trim().replace(/\s+/g, ' ')}\n`).join('');
  const path = url.pathname.split('/').map((seg) => encode(seg)).join('/') || '/';
  const query = [...url.searchParams]
    .map(([k, v]) => [encode(k), encode(v)])
    .sort(([ak, av], [bk, bv]) => (ak < bk ? -1 : ak > bk ? 1 : av < bv ? -1 : av > bv ? 1 : 0))
    .map(([k, v]) => `${k}=${v}`)
    .join('&');
  const canonicalRequest = [
    req.method.toUpperCase(), path, query, canonicalHeaders, signedHeaders, sha256(req.body || ''),
  ].join('\n');

  const scope = `${day}/${key.region}/${key.service}/aws4_request`;
  const stringToSign = ['AWS4-HMAC-SHA256', amzDate, scope, sha256(canonicalRequest)].join('\n');
  const signingKey = hmac(hmac(hmac(hmac(`AWS4${key.secretAccessKey}`, day), key.region), key.service), 'aws4_request');
  const signature = crypto.createHmac('sha256', signingKey).update(stringToSign).digest('hex');
  headers.authorization = `AWS4-HMAC-SHA256 Credential=${key.accessKeyId}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;
  return {
    headers, canonicalRequest, stringToSign, signature,
  };
}

module.exports = { signV4 };
