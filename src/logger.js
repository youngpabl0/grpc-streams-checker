/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const pino = require('pino');

// JSON lines only. For readable logs locally: node src/index.js | npx pino-pretty
module.exports = pino({ level: process.env.LOG_LEVEL || 'info' });
