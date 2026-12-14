/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 */
'use strict';

const js = require('@eslint/js');

module.exports = [
  js.configs.recommended,
  {
    languageOptions: {
      ecmaVersion: 2022,
      sourceType: 'commonjs',
      globals: Object.fromEntries([
        'AbortSignal', 'Buffer', 'Headers', '__dirname', 'console', 'fetch', 'process',
        'setInterval', 'clearInterval', 'setTimeout', 'clearTimeout',
      ].map((name) => [name, 'readonly'])),
    },
    rules: {
      'no-unused-vars': ['warn', { argsIgnorePattern: '^_' }],
    },
  },
];
