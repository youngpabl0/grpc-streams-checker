/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * The configs shipped in the repo must load as they are. The README quick start
 * copies streams.example.json and runs --once against examples/demo-server.js;
 * these tests run that same path so a broken example cannot ship again.
 */
'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { loadConfig } = require('../src/config');

const ROOT = path.join(__dirname, '..');
const EXAMPLE = path.join(ROOT, 'streams.example.json');
const COMPOSE_DEMO = path.join(ROOT, 'deploy', 'docker-compose', 'streams.demo.json');

// Relative paths in the configs (proto files, include dirs) resolve from the
// working directory, which is the repo root in the quick start and in the image.
process.chdir(ROOT);

test('streams.example.json loads and validates', () => {
  const cfg = loadConfig(EXAMPLE, {});
  assert.ok(cfg.streams.length > 0);
  for (const s of cfg.streams) assert.ok(s.proto, `stream "${s.name}" has a proto`);
});

test('deploy/docker-compose/streams.demo.json loads and validates', () => {
  const cfg = loadConfig(COMPOSE_DEMO, {});
  assert.ok(cfg.streams.length > 0);
});

function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address();
      srv.close(() => resolve(port));
    });
  });
}

function startDemoServer(port) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['examples/demo-server.js', `--port=${port}`], {
      cwd: ROOT, stdio: ['ignore', 'pipe', 'pipe'],
    });
    let out = '';
    const timer = setTimeout(() => {
      child.kill();
      reject(new Error(`demo server did not start: ${out}`));
    }, 10000);
    child.stdout.on('data', (chunk) => {
      out += chunk;
      if (out.includes('demo PriceService on')) {
        clearTimeout(timer);
        resolve(child);
      }
    });
    child.on('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`demo server exited with ${code}: ${out}`));
    });
  });
}

test('README quick start: --once with streams.example.json exits 0 against the demo server', async () => {
  const port = await freePort();
  const demo = await startDemoServer(port);
  try {
    const { code, output } = await new Promise((resolve) => {
      const child = spawn(process.execPath, ['src/index.js', '--once'], {
        cwd: ROOT,
        env: { ...process.env, CONFIG: EXAMPLE, ADDR: `localhost:${port}` },
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      let output = '';
      child.stdout.on('data', (c) => { output += c; });
      child.stderr.on('data', (c) => { output += c; });
      child.on('exit', (exitCode) => resolve({ code: exitCode, output }));
    });
    assert.equal(code, 0, `checker exited with ${code}:\n${output}`);
  } finally {
    demo.kill();
  }
});
