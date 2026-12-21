/*
 * Copyright 2026 Daniil Romashov
 * SPDX-License-Identifier: Apache-2.0
 *
 * Drift checks for the Helm chart. helm lint / helm template run in CI; these
 * tests only need Node.
 */
'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const ROOT = path.join(__dirname, '..');
const CHART = path.join(ROOT, 'deploy', 'helm', 'grpc-streams-checker');

test('chart appVersion matches package.json version', () => {
  const chart = fs.readFileSync(path.join(CHART, 'Chart.yaml'), 'utf8');
  const appVersion = (chart.match(/^appVersion:\s*"?([^"\n]+)"?\s*$/m) || [])[1];
  const { version } = JSON.parse(fs.readFileSync(path.join(ROOT, 'package.json'), 'utf8'));
  assert.equal(appVersion, version);
});

test('chart README and Artifact Hub metadata name the app version', () => {
  const { version } = JSON.parse(fs.readFileSync(path.join(ROOT, 'package.json'), 'utf8'));
  const chart = fs.readFileSync(path.join(CHART, 'Chart.yaml'), 'utf8');
  const chartVersion = (chart.match(/^version:\s*(\S+)\s*$/m) || [])[1];
  const image = `ghcr.io/youngpabl0/grpc-streams-checker:${version}`;
  assert.match(chart, new RegExp(`^\\s+image: ${image.replace(/[.]/g, '\\.')}$`, 'm'));
  for (const ref of chart.matchAll(/blob\/(v[^/]+)\//g)) assert.equal(ref[1], `v${version}`);

  const readme = fs.readFileSync(path.join(CHART, 'README.md'), 'utf8');
  assert.ok(readme.includes(`application\nversion ${version} (\`appVersion\`)`), 'chart README names the app version');
  assert.ok(readme.includes(`\`${image}\``), 'chart README names the default image');
  assert.ok(readme.includes(`--version ${chartVersion} `), 'chart README installs the current chart version');
  for (const ref of readme.matchAll(/blob\/(v[^/]+)\//g)) assert.equal(ref[1], `v${version}`);

  const rootReadme = fs.readFileSync(path.join(ROOT, 'README.md'), 'utf8');
  assert.ok(rootReadme.includes(`grpc-streams-checker --version ${chartVersion} `), 'README installs the current chart version');
});

test('every grouping of the alert rules by stream starts with the labels prometheusRule.extraLabels follows', () => {
  // The chart adds extraLabels after "by (stream, method, addr, dc": a sum by
  // stream written otherwise would drop the custom labels.
  const rules = fs.readFileSync(path.join(CHART, 'files', 'grpc-streams-checker.rules.yml'), 'utf8');
  const groupings = [...rules.matchAll(/\bby \(([^)]*)\)/g)].map((m) => m[1]).filter((labels) => /\bstream\b/.test(labels));
  assert.ok(groupings.length > 0);
  for (const labels of groupings) assert.match(labels, /^stream, method, addr, dc(, |$)/, labels);
  const template = fs.readFileSync(path.join(CHART, 'templates', 'prometheusrule.yaml'), 'utf8');
  assert.ok(template.includes('replace "by (stream, method, addr, dc"'), 'the template replaces that prefix');
});
