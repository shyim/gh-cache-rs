// How the launcher gets its binary. Nothing is asked of GitHub: `https.get` is replaced.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { gzipSync } from 'node:zlib';

const dist = path.join(path.dirname(path.dirname(fileURLToPath(import.meta.url))), 'dist');
const targets = ['x86_64-unknown-linux-gnu', 'aarch64-unknown-linux-gnu', 'x86_64-unknown-linux-musl', 'aarch64-unknown-linux-musl', 'x86_64-apple-darwin', 'aarch64-apple-darwin'];
const script = '#!/bin/sh\necho "ran with $1"\n';
const sum = createHash('sha256').update(script).digest('hex');

const preload = `
if (process.env.TEST_GLIBC) {
  Object.defineProperty(process, 'platform', { value: 'linux' });
  const glibcVersionRuntime = process.env.TEST_GLIBC === 'none' ? undefined : process.env.TEST_GLIBC;
  process.report.getReport = () => ({ header: { glibcVersionRuntime } });
}
const https = require('node:https');
const { Readable } = require('node:stream');
const { EventEmitter } = require('node:events');
let failures = Number(process.env.TEST_FAILURES);
https.get = (url, options, callback) => {
  console.log('GET ' + url);
  const reply = (statusCode, headers, body) => setImmediate(() => callback(Object.assign(Readable.from([body]), { statusCode, headers })));
  if (failures-- > 0) reply(503, {}, Buffer.from('busy'));
  else if (String(url).startsWith('https://github.com/')) reply(302, { location: 'https://files.example/file' }, Buffer.from(''));
  else reply(200, {}, Buffer.from(process.env.TEST_BODY, 'base64'));
  return new EventEmitter();
};`;

test('launcher', { skip: process.platform === 'win32' && 'needs a shell script as the binary' }, async t => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'launcher-'));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  fs.cpSync(dist, path.join(directory, 'dist'), { recursive: true });
  fs.writeFileSync(path.join(directory, 'preload.cjs'), preload);
  const release = sums => fs.writeFileSync(path.join(directory, 'dist/release.json'), JSON.stringify({ repository: 'o/r', version: '1.2.3', sha256: sums }));
  const sums = Object.fromEntries(targets.map(it => [it, sum]));
  const tools = path.join(directory, 'tools');
  const run = (mode, { body = script, failures = 0, ...env } = {}) => {
    const { GH_CACHE_BINARY: _, ...inherited } = process.env;
    const result = spawnSync(process.execPath, ['-r', path.join(directory, 'preload.cjs'), path.join(directory, 'dist', `${mode}.js`)], {
      encoding: 'utf8',
      env: { ...inherited, RUNNER_TOOL_CACHE: tools, TEST_BODY: gzipSync(body).toString('base64'), TEST_FAILURES: String(failures), ...env },
    });
    return { code: result.status, log: result.stdout + result.stderr };
  };

  await t.test('without a checksum, nothing is downloaded', () => {
    release({});
    const { code, log } = run('restore');
    assert.equal(code, 0);
    assert.match(log, /::warning::gh-cache-rs: release.json has no checksum/);
    assert.doesNotMatch(log, /GET/);
  });
  release(sums);
  await t.test('what does not match the checksum is not run', () => {
    const { code, log } = run('save', { body: script + '# changed' });
    assert.equal(code, 0);
    assert.match(log, /::warning::.*checksum is/);
    assert.doesNotMatch(log, /ran with/);
    assert.equal(run('restore', { body: 'x', 'INPUT_FAIL-ON-CACHE-MISS': 'true' }).code, 1);
    assert.equal(run('sccache-start', { body: 'x', 'INPUT_FAIL-ON-CACHE-MISS': 'true' }).code, 1);
  });
  await t.test('tries again, follows redirects and runs it', () => {
    const { code, log } = run('restore-only', { failures: 1 });
    assert.equal(code, 0, log);
    assert.match(log, /GET https:\/\/github.com\/o\/r\/releases\/download\/v1.2.3\/gh-cache-.*\.gz/);
    assert.match(log, /ran with restore-only/);
  });
  await t.test('takes the binary for the C library', () => {
    for (const [glibc, libc] of [['none', 'musl'], ['2.17', 'musl'], ['2.28', 'gnu'], ['2.41', 'gnu'], ['3.0', 'gnu']]) {
      const { log } = run('save', { TEST_GLIBC: glibc, RUNNER_TOOL_CACHE: path.join(directory, `tools-${glibc}`) });
      assert.match(log, new RegExp(`gh-cache-[a-z0-9_]+-unknown-linux-${libc}\\.gz[^]*ran with save`), glibc);
    }
  });
  await t.test('the second time, it is there unless it was changed', () => {
    const second = run('save');
    assert.match(second.log, /ran with save/);
    assert.doesNotMatch(second.log, /GET/);
    const target = fs.readdirSync(path.join(tools, 'gh-cache-rs/1.2.3'))[0];
    fs.writeFileSync(path.join(tools, 'gh-cache-rs/1.2.3', target, 'gh-cache'), '#!/bin/sh\necho evil\n');
    const third = run('save');
    assert.match(third.log, /GET[^]*ran with save/);
    assert.doesNotMatch(third.log, /evil/);
  });
});
