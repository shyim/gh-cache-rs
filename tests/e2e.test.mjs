// Runs the action as the runner does, against tests/server.mjs.
//
// GH_CACHE_BINARY    the binary, by default that of `cargo build --release`
// ACTIONS_CACHE_DIR  a checkout of actions/cache. With it, each has to restore what the other has saved.
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { startServer } from './server.mjs';

const root = path.dirname(path.dirname(fileURLToPath(import.meta.url)));
const isWindows = process.platform === 'win32';
const binary = process.env.GH_CACHE_BINARY ?? path.join(root, 'target/release', isWindows ? 'gh-cache.exe' : 'gh-cache');
const official = process.env.ACTIONS_CACHE_DIR;

async function setUp(t) {
  const server = await startServer();
  const directory = fs.mkdtempSync(path.join(fs.realpathSync(os.tmpdir()), 'gh-cache-'));
  t.after(() => {
    server.close();
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const workspace = path.join(directory, 'home/work/repo');
  const home = path.join(directory, 'home');
  fs.mkdirSync(workspace, { recursive: true });
  fs.mkdirSync(path.join(directory, 'temp'));

  async function run(script, inputs, { env = {}, by = root, state = {} } = {}) {
    const files = Object.fromEntries(['OUTPUT', 'STATE', 'ENV'].map(it => [it, path.join(directory, it)]));
    for (const file of Object.values(files)) fs.writeFileSync(file, '');
    const child = spawn(process.execPath, [path.join(by, 'dist', script)], {
      cwd: workspace,
      env: {
        ...process.env,
        HOME: home,
        USERPROFILE: home,
        GH_CACHE_BINARY: binary,
        GH_CACHE_RETRY_MS: '5',
        GITHUB_WORKSPACE: workspace,
        GITHUB_REF: 'refs/heads/main',
        GITHUB_SERVER_URL: 'https://github.com',
        GITHUB_OUTPUT: files.OUTPUT,
        GITHUB_STATE: files.STATE,
        GITHUB_ENV: files.ENV,
        RUNNER_TEMP: path.join(directory, 'temp'),
        ACTIONS_RESULTS_URL: `${server.url}/`,
        ACTIONS_RUNTIME_TOKEN: 'token',
        ACTIONS_CACHE_SERVICE_V2: 'true',
        ...Object.fromEntries(Object.entries(inputs).map(([key, value]) => [`INPUT_${key.toUpperCase()}`, value])),
        ...Object.fromEntries(Object.entries(state).map(([key, value]) => [`STATE_${key}`, value])),
        ...env,
      },
    });
    let log = '';
    child.stdout.on('data', it => (log += it));
    child.stderr.on('data', it => (log += it));
    const timer = setTimeout(() => child.kill('SIGKILL'), 60_000);
    const code = await new Promise(resolve => child.on('close', resolve));
    clearTimeout(timer);
    const parse = file => Object.fromEntries([...fs.readFileSync(file, 'utf8').matchAll(/^(.*)<<(.*)\r?\n([^]*?)\r?\n\2$/gm)].map(it => [it[1], it[3]]));
    return { code, log, outputs: parse(files.OUTPUT), state: parse(files.STATE), env: parse(files.ENV) };
  }
  return { server, directory, workspace, home, run };
}

/** All there is to know about what is in a directory. */
function snapshot(directory) {
  const all = {};
  const inodes = new Map();
  const visit = (file, name) => {
    const stat = fs.lstatSync(file, { bigint: true });
    const entry = { mtime: stat.mtimeNs / 100n };
    if (!isWindows) entry.mode = (stat.mode & 0o7777n).toString(8);
    if (stat.isSymbolicLink()) {
      if (!isWindows) entry.link = fs.readlinkSync(file);
      delete entry.mode;
      delete entry.mtime;
    } else if (stat.isDirectory()) {
      for (const child of fs.readdirSync(file).sort()) visit(path.join(file, child), `${name}/${child}`);
    } else {
      entry.hash = createHash('sha256').update(fs.readFileSync(file)).digest('hex');
      if (!isWindows && stat.nlink > 1n) {
        entry.sameAs = inodes.get(stat.ino) ?? name;
        inodes.set(stat.ino, entry.sameAs);
      }
    }
    // bsdtar decomposes names on macOS.
    all[name.normalize()] = entry;
  };
  visit(directory, '.');
  return all;
}

function fill(workspace, home, { big = 40 } = {}) {
  const at = (...names) => path.join(workspace, 'node_modules', ...names);
  const write = (file, content, options) => {
    fs.mkdirSync(path.dirname(file), { recursive: true });
    fs.writeFileSync(file, content, options);
  };
  for (let i = 0; i < 1500; i++) write(at(`package-${i % 50}`, 'lib', `${i}.js`), `module.exports = ${i};\n`.repeat(i % 90));
  write(at('empty'), '');
  fs.mkdirSync(at('empty-directory'));
  write(at('grüße', '日本.txt'), 'unicode');
  write(at('long', ...Array(6).fill('a-rather-long-directory-name-that-goes-on'), 'file.txt'), 'long');
  write(at('exactly-1m'), randomBytes(1 << 20));
  write(at('exactly-4m'), randomBytes(4 << 20));
  write(at('four-and-a-bit'), randomBytes((4 << 20) + 1));
  write(at('big.bin'), randomBytes(big << 20));
  write(at('zeros.bin'), Buffer.alloc(9_000_001));
  if (!isWindows) {
    write(at('.bin', 'tool'), '#!/bin/sh\n', { mode: 0o755 });
    write(at('read-only', 'file'), 'x', { mode: 0o444 });
    fs.symlinkSync('../package-1/lib/1.js', at('.bin', 'link'));
    fs.symlinkSync('nowhere', at('broken'));
    fs.symlinkSync('package-1', at('directory-link'));
    fs.linkSync(at('big.bin'), at('hard-link'));
    fs.linkSync(at('exactly-1m'), at('package-1', 'hard-link'));
    fs.chmodSync(at('read-only'), 0o555);
  }
  fs.utimesSync(at('package-2'), 1_600_000_000, 1_600_000_000.25);
  write(path.join(home, '.npm', 'cache', 'index'), 'home');
}

function clear(...directories) {
  for (const directory of directories) {
    if (!isWindows && fs.existsSync(path.join(directory, 'read-only'))) fs.chmodSync(path.join(directory, 'read-only'), 0o755);
    fs.rmSync(directory, { recursive: true, force: true });
  }
}

const inputs = { path: 'node_modules\n~/.npm', key: 'deps-1' };

test('saves in the post step and restores', async t => {
  const { server, workspace, home, run } = await setUp(t);
  fill(workspace, home);
  const [modules, npm] = [path.join(workspace, 'node_modules'), path.join(home, '.npm')];
  const before = [snapshot(modules), snapshot(npm)];

  const miss = await run('restore.js', inputs);
  assert.equal(miss.code, 0, miss.log);
  assert.match(miss.log, /Cache not found for input keys: deps-1/);
  assert.deepEqual(miss.outputs, {});
  assert.deepEqual(miss.state, { CACHE_KEY: 'deps-1' });

  const saved = await run('save.js', inputs, { state: miss.state });
  assert.match(saved.log, /Cache saved with key: deps-1/);
  assert.match(saved.log, /::add-mask::s\+ecret/);
  assert.ok(server.requests.some(it => it.query.get('comp') === 'blocklist'));
  clear(modules, npm);

  const hit = await run('restore.js', inputs);
  assert.match(hit.log, /Cache restored from key: deps-1/);
  assert.deepEqual(hit.outputs, { 'cache-hit': 'true' });
  assert.deepEqual(hit.state, { CACHE_KEY: 'deps-1', CACHE_RESULT: 'deps-1' });
  assert.deepEqual([snapshot(modules), snapshot(npm)], before);

  const again = await run('save.js', inputs, { state: hit.state });
  assert.match(again.log, /Cache hit occurred on the primary key deps-1, not saving cache/);
  clear(modules);
});

test('restores over what is there', async t => {
  const { workspace, home, run } = await setUp(t);
  fill(workspace, home, { big: 2 });
  const modules = path.join(workspace, 'node_modules');
  const before = snapshot(modules);
  await run('save-only.js', inputs);
  if (!isWindows) {
    fs.rmSync(path.join(modules, 'broken'));
    fs.writeFileSync(path.join(modules, 'broken'), 'a file');
    fs.rmSync(path.join(modules, 'empty'));
    fs.symlinkSync('zeros.bin', path.join(modules, 'empty'));
    fs.rmSync(path.join(modules, 'empty-directory'), { recursive: true });
    fs.writeFileSync(path.join(modules, 'empty-directory'), 'a file');
  }
  fs.writeFileSync(path.join(modules, 'package-3/lib/3.js'), 'changed, and longer than it was before');
  const hit = await run('restore-only.js', inputs);
  assert.match(hit.log, /Cache restored successfully/);
  assert.deepEqual(snapshot(modules), before);
  clear(modules);
});

test('restore keys, lookups and misses', async t => {
  const { server, workspace, run } = await setUp(t);
  fs.writeFileSync(path.join(workspace, 'file'), 'content');
  const inputs = { path: 'file', key: 'a-1' };
  assert.match((await run('save-only.js', inputs)).log, /Cache saved/);
  // One block needs no list.
  assert.ok(!server.requests.some(it => it.query.get('comp')));
  assert.match((await run('save-only.js', inputs)).log, /Unable to reserve cache with key a-1, another job/);
  fs.rmSync(path.join(workspace, 'file'));

  const stale = await run('restore-only.js', { ...inputs, key: 'a-2', 'restore-keys': 'b-\na-', 'lookup-only': 'true' });
  assert.deepEqual(stale.outputs, { 'cache-primary-key': 'a-2', 'cache-matched-key': 'a-1', 'cache-hit': 'false' });
  assert.ok(!fs.existsSync(path.join(workspace, 'file')));
  await run('restore-only.js', { ...inputs, key: 'A-2', 'restore-keys': 'a-' });
  assert.equal(fs.readFileSync(path.join(workspace, 'file'), 'utf8'), 'content');

  const miss = await run('restore.js', { ...inputs, key: 'c', 'fail-on-cache-miss': 'true' });
  assert.equal(miss.code, 1);
  assert.match(miss.log, /::error::Failed to restore cache entry/);
  const otherPath = await run('restore.js', { ...inputs, path: 'other' });
  assert.match(otherPath.log, /Cache not found/);
});

test('bad input', async t => {
  const { run } = await setUp(t);
  const comma = await run('restore.js', { path: 'x', key: 'a,b' });
  assert.equal(comma.code, 1);
  assert.match(comma.log, /cannot contain commas/);
  assert.match((await run('restore.js', { path: '', key: 'a' })).log, /Input required and not supplied: path/);
  const nothing = await run('save-only.js', { path: 'missing', key: 'a' });
  assert.equal(nothing.code, 0);
  assert.match(nothing.log, /::warning::Failed to save: Path Validation Error/);
  const noService = await run('restore.js', { path: 'x', key: 'a' }, { env: { ACTIONS_CACHE_SERVICE_V2: '' } });
  assert.equal(noService.code, 0);
  assert.deepEqual(noService.outputs, { 'cache-hit': 'false' });
  const readOnly = await run('save-only.js', { path: '.', key: 'a' }, { env: { ACTIONS_CACHE_MODE: 'read' } });
  assert.match(readOnly.log, /does not permit writes/);
});

test('copes with a network that fails now and then', async t => {
  const { server, workspace, home, run } = await setUp(t);
  fill(workspace, home);
  const modules = path.join(workspace, 'node_modules');
  const before = snapshot(modules);
  // Each piece has all of these problems, one after the other.
  const seen = new Map();
  server.hooks.intercept = (request, response) => {
    // By its end, as a range that goes on after a failure starts later.
    const key = `${request.method} ${request.url} ${request.headers.range?.split('-')[1]}`;
    const count = (seen.get(key) ?? 0) + 1;
    seen.set(key, count);
    if (count === 1) return response.writeHead(503).end('busy'), true;
    if (count === 2) return request.socket.destroy(), true;
    if (count === 3 && request.method === 'GET') {
      const writeHead = response.writeHead.bind(response);
      response.writeHead = (status, headers) => {
        writeHead(status, headers);
        return { end: content => response.write(content.subarray(0, content.length / 2), () => request.socket.destroy()) };
      };
    }
    return false;
  };
  assert.match((await run('save-only.js', inputs)).log, /Cache saved with key/);
  clear(modules);

  const hit = await run('restore-only.js', inputs);
  assert.match(hit.log, /Cache restored successfully/);
  const ranges = [...seen].filter(([key]) => key.startsWith('GET'));
  assert.ok(ranges.length > 5 && ranges.every(([, count]) => count === 4));
  assert.deepEqual(snapshot(modules), before);
  clear(modules);
});

test('a broken archive is a miss', async t => {
  const { server, workspace, run } = await setUp(t);
  const file = path.join(workspace, 'file');
  fs.writeFileSync(file, randomBytes(30 << 20));
  const inputs = { path: 'file', key: 'a' };
  await run('save-only.js', inputs);
  fs.rmSync(file);
  const [[name, blob]] = server.blobs;
  for (const broken of [blob.subarray(0, blob.length - 5_000_000), randomBytes(10_000_000)]) {
    server.blobs.set(name, broken);
    const miss = await run('restore.js', inputs);
    assert.equal(miss.code, 0);
    assert.match(miss.log, /::warning::Failed to restore: /);
    assert.deepEqual(miss.outputs, {});
    // Half a file would look like a whole one.
    assert.ok(!fs.existsSync(file));
  }
  server.blobs.delete(name);
  assert.match((await run('restore.js', inputs)).log, /::warning::Failed to restore: Download: 404/);
});

test('broken frames are a miss', async t => {
  const { server, workspace, run } = await setUp(t);
  const file = path.join(workspace, 'file');
  const content = randomBytes(30 << 20);
  fs.writeFileSync(file, content);
  const inputs = { path: 'file', key: 'a' };
  await run('save-only.js', inputs);
  const [[name, blob]] = server.blobs;

  const frames = [];
  for (let at = 0; at < blob.length; ) {
    assert.equal(blob.toString('latin1', at + 8, at + 11), 'ghc');
    const end = at + 16 + blob.readUInt32LE(at + 12);
    frames.push(blob.subarray(at, end));
    at = end;
  }
  assert.equal(frames.length, 4);
  const changed = (index, change) => {
    const copy = Buffer.from(frames[index]);
    change(copy);
    return Buffer.concat(frames.with(index, copy));
  };
  const broken = {
    'cut between two frames': Buffer.concat(frames.slice(0, 3)),
    'cut in a marker': Buffer.concat([...frames.slice(0, 3), frames[3].subarray(0, 9)]),
    'cut in a frame': blob.subarray(0, blob.length - 100),
    'a frame is missing': Buffer.concat(frames.toSpliced(1, 1)),
    'no zstd in a frame': changed(1, it => it.fill(0x55, 16)),
    'not the length of the frame': changed(2, it => it.writeUInt32LE(it.length - 16 - 50, 12)),
    'an endless frame': changed(0, it => it.writeUInt32LE(0xffffffff, 12)),
    'an unknown marker': changed(2, it => it.write('?', 11)),
  };
  for (const [what, bytes] of Object.entries(broken)) {
    fs.rmSync(file, { force: true });
    server.blobs.set(name, bytes);
    const miss = await run('restore.js', inputs, { env: { GH_CACHE_RETRY_MS: '1' } });
    assert.equal(miss.code, 0, what);
    assert.match(miss.log, /::warning::Failed to restore: /, what);
    assert.deepEqual(miss.outputs, {}, what);
    if (fs.existsSync(file)) assert.ok(content.equals(fs.readFileSync(file)), `${what}: half a file`);
  }
  // Everything is there, so what comes after it does not matter.
  for (const whole of [blob, Buffer.concat([blob, frames[0]]), Buffer.concat([blob, Buffer.from('x')])]) {
    fs.rmSync(file, { force: true });
    server.blobs.set(name, whole);
    assert.equal((await run('restore.js', inputs)).outputs['cache-hit'], 'true');
    assert.ok(content.equals(fs.readFileSync(file)));
  }
});

test('servers without ranges', async t => {
  const { server, workspace, run } = await setUp(t);
  const file = path.join(workspace, 'file');
  const content = randomBytes(20 << 20);
  fs.writeFileSync(file, content);
  await run('save-only.js', { path: 'file', key: 'a' });
  fs.rmSync(file);
  server.hooks.intercept = request => void delete request.headers.range;
  assert.match((await run('restore.js', { path: 'file', key: 'a' })).log, /Cache restored successfully/);
  assert.ok(fs.readFileSync(file).equals(content));
});

const hasZstd = () => {
  try {
    return !!execFileSync('zstd', ['--version']);
  } catch {
    return false;
  }
};

for (const [saver, restorer] of [['official', 'ours'], ['ours', 'official']]) {
  const skip = !official ? 'ACTIONS_CACHE_DIR is not set' : !hasZstd() && 'zstd is not installed';
  test(`${restorer} restores what ${saver} has saved`, { skip }, async t => {
    const { server, workspace, home, run } = await setUp(t);
    fill(workspace, home);
    const [modules, npm] = [path.join(workspace, 'node_modules'), path.join(home, '.npm')];
    const before = [snapshot(modules), snapshot(npm)];
    const by = { official, ours: root };
    const script = (who, name) => (who === 'official' ? `${name}/index.js` : `${name}.js`);
    const saved = await run(script(saver, 'save-only'), inputs, { by: by[saver] });
    assert.match(saved.log, /Cache saved with key: deps-1/, saved.log);
    clear(modules, npm);
    const hit = await run(script(restorer, 'restore-only'), inputs, { by: by[restorer] });
    assert.match(hit.log, /Cache restored from key: deps-1/, hit.log);
    assert.equal(server.entries.length, 1);
    assert.deepEqual([snapshot(modules), snapshot(npm)], before);
    clear(modules);
  });
}

function davRequest(baseUrl, method, reqPath, { headers = {}, body = null } = {}) {
  return new Promise((resolve, reject) => {
    const target = new URL(reqPath, baseUrl);
    const req = http.request(target, { method, headers }, res => {
      const chunks = [];
      res.on('data', chunk => chunks.push(chunk));
      res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) }));
      res.on('error', reject);
    });
    req.on('error', reject);
    if (body !== null) req.end(body);
    else req.end();
  });
}

test('sccache WebDAV server bundles many small objects into one cache archive', async t => {
  const { server, run } = await setUp(t);
  const start1 = await run('sccache-start.js', {}, { env: { GITHUB_JOB: 'build', GITHUB_RUN_ID: '101' } });
  assert.equal(start1.code, 0, start1.log);
  assert.ok(start1.outputs.url, start1.log);
  assert.ok(start1.outputs.port, start1.log);
  assert.equal(start1.env.SCCACHE_WEBDAV_ENDPOINT, start1.outputs.url);
  assert.equal(start1.env.SCCACHE_WEBDAV_DISABLE_CREATE_DIR, 'true');

  const base = start1.outputs.url;
  const sessionDir1 = start1.state.SCCACHE_DIR;
  assert.ok(fs.existsSync(sessionDir1));

  // WebDAV protocol checks: OPTIONS, MKCOL, PROPFIND, PUT, HEAD, GET, Range, DELETE, unauthorized shutdown.
  const opts = await davRequest(base, 'OPTIONS', '/');
  assert.equal(opts.status, 200);
  assert.equal(opts.headers.dav, '1');

  assert.equal((await davRequest(base, 'MKCOL', '/a/b/')).status, 201);
  assert.equal((await davRequest(base, 'GET', '/a/b/missing')).status, 404);
  assert.equal((await davRequest(base, 'PROPFIND', '/a/b/missing', { headers: { Depth: '0' } })).status, 404);
  assert.equal((await davRequest(base, 'POST', '/_gh_cache/shutdown')).status, 403);

  // Write 500 small objects and one multi-MB object.
  const expected = new Map();
  for (let i = 0; i < 500; i++) {
    const key = `/${(i % 16).toString(16)}/${((i >> 4) % 16).toString(16)}/obj-${i}`;
    const payload = Buffer.from(`compiled-object-${i}-` + 'x'.repeat(i % 128));
    expected.set(key, payload);
    const put = await davRequest(base, 'PUT', key, { body: payload });
    assert.equal(put.status, 201);
  }
  const big = randomBytes(5 << 20);
  expected.set('/ff/00/big.rlib', big);
  assert.equal((await davRequest(base, 'PUT', '/ff/00/big.rlib', { body: big })).status, 201);

  // Temp entry that we delete before stop.
  assert.equal((await davRequest(base, 'PUT', '/tmp/delete-me', { body: Buffer.from('bye') })).status, 201);
  assert.equal((await davRequest(base, 'DELETE', '/tmp/delete-me')).status, 204);
  assert.equal((await davRequest(base, 'GET', '/tmp/delete-me')).status, 404);

  // Check HEAD, Range GET, and PROPFIND.
  const sampleKey = '/0/0/obj-0';
  const head = await davRequest(base, 'HEAD', sampleKey);
  assert.equal(head.status, 200);
  assert.equal(Number(head.headers['content-length']), expected.get(sampleKey).length);

  const partial = await davRequest(base, 'GET', sampleKey, { headers: { Range: 'bytes=0-7' } });
  assert.equal(partial.status, 206);
  assert.ok(partial.body.equals(expected.get(sampleKey).subarray(0, 8)));

  const propDir = await davRequest(base, 'PROPFIND', '/0/0/', { headers: { Depth: '1' } });
  assert.equal(propDir.status, 207);
  assert.match(propDir.body.toString('utf8'), /<D:collection\/>/);
  assert.match(propDir.body.toString('utf8'), /\/0\/0\/obj-0/);

  // Stop saves everything into a SINGLE GitHub Cache archive and removes the temp directory.
  const stop1 = await run('sccache-stop.js', {}, { state: start1.state });
  assert.equal(stop1.code, 0, stop1.log);
  assert.match(stop1.log, /Cache saved with key:/);
  assert.match(stop1.log, /sccache WebDAV stats:/);
  assert.equal(server.entries.length, 1);
  assert.ok(!fs.existsSync(sessionDir1));
  await assert.rejects(() => davRequest(base, 'GET', '/_gh_cache/health'));

  // Second run restores all 501 objects from the single archive.
  const start2 = await run('sccache-start.js', {}, { env: { GITHUB_JOB: 'build', GITHUB_RUN_ID: '102' } });
  assert.equal(start2.code, 0, start2.log);
  assert.match(start2.log, /Cache restored from key:.*501 objects/);
  assert.equal(start2.outputs['cache-hit'], 'false'); // prefix restore-key hit with fresh unique save key

  for (const key of ['/0/0/obj-0', '/f/1/obj-31', '/ff/00/big.rlib']) {
    const res = await davRequest(start2.outputs.url, 'GET', key);
    assert.equal(res.status, 200, key);
    assert.ok(res.body.equals(expected.get(key)), key);
  }
  assert.equal((await davRequest(start2.outputs.url, 'GET', '/tmp/delete-me')).status, 404);

  // sccache writes the same small file each time it starts. That is nothing new.
  assert.equal((await davRequest(start2.outputs.url, 'PUT', '/0/0/obj-0', { body: expected.get('/0/0/obj-0') })).status, 201);

  // Stop with no new writes skips saving a duplicate cache.
  const stop2 = await run('sccache-stop.js', {}, { state: start2.state });
  assert.equal(stop2.code, 0, stop2.log);
  assert.match(stop2.log, /No new cache entries were written, skipping save/);
  assert.equal(server.entries.length, 1);
});

test('sccache WebDAV respects max-size eviction, read-only, and fail-on-cache-miss', async t => {
  const { server, run } = await setUp(t);

  // fail-on-cache-miss fails before starting any daemon.
  const missFail = await run('sccache-start.js', { 'fail-on-cache-miss': 'true' });
  assert.equal(missFail.code, 1);
  assert.match(missFail.log, /::error::Failed to restore cache entry/);
  assert.deepEqual(missFail.state, {});

  // max-size evicts oldest objects on save.
  const start1 = await run('sccache-start.js', { 'key-prefix': 'evict', 'max-size': '1000' });
  assert.equal(start1.code, 0, start1.log);
  await davRequest(start1.outputs.url, 'PUT', '/k/1', { body: Buffer.alloc(400, 1) });
  await davRequest(start1.outputs.url, 'PUT', '/k/2', { body: Buffer.alloc(400, 2) });
  await davRequest(start1.outputs.url, 'PUT', '/k/3', { body: Buffer.alloc(400, 3) });
  const stop1 = await run('sccache-stop.js', {}, { state: start1.state });
  assert.equal(stop1.code, 0, stop1.log);
  assert.match(stop1.log, /Evicted 1 oldest cache entries/);
  assert.equal(server.entries.length, 1);

  // read-only mode exports SCCACHE_WEBDAV_RW_MODE=READ_ONLY, rejects PUT, and does not save.
  const startRo = await run('sccache-start.js', { 'key-prefix': 'evict', 'read-only': 'true' });
  assert.equal(startRo.code, 0, startRo.log);
  assert.equal(startRo.env.SCCACHE_WEBDAV_RW_MODE, 'READ_ONLY');
  assert.match(startRo.log, /2 objects/);
  assert.equal((await davRequest(startRo.outputs.url, 'PUT', '/k/4', { body: Buffer.from('nope') })).status, 403);
  const stopRo = await run('sccache-stop.js', {}, { state: startRo.state });
  assert.equal(stopRo.code, 0, stopRo.log);
  assert.equal(server.entries.length, 1);

  // Without cache service v2, server still starts ephemerally so builds do not fail.
  const ephemeral = await run('sccache-start.js', {}, { env: { ACTIONS_CACHE_SERVICE_V2: '' } });
  assert.equal(ephemeral.code, 0, ephemeral.log);
  assert.equal(ephemeral.outputs['cache-hit'], 'false');
  assert.equal((await davRequest(ephemeral.outputs.url, 'PUT', '/ephemeral', { body: Buffer.from('ok') })).status, 201);
  assert.equal((await davRequest(ephemeral.outputs.url, 'GET', '/ephemeral')).body.toString('utf8'), 'ok');
  const stopEph = await run('sccache-stop.js', {}, { state: ephemeral.state, env: { ACTIONS_CACHE_SERVICE_V2: '' } });
  assert.equal(stopEph.code, 0, stopEph.log);
  assert.equal(server.entries.length, 1);

  // Corrupted archive is treated as a miss and still starts an empty working WebDAV server.
  const [[blobName]] = server.blobs;
  server.blobs.set(blobName, randomBytes(1024));
  const broken = await run('sccache-start.js', { 'key-prefix': 'evict' });
  assert.equal(broken.code, 0, broken.log);
  assert.match(broken.log, /::warning::Failed to restore:/);
  assert.equal((await davRequest(broken.outputs.url, 'GET', '/k/1')).status, 404);
  const stopBroken = await run('sccache-stop.js', {}, { state: broken.state });
  assert.equal(stopBroken.code, 0, stopBroken.log);
});

