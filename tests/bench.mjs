// Compares with actions/cache, against a server on this machine.
// usage: ACTIONS_CACHE_DIR=... node tests/bench.mjs <directory> [runs]
import { spawnSync, spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { startServer } from './server.mjs';

const root = path.dirname(path.dirname(fileURLToPath(import.meta.url)));
const [source, runs = '5'] = process.argv.slice(2);
const directory = fs.mkdtempSync(path.join(process.env.BENCH_DIR ?? os.tmpdir(), 'bench-'));
const server = await startServer();
const workspace = path.join(directory, 'workspace');
fs.mkdirSync(workspace);
spawnSync('cp', ['-a', source, path.join(workspace, 'data')], { stdio: 'inherit' });

const step = async (by, script, key) => {
  for (const it of ['out', 'state']) fs.writeFileSync(path.join(directory, it), '');
  const start = performance.now();
  const child = spawn(process.execPath, [path.join(by, 'dist', script)], {
    cwd: workspace,
    env: {
      GH_CACHE_BINARY: path.join(root, 'target/release/gh-cache'), ...process.env,
      GITHUB_WORKSPACE: workspace, GITHUB_REF: 'refs/heads/main', GITHUB_SERVER_URL: 'https://github.com',
      GITHUB_OUTPUT: path.join(directory, 'out'), GITHUB_STATE: path.join(directory, 'state'), RUNNER_TEMP: directory,
      ACTIONS_RESULTS_URL: `${server.url}/`, ACTIONS_RUNTIME_TOKEN: 'token', ACTIONS_CACHE_SERVICE_V2: 'true',
      INPUT_PATH: 'data', INPUT_KEY: key,
    },
  });
  let log = '';
  child.stdout.on('data', it => (log += it));
  await new Promise(resolve => child.on('close', resolve));
  if (!/Cache (saved with|restored from) key/.test(log)) throw new Error(log);
  return performance.now() - start;
};
const median = all => `${Math.round(all.sort((a, b) => a - b)[all.length >> 1])} ms`;
const tools = { 'gh-cache-rs': [root, '.js'], 'actions/cache': [process.env.ACTIONS_CACHE_DIR, '/index.js'] };
const times = Object.fromEntries(Object.keys(tools).map(it => [it, { save: [], restore: [] }]));
for (let i = 0; i < Number(runs); i++) {
  for (const [name, [by, suffix]] of Object.entries(tools)) {
    const key = `${name}-${i}`;
    times[name].save.push(await step(by, `save-only${suffix}`, key));
    fs.rmSync(path.join(workspace, 'data'), { recursive: true });
    times[name].restore.push(await step(by, `restore-only${suffix}`, key));
    const { blob } = server.entries.at(-1);
    times[name].size = `${(server.blobs.get(blob).length / 1e6).toFixed(1)} MB`;
    server.blobs.delete(blob);
  }
}
for (const [name, { save, restore, size }] of Object.entries(times)) console.log(`${name}: save ${median(save)}, restore ${median(restore)}, ${size}`);
server.close();
fs.rmSync(directory, { recursive: true });
