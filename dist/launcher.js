// Downloads the binary for this runner, checks it against release.json and runs it.
'use strict';

const { spawn } = require('node:child_process');
const { createHash } = require('node:crypto');
const fs = require('node:fs');
const https = require('node:https');
const os = require('node:os');
const path = require('node:path');
const { gunzipSync } = require('node:zlib');

const ATTEMPTS = 4;
const TIMEOUT_MS = 30_000;
const isWindows = process.platform === 'win32';

const TARGETS = {
  'linux-x64': 'x86_64-unknown-linux-gnu',
  'linux-arm64': 'aarch64-unknown-linux-gnu',
  'darwin-x64': 'x86_64-apple-darwin',
  'darwin-arm64': 'aarch64-apple-darwin',
  'win32-x64': 'x86_64-pc-windows-msvc',
  'win32-arm64': 'aarch64-pc-windows-msvc',
};

/** Of glibc, the one that the binaries are built for. */
const GLIBC_MINOR_MIN = 28;

/** In a container, Node.js is one that runs there, so its C library is that of the container. */
function hasGlibc() {
  process.report.excludeNetwork = true;
  process.report.excludeEnv = true;
  const [major, minor] = (process.report.getReport().header.glibcVersionRuntime ?? '0.0').split('.').map(Number);
  return major > 2 || (major === 2 && minor >= GLIBC_MINOR_MIN);
}

function findTarget() {
  const target = TARGETS[`${process.platform}-${process.arch}`];
  if (!target) throw new Error(`There is no binary for ${process.platform} on ${process.arch}`);
  // The one with musl runs everywhere, like on Alpine, but is a little slower.
  return process.platform === 'linux' && !hasGlibc() ? target.replace('gnu', 'musl') : target;
}

const agent = new https.Agent({ proxyEnv: process.env });

function get(url, redirects = 5) {
  return new Promise((resolve, reject) => {
    const request = https.get(
      url,
      { agent, headers: { 'User-Agent': 'gh-cache-rs' }, timeout: TIMEOUT_MS },
      response => {
        const { statusCode, headers } = response;
        if (statusCode >= 300 && statusCode < 400 && headers.location && redirects > 0) {
          response.resume();
          const next = new URL(headers.location, url);
          if (next.protocol !== 'https:') {
            return reject(new Error(`${url} redirects to ${next.protocol}`));
          }
          return resolve(get(next, redirects - 1));
        }
        if (statusCode !== 200) {
          response.resume();
          return reject(new Error(`${url}: HTTP ${statusCode}`));
        }
        const chunks = [];
        response.on('data', chunk => chunks.push(chunk));
        response.on('end', () => resolve(Buffer.concat(chunks)));
        response.on('error', reject);
      },
    );
    request.on('timeout', () => request.destroy(new Error(`${url}: timed out`)));
    request.on('error', reject);
  });
}

async function download(url) {
  for (let attempt = 1; ; attempt++) {
    try {
      return await get(url);
    } catch (error) {
      if (attempt === ATTEMPTS) throw error;
      console.log(`${error.message}. Trying again.`);
      await new Promise(resolve => setTimeout(resolve, 500 * 2 ** attempt));
    }
  }
}

const sha256 = bytes => createHash('sha256').update(bytes).digest('hex');

async function binary() {
  if (process.env.GH_CACHE_BINARY) return process.env.GH_CACHE_BINARY;

  const { repository, version, sha256: sums } = JSON.parse(
    fs.readFileSync(path.join(__dirname, 'release.json'), 'utf8'),
  );
  const target = findTarget();
  const expected = sums[target];
  if (!expected) {
    throw new Error(`release.json has no checksum for ${target}. Use a released version of this action.`);
  }

  const directory = path.join(
    process.env.RUNNER_TOOL_CACHE || process.env.RUNNER_TEMP || os.tmpdir(),
    'gh-cache-rs',
    version,
    target,
  );
  const file = path.join(directory, isWindows ? 'gh-cache.exe' : 'gh-cache');
  // Other jobs of a self-hosted runner can write there, so what is found is checked as well.
  if (fs.existsSync(file) && sha256(fs.readFileSync(file)) === expected) return file;

  const url = `https://github.com/${repository}/releases/download/v${version}/gh-cache-${target}.gz`;
  const bytes = gunzipSync(await download(url));
  const actual = sha256(bytes);
  if (actual !== expected) throw new Error(`${url}: checksum is ${actual}, not ${expected}`);

  fs.mkdirSync(directory, { recursive: true });
  const temporary = `${file}.${process.pid}`;
  fs.writeFileSync(temporary, bytes, { mode: 0o755 });
  try {
    fs.renameSync(temporary, file);
  } catch (error) {
    // Windows does not replace a file that runs. Another job has been faster then.
    fs.rmSync(temporary, { force: true });
    if (!fs.existsSync(file) || sha256(fs.readFileSync(file)) !== expected) throw error;
  }
  return file;
}

function run(file, mode) {
  return new Promise((resolve, reject) => {
    const child = spawn(file, [mode], { stdio: 'inherit', windowsHide: true });
    child.on('error', reject);
    child.on('exit', (code, signal) =>
      signal ? reject(new Error(`gh-cache was ended by ${signal}`)) : resolve(code),
    );
  });
}

exports.main = async mode => {
  try {
    process.exitCode = await run(await binary(), mode);
  } catch (error) {
    // Without a cache, a job is slower but not wrong.
    const mustRestore =
      (mode.startsWith('restore') || mode === 'sccache-start') &&
      (process.env['INPUT_FAIL-ON-CACHE-MISS'] || '').trim().toLowerCase() === 'true';
    console.log(`::${mustRestore ? 'error' : 'warning'}::gh-cache-rs: ${error.message}`);
    if (mustRestore) process.exitCode = 1;
  }
};
