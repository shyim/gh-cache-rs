<div align="center">

# ⚡ gh-cache-rs

**A drop-in replacement for [`actions/cache`](https://github.com/actions/cache), written in Rust.**<br>
Same inputs. Same outputs. Same caches. <b>2 to 4 times as fast.</b>

[![CI](https://github.com/shyim/gh-cache-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/shyim/gh-cache-rs/actions/workflows/ci.yml)
![Linux, macOS, Windows](https://img.shields.io/badge/runs%20on-Linux%20%7C%20macOS%20%7C%20Windows-257de0)
[![MIT](https://img.shields.io/badge/license-MIT-257de0)](LICENSE)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/benchmark-dark.svg">
  <img alt="Bar chart of the seconds that saving and restoring take with gh-cache-rs and with actions/cache. The numbers are in the table under Benchmark." src="docs/benchmark-light.svg">
</picture>

</div>

## 🚀 Usage

Change one line:

```diff
-- uses: actions/cache@v6
+- uses: shyim/gh-cache-rs@v0
   with:
     path: |
       ~/.cargo/registry
       target
     key: cargo-${{ runner.os }}-${{ hashFiles('Cargo.lock') }}
     restore-keys: cargo-${{ runner.os }}-
```

| Instead of | Use |
|---|---|
| `actions/cache` | `shyim/gh-cache-rs` |
| `actions/cache/restore` | `shyim/gh-cache-rs/restore` |
| `actions/cache/save` | `shyim/gh-cache-rs/save` |

The caches you have keep working. Each action restores what the other has saved, so you can switch one workflow at a time, and back.

### `sccache` WebDAV server

`shyim/gh-cache-rs/sccache` starts a local WebDAV server for [`sccache`](https://github.com/mozilla/sccache) (or other WebDAV build caches) backed by a single GitHub Actions Cache archive:

```yaml
- uses: shyim/gh-cache-rs/sccache@v0
```

At startup, it restores the latest matching archive into a single local backing file, starts a background WebDAV server, and exports `SCCACHE_WEBDAV_ENDPOINT` (and `SCCACHE_WEBDAV_DISABLE_CREATE_DIR=true`) to `GITHUB_ENV`. During the job, all object reads and writes stay local — avoiding GitHub Cache API rate limits even with thousands of small compiler objects. In the post step, it stops the server, evicts oldest-used entries beyond `max-size` (default `2G`), and saves one updated zstd archive if anything new was written.

| Input | Default | Description |
|---|---|---|
| `key-prefix` | `sccache` | Prefix used for auto-generated keys when `key` is omitted |
| `key` | *(auto)* | Explicit cache key; defaults to `<key-prefix>-<os>-<arch>-<job>-<run_id>-<attempt>-<nonce>` |
| `restore-keys` | *(auto)* | Prefix-matched restore keys; defaults to prefixes derived from `key-prefix` |
| `max-size` | `2G` | Maximum uncompressed cache size on save (`512M`, `2G`, or `0` for unlimited) |
| `host` | `127.0.0.1` | Bind address (`0.0.0.0` if containers need access) |
| `port` | `0` | Listen port (`0` picks a free port) |
| `read-only` | `false` | Export `SCCACHE_WEBDAV_RW_MODE=READ_ONLY`, reject writes, and skip saving |
| `fail-on-cache-miss` | `false` | Fail the step if no cache entry is found |

Outputs: `url`, `port`, `cache-hit`, `cache-primary-key`, `cache-matched-key`.

## ✨ Features

- **No archive on the disk.** Downloading, decompressing and writing files happen at the same time.
- **One binary.** No `tar` or `zstd` has to be installed. It is a download of about 2 MB.
- **Linux, macOS and Windows**, on x64 and arm64, and in Alpine containers.
- **Times to the nanosecond**, so that Cargo and make do not build again what has not changed.
- **Trouble with the cache is only a warning.** Without it, a job is slower but not wrong. Set `fail-on-cache-miss` if yours needs it.

## 📊 Benchmark

Measured with v0.2.0 and the real cache service, on the runners with 4 cores that public repositories get ([see the run](https://github.com/shyim/gh-cache-rs/actions/runs/53250847157)). Both actions took turns in the same job. These are medians of 5 saves and 7 restores:

| | Runner | | `actions/cache` | `gh-cache-rs` | |
|---|---|---|--:|--:|--:|
| **npm packages**<br>79,000 files, 555 MB | x64 | save | 4.79 s | **1.03 s** | 4.7× |
|  |  | restore | 4.21 s | **1.85 s** | 2.3× |
| **npm packages**<br>79,000 files, 555 MB | arm64 | save | 3.46 s | **0.95 s** | 3.6× |
|  |  | restore | 2.87 s | **1.48 s** | 1.9× |
| **Rust project**<br>2,200 files, 1.2 GB | x64 | save | 4.57 s | **1.50 s** | 3.0× |
|  |  | restore | 3.70 s | **0.98 s** | 3.8× |
| **Rust project**<br>2,200 files, 1 GB | arm64 | save | 3.15 s | **1.22 s** | 2.6× |
|  |  | restore | 3.00 s | **1.09 s** | 2.8× |

The download of the binary is not included. It happens once per job.

Part of the faster save is zstd level 2, where `actions/cache` uses level 3. It makes these archives 5 to 7% larger.

## 🔧 How it works

```mermaid
flowchart LR
  subgraph Restore
    direction LR
    A[(Azure)] -- 32 connections --> B[zstd<br>on all cores] --> C[tar] --> D[write files<br>up to 16 threads]
  end
  subgraph Save
    direction LR
    E[read files<br>on all cores] --> F[tar + zstd] -- 16 connections --> G[(Azure)]
  end
```

`actions/cache` does one after the other: it downloads an archive to the disk, then starts `tar` and `zstd` to unpack it.

The zstd implementation is [the one of Bun](https://github.com/oven-sh/bun/tree/main/src/zstd), in Rust with SIMD kernels. Archives consist of zstd frames of about 8 MB, each with a note of its length, so that several cores can decompress them. Other tools skip the notes and see an ordinary archive.

## 🔍 Differences from `actions/cache`

- **GitHub Enterprise Server is not supported.** It has version 1 of the cache service, and this needs version 2.
- **Caches with gzip are not found.** `actions/cache` makes them on runners without `zstd`.
- **A download that fails for good can leave files behind.** They are complete, but not all of them are there. The step reports a miss.
- **`..` in `path` works.**

## 🔒 Security

A small script without dependencies, [`dist/launcher.js`](dist/launcher.js), downloads the binary from the releases of this repository. It only runs what has the SHA-256 in `dist/release.json`, which is part of the tag. Pin the action to a commit, and the binary is pinned as well.

The binary stays in the tool cache of the runner (`RUNNER_TOOL_CACHE`) and is checked each time before it runs. The post step uses it again, as do later jobs on self-hosted runners that keep this directory.

Each release has [attestations](https://docs.github.com/en/actions/concepts/security/artifact-attestations). They prove that a workflow of this repository has built the binaries, and from which commit:

```sh
gh release download --repo shyim/gh-cache-rs --pattern '*.gz'
gh attestation verify gh-cache-x86_64-unknown-linux-gnu.gz --repo shyim/gh-cache-rs
```

<details>
<summary><h2>🛠️ Development</h2></summary>

This needs [rustup](https://rustup.rs), Clang and Node.js 24.

```sh
cargo test -p gh-cache
cargo build --release
node --test tests/launcher.test.mjs tests/e2e.test.mjs
```

With `ACTIONS_CACHE_DIR=<a checkout of actions/cache>`, the tests also exchange caches with it, and `node tests/bench.mjs <directory>` compares the speed of both, without the network.

| | |
|---|---|
| `src` | the binary |
| `dist` | what the runner starts: the launcher, and a script for each step |
| `vendor` | zstd from Bun, and Highway. `scripts/vendor-bun-zstd.sh` updates them, but for the manifests, `highway/build.rs` and `support`, which stands in for the rest of Bun |
| `docs/benchmark.json` | the numbers above. `node scripts/draw-benchmark.mjs` draws them |

On Linux there are two binaries: one for glibc 2.28 and later, and a static one with musl for everything else. Restoring is 4 to 9% faster with glibc.

To release, change the version in `Cargo.toml` and run the *Release* workflow.

</details>

## License

[MIT](LICENSE). Bun is under MIT, too, and its zstd derives from [zstd](https://github.com/facebook/zstd) (BSD). Highway is under Apache 2.0 or BSD-3-Clause. See [`vendor/bun`](vendor/bun/LICENSE.md) and [`vendor/highway`](vendor/highway/LICENSE).
