//! Local WebDAV cache server for sccache backed by a single GitHub Actions Cache archive.

mod store;
mod webdav;

use std::collections::HashMap;
use std::env;
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{BufWriter, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
#[cfg(not(windows))]
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use bun_zstd_decoder::{ContentSize, Output, SpareTables, decompress_with, decompressed_size};
use bun_zstd_encoder::{Spare, compress_bound};
use crossbeam_channel::{Receiver, Sender, bounded};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::actions::{self, debug, env_var, info, warning};
use crate::archive::cpus;
use crate::archive::frame::{CONTENT_LEN_MAX, MARKER_LEN, Marker};
use crate::download::Download;
use crate::http;
use crate::service::{Reservation, Service};
use crate::upload::{BLOCK_LEN, Target, Upload};

use self::store::{DATA_FILE, EntryMeta, INDEX_FILE, Store, write_index_file};
use self::webdav::{SHUTDOWN_PATH, TOKEN_HEADER};

const STREAM_MAGIC: &[u8; 8] = b"GHCSCC1\0";
const UNIT_LEN: usize = 8 << 20;
const ZSTD_LEVEL: i32 = 2;
const MAX_KEY_BYTES: usize = 64 << 10;
const DEFAULT_MAX_SIZE: u64 = 2 << 30;
const READY_TIMEOUT: Duration = Duration::from_secs(10);

const STATE_DIR: &str = "SCCACHE_DIR";
const STATE_CONTROL_URL: &str = "SCCACHE_CONTROL_URL";
const STATE_KEY: &str = "SCCACHE_KEY";
const STATE_MATCHED_KEY: &str = "SCCACHE_MATCHED_KEY";
const STATE_READ_ONLY: &str = "SCCACHE_READ_ONLY";
const STATE_MAX_SIZE: &str = "SCCACHE_MAX_SIZE";
const STATE_CAN_SAVE: &str = "SCCACHE_CAN_SAVE";

const WRITE_DENIED: &str = "cache write denied:";

fn cache_version() -> String {
    let digest = Sha256::digest(b"sccache-webdav|v1");
    digest.iter().map(|it| format!("{it:02x}")).collect()
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.1} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

/// Parses a human-readable size such as `512M`, `2G`, `1.5GB`, or `0` (unlimited).
pub fn parse_size(input: &str) -> Result<u64> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Ok(DEFAULT_MAX_SIZE);
    }
    let split = trimmed
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(trimmed.len());
    let (num_part, unit_part) = trimmed.split_at(split);
    if num_part.is_empty() {
        bail!("Invalid max-size '{input}': missing number");
    }
    let multiplier: u64 = match unit_part.trim().to_ascii_uppercase().as_str() {
        "" | "B" => 1,
        "K" | "KB" | "KIB" => 1 << 10,
        "M" | "MB" | "MIB" => 1 << 20,
        "G" | "GB" | "GIB" => 1 << 30,
        "T" | "TB" | "TIB" => 1 << 40,
        other => bail!("Invalid max-size '{input}': unknown unit '{other}'"),
    };
    if let Ok(int_val) = num_part.parse::<u64>() {
        return int_val
            .checked_mul(multiplier)
            .with_context(|| format!("Invalid max-size '{input}': overflow"));
    }
    let float_val: f64 = num_part
        .parse()
        .with_context(|| format!("Invalid max-size '{input}'"))?;
    if !float_val.is_finite() || float_val < 0.0 {
        bail!("Invalid max-size '{input}'");
    }
    let bytes = float_val * (multiplier as f64);
    if bytes > u64::MAX as f64 {
        bail!("Invalid max-size '{input}': overflow");
    }
    Ok(bytes as u64)
}

fn sanitize_key_part(part: &str) -> String {
    part.chars()
        .map(|c| {
            if c == ',' || c.is_control() || c.is_whitespace() {
                '-'
            } else {
                c
            }
        })
        .collect()
}

fn generate_token() -> String {
    let mut hasher = Sha256::new();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |it| it.as_nanos());
    hasher.update(nanos.to_le_bytes());
    hasher.update(std::process::id().to_le_bytes());
    let stack_marker = &hasher as *const _ as usize;
    hasher.update(stack_marker.to_le_bytes());
    #[cfg(unix)]
    if let Ok(mut file) = File::open("/dev/urandom") {
        let mut buf = [0u8; 32];
        if file.read_exact(&mut buf).is_ok() {
            hasher.update(buf);
        }
    }
    let digest = hasher.finalize();
    digest[..16].iter().map(|b| format!("{b:02x}")).collect()
}

fn resolve_keys() -> Result<(String, Vec<String>)> {
    let explicit_key = actions::input("key");
    let explicit_restore_keys = actions::input_lines("restore-keys");
    if !explicit_key.is_empty() {
        if explicit_restore_keys.len() > 9 {
            bail!("Key Validation Error: Keys are limited to a maximum of 10.");
        }
        crate::check_key(&explicit_key)?;
        explicit_restore_keys
            .iter()
            .try_for_each(|it| crate::check_key(it))?;
        return Ok((explicit_key, explicit_restore_keys));
    }

    let prefix_input = actions::input("key-prefix");
    let prefix = if prefix_input.is_empty() {
        "sccache".to_owned()
    } else {
        sanitize_key_part(&prefix_input)
    };
    let os = sanitize_key_part(&env_var("RUNNER_OS").unwrap_or_else(|| env::consts::OS.to_owned()));
    let arch =
        sanitize_key_part(&env_var("RUNNER_ARCH").unwrap_or_else(|| env::consts::ARCH.to_owned()));
    let base = format!("{prefix}-{os}-{arch}");
    let run_id = sanitize_key_part(&env_var("GITHUB_RUN_ID").unwrap_or_else(|| "local".to_owned()));
    let attempt =
        sanitize_key_part(&env_var("GITHUB_RUN_ATTEMPT").unwrap_or_else(|| "1".to_owned()));
    let nonce = &generate_token()[..8];

    let job = env_var("GITHUB_JOB").map(|it| sanitize_key_part(&it));
    let (key, default_restore_keys) = match job {
        Some(job) if !job.is_empty() => (
            format!("{base}-{job}-{run_id}-{attempt}-{nonce}"),
            vec![format!("{base}-{job}-"), format!("{base}-")],
        ),
        _ => (
            format!("{base}-{run_id}-{attempt}-{nonce}"),
            vec![format!("{base}-")],
        ),
    };

    let restore_keys = if explicit_restore_keys.is_empty() {
        default_restore_keys
    } else {
        explicit_restore_keys
    };
    if restore_keys.len() > 9 {
        bail!("Key Validation Error: Keys are limited to a maximum of 10.");
    }
    crate::check_key(&key)?;
    restore_keys
        .iter()
        .try_for_each(|it| crate::check_key(it))?;
    Ok((key, restore_keys))
}

fn create_session_dir() -> Result<PathBuf> {
    let base = env_var("RUNNER_TEMP")
        .map(PathBuf::from)
        .unwrap_or_else(env::temp_dir);
    let nonce = &generate_token()[..12];
    let dir = base.join(format!("gh-cache-sccache-{}-{nonce}", std::process::id()));
    fs::create_dir_all(&dir).with_context(|| dir.display().to_string())?;
    Ok(dir)
}

fn write_secret_file(path: &Path, content: &str) -> Result<()> {
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts
        .open(path)
        .with_context(|| path.display().to_string())?;
    file.write_all(content.as_bytes())?;
    file.flush()?;
    Ok(())
}

fn format_url_host(host: &str) -> String {
    let effective = match host {
        "0.0.0.0" => "127.0.0.1",
        "::" | "[::]" => "::1",
        other => other.trim_matches(['[', ']']),
    };
    if effective.contains(':') {
        format!("[{effective}]")
    } else {
        effective.to_owned()
    }
}

fn bind_socket(host: &str, port: u16) -> Result<TcpListener> {
    let clean_host = host.trim().trim_matches(['[', ']']);
    if let Ok(ip) = clean_host.parse::<IpAddr>() {
        return TcpListener::bind(SocketAddr::new(ip, port))
            .with_context(|| format!("failed to bind {host}:{port}"));
    }
    TcpListener::bind((clean_host, port)).with_context(|| format!("failed to bind {host}:{port}"))
}

struct CleanupGuard(Option<PathBuf>);

impl CleanupGuard {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for CleanupGuard {
    fn drop(&mut self) {
        if let Some(dir) = self.0.take() {
            // On Windows, the background server may take a few milliseconds after answering
            // shutdown to exit and release its handle to `cache.dat`.
            for _ in 0..100 {
                if fs::remove_dir_all(&dir).is_ok() || !dir.exists() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

#[cfg(not(windows))]
struct DetachedChild(std::process::Child);

#[cfg(not(windows))]
impl DetachedChild {
    fn spawn(exe: &Path, args: &[OsString], log_path: &Path) -> Result<Self> {
        let log_file = File::create(log_path).with_context(|| log_path.display().to_string())?;
        let mut cmd = Command::new(exe);
        cmd.args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(log_file));
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            // SAFETY: `setsid` is async-signal-safe and detaches the server from the step's process group.
            unsafe {
                cmd.pre_exec(|| {
                    let _ = libc::setsid();
                    Ok(())
                });
            }
        }
        let child = cmd.spawn().context("failed to spawn WebDAV server")?;
        Ok(Self(child))
    }

    fn try_wait(&mut self) -> Result<Option<String>> {
        Ok(self.0.try_wait()?.map(|status| status.to_string()))
    }

    fn kill(&mut self) {
        let _ = self.0.kill();
    }
}

/// Appends one argument encoded for Windows `CommandLineToArgvW`.
#[cfg_attr(not(windows), allow(dead_code))]
fn append_windows_arg(cmd: &mut Vec<u16>, arg: &[u16]) {
    let needs_quotes = arg.is_empty()
        || arg
            .iter()
            .any(|&c| c == u16::from(b' ') || c == u16::from(b'\t') || c == u16::from(b'"'));
    if !needs_quotes {
        cmd.extend_from_slice(arg);
        return;
    }
    cmd.push(u16::from(b'"'));
    let mut backslashes = 0usize;
    for &c in arg {
        if c == u16::from(b'\\') {
            backslashes += 1;
        } else if c == u16::from(b'"') {
            for _ in 0..=backslashes * 2 {
                cmd.push(u16::from(b'\\'));
            }
            cmd.push(u16::from(b'"'));
            backslashes = 0;
        } else {
            for _ in 0..backslashes {
                cmd.push(u16::from(b'\\'));
            }
            backslashes = 0;
            cmd.push(c);
        }
    }
    for _ in 0..backslashes * 2 {
        cmd.push(u16::from(b'\\'));
    }
    cmd.push(u16::from(b'"'));
}

#[cfg(windows)]
struct DetachedChild(*mut std::ffi::c_void);

#[cfg(windows)]
impl DetachedChild {
    /// Spawns `exe` with `bInheritHandles = FALSE` so parent stdout/stderr pipes from
    /// Node.js and the GitHub Actions runner are never held open by the background server.
    fn spawn(exe: &Path, args: &[OsString], _log_path: &Path) -> Result<Self> {
        use std::ffi::c_void;
        use std::os::windows::ffi::OsStrExt;
        use std::ptr;

        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        const DETACHED_PROCESS: u32 = 0x0000_0008;

        #[repr(C)]
        struct StartupInfoW {
            cb: u32,
            lp_reserved: *mut u16,
            lp_desktop: *mut u16,
            lp_title: *mut u16,
            dw_x: u32,
            dw_y: u32,
            dw_x_size: u32,
            dw_y_size: u32,
            dw_x_count_chars: u32,
            dw_y_count_chars: u32,
            dw_fill_attribute: u32,
            dw_flags: u32,
            w_show_window: u16,
            cb_reserved2: u16,
            lp_reserved2: *mut u8,
            h_std_input: *mut c_void,
            h_std_output: *mut c_void,
            h_std_error: *mut c_void,
        }

        #[repr(C)]
        struct ProcessInformation {
            h_process: *mut c_void,
            h_thread: *mut c_void,
            dw_process_id: u32,
            dw_thread_id: u32,
        }

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CreateProcessW(
                lp_application_name: *const u16,
                lp_command_line: *mut u16,
                lp_process_attributes: *const c_void,
                lp_thread_attributes: *const c_void,
                b_inherit_handles: i32,
                dw_creation_flags: u32,
                lp_environment: *const c_void,
                lp_current_directory: *const u16,
                lp_startup_info: *const StartupInfoW,
                lp_process_information: *mut ProcessInformation,
            ) -> i32;
            fn CloseHandle(h_object: *mut c_void) -> i32;
        }

        let exe_wide: Vec<u16> = exe.as_os_str().encode_wide().collect();
        let mut app_name = exe_wide.clone();
        app_name.push(0);

        let mut cmd_line = Vec::new();
        append_windows_arg(&mut cmd_line, &exe_wide);
        for arg in args {
            cmd_line.push(u16::from(b' '));
            let arg_wide: Vec<u16> = arg.encode_wide().collect();
            append_windows_arg(&mut cmd_line, &arg_wide);
        }
        cmd_line.push(0);

        let startup = StartupInfoW {
            cb: size_of::<StartupInfoW>() as u32,
            lp_reserved: ptr::null_mut(),
            lp_desktop: ptr::null_mut(),
            lp_title: ptr::null_mut(),
            dw_x: 0,
            dw_y: 0,
            dw_x_size: 0,
            dw_y_size: 0,
            dw_x_count_chars: 0,
            dw_y_count_chars: 0,
            dw_fill_attribute: 0,
            dw_flags: 0,
            w_show_window: 0,
            cb_reserved2: 0,
            lp_reserved2: ptr::null_mut(),
            h_std_input: ptr::null_mut(),
            h_std_output: ptr::null_mut(),
            h_std_error: ptr::null_mut(),
        };
        let mut proc_info = ProcessInformation {
            h_process: ptr::null_mut(),
            h_thread: ptr::null_mut(),
            dw_process_id: 0,
            dw_thread_id: 0,
        };

        // SAFETY: All pointers reference valid buffers for the duration of `CreateProcessW`.
        let ok = unsafe {
            CreateProcessW(
                app_name.as_ptr(),
                cmd_line.as_mut_ptr(),
                ptr::null(),
                ptr::null(),
                0, // bInheritHandles = FALSE
                CREATE_NEW_PROCESS_GROUP | DETACHED_PROCESS,
                ptr::null(),
                ptr::null(),
                &startup,
                &mut proc_info,
            )
        };
        if ok == 0 {
            return Err(std::io::Error::last_os_error()).context("failed to spawn WebDAV server");
        }
        // SAFETY: `h_thread` is a valid handle returned by `CreateProcessW`.
        unsafe {
            CloseHandle(proc_info.h_thread);
        }
        Ok(Self(proc_info.h_process))
    }

    fn try_wait(&mut self) -> Result<Option<String>> {
        use std::ffi::c_void;
        const STILL_ACTIVE: u32 = 259;

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetExitCodeProcess(h_process: *mut c_void, lp_exit_code: *mut u32) -> i32;
        }

        let mut code: u32 = 0;
        // SAFETY: `self.0` is a valid process handle owned by `Self`.
        let ok = unsafe { GetExitCodeProcess(self.0, &mut code) };
        if ok == 0 {
            return Err(std::io::Error::last_os_error()).context("GetExitCodeProcess failed");
        }
        if code == STILL_ACTIVE {
            Ok(None)
        } else {
            Ok(Some(format!("exit code {code}")))
        }
    }

    fn kill(&mut self) {
        use std::ffi::c_void;
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn TerminateProcess(h_process: *mut c_void, u_exit_code: u32) -> i32;
        }
        // SAFETY: `self.0` is a valid process handle owned by `Self`.
        unsafe {
            TerminateProcess(self.0, 1);
        }
    }
}

#[cfg(windows)]
impl Drop for DetachedChild {
    fn drop(&mut self) {
        use std::ffi::c_void;
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CloseHandle(h_object: *mut c_void) -> i32;
        }
        // SAFETY: `self.0` is a valid handle owned exclusively by `Self`.
        unsafe {
            CloseHandle(self.0);
        }
    }
}

/// Starts the background WebDAV server, restoring any existing cache archive first.
pub fn start() -> Result<()> {
    let host_input = actions::input("host");
    let host = if host_input.is_empty() {
        "127.0.0.1".to_owned()
    } else {
        host_input
    };
    let port_input = actions::input("port");
    let port: u16 = if port_input.is_empty() {
        0
    } else {
        port_input
            .parse()
            .with_context(|| format!("Invalid port '{port_input}'"))?
    };
    let max_size = parse_size(&actions::input("max-size"))?;
    let input_read_only = actions::input_bool("read-only");
    let fail_on_miss = actions::input_bool("fail-on-cache-miss");

    let (key, restore_keys) = resolve_keys()?;
    let cache_available = crate::can_cache();
    let reads_allowed = cache_available && crate::is_allowed(true);
    let writes_allowed = cache_available && !input_read_only && crate::is_allowed(false);
    let effective_read_only = input_read_only || (cache_available && !writes_allowed);

    let session_dir = create_session_dir()?;
    let mut cleanup = CleanupGuard(Some(session_dir.clone()));

    let mut matched_key: Option<String> = None;
    if reads_allowed {
        match restore_archive(&key, &restore_keys, &session_dir) {
            Ok(Some((hit_key, object_count))) => {
                info(&format!(
                    "Cache restored from key: {hit_key} ({object_count} objects)"
                ));
                matched_key = Some(hit_key);
            }
            Ok(None) => {
                let all_keys = [&[key.clone()][..], &restore_keys].concat();
                info(&format!(
                    "Cache not found for input keys: {}",
                    all_keys.join(", ")
                ));
            }
            Err(error) => {
                warning(&format!("Failed to restore: {error:#}"));
                let _ = fs::remove_file(session_dir.join(DATA_FILE));
                let _ = fs::remove_file(session_dir.join(INDEX_FILE));
            }
        }
    }

    if matched_key.is_none() && fail_on_miss {
        bail!(
            "Failed to restore cache entry. Exiting as fail-on-cache-miss is set. Input key: {key}"
        );
    }

    let token = generate_token();
    write_secret_file(&session_dir.join("token"), &token)?;

    let log_path = session_dir.join("server.log");
    let exe = env::current_exe().context("cannot locate gh-cache executable")?;

    let mut args: Vec<OsString> = vec![
        OsString::from("sccache-serve"),
        OsString::from("--dir"),
        session_dir.as_os_str().to_os_string(),
        OsString::from("--host"),
        OsString::from(&host),
        OsString::from("--port"),
        OsString::from(port.to_string()),
    ];
    if effective_read_only {
        args.push(OsString::from("--read-only"));
    }

    let mut child = DetachedChild::spawn(&exe, &args, &log_path)?;
    let ready_path = session_dir.join("ready");
    let bound_port = wait_for_ready(&mut child, &ready_path, &log_path)?;

    let connect_host = format_url_host(&host);
    let url = format!("http://{connect_host}:{bound_port}/");
    let control_url = format!("http://{connect_host}:{bound_port}");

    if env_var("GITHUB_ENV").is_some() {
        actions::export_env("SCCACHE_WEBDAV_ENDPOINT", &url)?;
        actions::export_env("SCCACHE_WEBDAV_DISABLE_CREATE_DIR", "true")?;
        if effective_read_only {
            actions::export_env("SCCACHE_WEBDAV_RW_MODE", "READ_ONLY")?;
        }
    }

    if env_var("GITHUB_OUTPUT").is_some() {
        actions::set_output("url", &url)?;
        actions::set_output("port", &bound_port.to_string())?;
        actions::set_output("cache-primary-key", &key)?;
        if let Some(ref matched) = matched_key {
            actions::set_output("cache-matched-key", matched)?;
            actions::set_output("cache-hit", &crate::is_same_key(&key, matched).to_string())?;
        } else if !cache_available {
            actions::set_output("cache-hit", "false")?;
        }
    }

    if env_var("GITHUB_STATE").is_some() {
        actions::save_state(STATE_DIR, &session_dir.to_string_lossy())?;
        actions::save_state(STATE_CONTROL_URL, &control_url)?;
        actions::save_state(STATE_KEY, &key)?;
        actions::save_state(STATE_MATCHED_KEY, matched_key.as_deref().unwrap_or(""))?;
        actions::save_state(STATE_READ_ONLY, &effective_read_only.to_string())?;
        actions::save_state(STATE_MAX_SIZE, &max_size.to_string())?;
        actions::save_state(STATE_CAN_SAVE, &writes_allowed.to_string())?;
    }

    // Disarm cleanup so the session directory stays alive for the background server and post step.
    cleanup.disarm();
    info(&format!("sccache WebDAV server listening on {url}"));
    Ok(())
}

fn wait_for_ready(child: &mut DetachedChild, ready_path: &Path, log_path: &Path) -> Result<u16> {
    let deadline = Instant::now() + READY_TIMEOUT;
    loop {
        if let Ok(text) = fs::read_to_string(ready_path) {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                return trimmed
                    .parse::<u16>()
                    .with_context(|| format!("invalid port in ready file: {trimmed}"));
            }
        }
        if let Some(status) = child.try_wait()? {
            let log = fs::read_to_string(log_path).unwrap_or_default();
            bail!(
                "WebDAV server exited early ({status}){}",
                if log.trim().is_empty() {
                    String::new()
                } else {
                    format!(": {}", log.trim())
                }
            );
        }
        if Instant::now() >= deadline {
            child.kill();
            let log = fs::read_to_string(log_path).unwrap_or_default();
            bail!(
                "Timed out waiting for WebDAV server to start{}",
                if log.trim().is_empty() {
                    String::new()
                } else {
                    format!(": {}", log.trim())
                }
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Runs the detached WebDAV server process (`gh-cache sccache-serve`).
pub fn serve_cli(args: &[String]) -> Result<()> {
    let mut dir: Option<PathBuf> = None;
    let mut host = "127.0.0.1".to_owned();
    let mut port: u16 = 0;
    let mut read_only = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--dir" => {
                i += 1;
                dir = Some(PathBuf::from(
                    args.get(i).context("--dir requires a value")?,
                ));
            }
            "--host" => {
                i += 1;
                host = args.get(i).context("--host requires a value")?.clone();
            }
            "--port" => {
                i += 1;
                port = args
                    .get(i)
                    .context("--port requires a value")?
                    .parse()
                    .context("invalid --port")?;
            }
            "--read-only" => {
                read_only = true;
            }
            other => bail!("unknown sccache-serve option: {other}"),
        }
        i += 1;
    }

    let dir = dir.context("--dir is required")?;
    let result = run_server(&dir, &host, port, read_only);
    if let Err(ref err) = result {
        let _ = fs::write(dir.join("server.log"), format!("{err:#}\n"));
    }
    result
}

fn run_server(dir: &Path, host: &str, port: u16, read_only: bool) -> Result<()> {
    let token = fs::read_to_string(dir.join("token"))
        .context("cannot read control token")?
        .trim()
        .to_owned();
    let store = Arc::new(Store::open(dir)?);
    let listener = bind_socket(host, port)?;
    let bound_port = listener.local_addr()?.port();

    let ready_tmp = dir.join("ready.tmp");
    fs::write(&ready_tmp, bound_port.to_string())?;
    fs::rename(&ready_tmp, dir.join("ready"))?;

    webdav::serve(listener, store, read_only, token)
}

/// Stops the background WebDAV server and uploads the updated cache archive if modified.
pub fn stop() -> Result<()> {
    let dir_str = actions::state(STATE_DIR);
    if dir_str.is_empty() {
        debug(|| "sccache WebDAV server was not started, nothing to stop.".to_owned());
        return Ok(());
    }
    let session_dir = PathBuf::from(&dir_str);
    let _cleanup = CleanupGuard(Some(session_dir.clone()));

    let control_url = actions::state(STATE_CONTROL_URL);
    let key = actions::state(STATE_KEY);
    let matched_key = actions::state(STATE_MATCHED_KEY);
    let read_only = actions::state(STATE_READ_ONLY).eq_ignore_ascii_case("true");
    let can_save = actions::state(STATE_CAN_SAVE).eq_ignore_ascii_case("true");
    let max_size: u64 = actions::state(STATE_MAX_SIZE)
        .parse()
        .unwrap_or(DEFAULT_MAX_SIZE);

    let token = fs::read_to_string(session_dir.join("token"))
        .unwrap_or_default()
        .trim()
        .to_owned();

    let shutdown_stats = if !control_url.is_empty() && !token.is_empty() {
        match send_shutdown(&control_url, &token) {
            Ok(stats) => {
                print_stats(&stats);
                Some(stats)
            }
            Err(error) => {
                warning(&format!(
                    "Failed to stop sccache WebDAV server cleanly: {error:#}"
                ));
                let log_path = session_dir.join("server.log");
                if let Ok(log) = fs::read_to_string(&log_path)
                    && !log.trim().is_empty()
                {
                    warning(&format!("Server log: {}", log.trim()));
                }
                None
            }
        }
    } else {
        None
    };

    if !can_save || read_only {
        return Ok(());
    }
    if !crate::can_cache() || !crate::is_allowed(false) {
        return Ok(());
    }
    if key.is_empty() {
        info("[warning]Key is not specified.");
        return Ok(());
    }
    if crate::is_same_key(&key, &matched_key) {
        info(&format!(
            "Cache hit occurred on the primary key {key}, not saving cache."
        ));
        return Ok(());
    }

    let store = Store::open(&session_dir)?;
    let dirty = shutdown_stats
        .as_ref()
        .and_then(|v| v.get("dirty").and_then(Value::as_bool))
        .unwrap_or_else(|| store.is_dirty());
    if !dirty {
        info("No new cache entries were written, skipping save.");
        return Ok(());
    }

    if max_size > 0 {
        let (evicted_count, evicted_bytes) = store.evict_to(max_size);
        if evicted_count > 0 {
            info(&format!(
                "Evicted {evicted_count} oldest cache entries ({}) to stay within max-size ({})",
                format_bytes(evicted_bytes),
                format_bytes(max_size)
            ));
        }
    }

    let live = store.stats();
    if live.objects == 0 {
        info("Cache is empty, skipping save.");
        return Ok(());
    }

    save_archive(&key, &store)?;
    Ok(())
}

fn send_shutdown(control_url: &str, token: &str) -> Result<Value> {
    let url = format!("{control_url}{SHUTDOWN_PATH}");
    let mut response = http::agent()
        .post(&url)
        .header(TOKEN_HEADER, token)
        .send_empty()
        .map_err(|err| anyhow!("shutdown request failed: {}", http::redacted(&err)))?;
    if !response.status().is_success() {
        return Err(http::failure("shutdown", response));
    }
    let text = response.body_mut().read_to_string()?;
    serde_json::from_str(&text).context("shutdown response is not JSON")
}

fn print_stats(stats: &Value) {
    let hits = stats["hits"].as_u64().unwrap_or(0);
    let misses = stats["misses"].as_u64().unwrap_or(0);
    let puts = stats["puts"].as_u64().unwrap_or(0);
    let objects = stats["objects"].as_u64().unwrap_or(0);
    let live_bytes = stats["live_bytes"].as_u64().unwrap_or(0);
    let total_lookups = hits + misses;
    let rate = if total_lookups > 0 {
        format!(
            " ({:.1}% hit rate)",
            (hits as f64 / total_lookups as f64) * 100.0
        )
    } else {
        String::new()
    };
    info(&format!(
        "sccache WebDAV stats: {hits} hits, {misses} misses{rate}, {puts} writes, {objects} objects ({})",
        format_bytes(live_bytes)
    ));
}

fn restore_archive(
    key: &str,
    restore_keys: &[String],
    session_dir: &Path,
) -> Result<Option<(String, usize)>> {
    let version = cache_version();
    let Some(hit) = Service::from_env()?.find(key, restore_keys, &version)? else {
        return Ok(None);
    };
    let kind = if hit.key == key { "" } else { " restore-key" };
    info(&format!("Cache hit for{kind}: {}", hit.key));

    let start = Instant::now();
    let download = Download::start(&hit.url)?;
    info(&format!(
        "Cache Size: ~{} MB ({} B)",
        crate::megabytes(download.len),
        download.len
    ));
    let objects = unpack_store(&download, session_dir)?;
    info(&crate::summary(
        "Cache restored successfully",
        download.len,
        start,
    ));
    Ok(Some((hit.key, objects)))
}

fn save_archive(key: &str, store: &Store) -> Result<()> {
    let start = Instant::now();
    let service = Service::from_env()?;
    let version = cache_version();
    let url = match service.reserve(key, &version)? {
        Reservation::Granted(url) => url,
        Reservation::Refused(reason) if reason.starts_with(WRITE_DENIED) => {
            bail!("Unable to reserve cache with key {key}. More details: {reason}");
        }
        Reservation::Refused(reason) => {
            let details = if reason.is_empty() {
                reason
            } else {
                format!(" More details: {reason}")
            };
            info(&format!(
                "Failed to save: Unable to reserve cache with key {key}, another job may be creating this cache.{details}"
            ));
            return Ok(());
        }
    };

    let target = Target::new(url);
    let len = std::thread::scope(|scope| -> Result<u64> {
        let upload = std::cell::RefCell::new(Upload::new(scope, &target));
        let len = pack_store(
            store,
            BLOCK_LEN,
            || upload.borrow().buffer(),
            |block, is_last| upload.borrow_mut().push(block, is_last),
        )?;
        upload.into_inner().finish()?;
        Ok(len)
    })?;

    service.finalize(key, &version, len)?;
    info(&format!(
        "Cache Size: ~{} MB ({len} B)",
        crate::megabytes(len)
    ));
    info(&crate::summary("Cache saved successfully", len, start));
    info(&format!("Cache saved with key: {key}"));
    Ok(())
}

type PackJob = (Vec<u8>, bool, Sender<Result<Vec<u8>>>);
type ChunkFuture = Receiver<Result<Vec<u8>>>;

/// Streams all live entries from `store` through parallel framed zstd compression.
pub fn pack_store(
    store: &Store,
    part_len: usize,
    mut buffer: impl FnMut() -> Vec<u8>,
    mut send: impl FnMut(Vec<u8>, bool) -> Result<()>,
) -> Result<u64> {
    let entries = store.ordered_entries();
    let workers = cpus().clamp(1, 16);
    let (jobs_tx, jobs_rx) = bounded::<PackJob>(2);
    let (ordered_tx, ordered_rx) = bounded::<ChunkFuture>(workers + 2);
    let (raw_pool_tx, raw_pool_rx) = bounded::<Vec<u8>>(workers + 4);
    let (out_pool_tx, out_pool_rx) = bounded::<Vec<u8>>(workers + 4);

    std::thread::scope(|scope| {
        for _ in 0..workers {
            let jobs_rx = jobs_rx.clone();
            let raw_pool_tx = raw_pool_tx.clone();
            let out_pool_rx = out_pool_rx.clone();
            scope.spawn(move || {
                let mut encoder = Spare::default();
                for (raw, is_last, reply) in jobs_rx {
                    let mut out = out_pool_rx.try_recv().unwrap_or_default();
                    let res = compress_chunk(&raw, is_last, &mut encoder, &mut out).map(|()| out);
                    let _ = raw_pool_tx.try_send(raw);
                    if reply.send(res).is_err() {
                        break;
                    }
                }
            });
        }
        drop(jobs_rx);

        let producer = scope.spawn(move || -> Result<()> {
            let mut chunker = Chunker {
                buf: Vec::with_capacity(UNIT_LEN),
                jobs_tx,
                ordered_tx,
                raw_pool_rx,
            };
            chunker.write_all(STREAM_MAGIC)?;
            let mut copy_buf = vec![0u8; 256 << 10];
            for (key, meta) in &entries {
                let key_bytes = key.as_bytes();
                let key_len = u32::try_from(key_bytes.len()).context("cache key too long")?;
                chunker.write_all(&key_len.to_le_bytes())?;
                chunker.write_all(&meta.len.to_le_bytes())?;
                chunker.write_all(&meta.last_used.to_le_bytes())?;
                chunker.write_all(key_bytes)?;

                let mut remaining = meta.len;
                let mut offset = meta.offset;
                while remaining > 0 {
                    let take = (remaining as usize).min(copy_buf.len());
                    store.read_slice(offset, &mut copy_buf[..take])?;
                    chunker.write_all(&copy_buf[..take])?;
                    offset += take as u64;
                    remaining -= take as u64;
                }
            }
            // End-of-stream sentinel.
            chunker.write_all(&0u32.to_le_bytes())?;
            chunker.finish()?;
            Ok(())
        });

        let mut part = buffer();
        let mut total = 0u64;
        let mut pending: Option<Vec<u8>> = None;

        for rx in ordered_rx {
            let frame = rx
                .recv()
                .map_err(|_| anyhow!("compressor stopped early"))??;
            if let Some(prev) = pending.replace(frame) {
                total += prev.len() as u64;
                emit_frame(&prev, false, part_len, &mut part, &mut buffer, &mut send)?;
                let _ = out_pool_tx.try_send(prev);
            }
        }
        if let Some(last) = pending {
            total += last.len() as u64;
            emit_frame(&last, true, part_len, &mut part, &mut buffer, &mut send)?;
            let _ = out_pool_tx.try_send(last);
        }
        if !part.is_empty() {
            send(part, true)?;
        }

        producer
            .join()
            .map_err(|_| anyhow!("archive producer panicked"))??;
        Ok(total)
    })
}

fn emit_frame(
    frame: &[u8],
    is_last_frame: bool,
    part_len: usize,
    part: &mut Vec<u8>,
    buffer: &mut impl FnMut() -> Vec<u8>,
    send: &mut impl FnMut(Vec<u8>, bool) -> Result<()>,
) -> Result<()> {
    let mut rest = frame;
    while !rest.is_empty() {
        let (now, later) = rest.split_at(rest.len().min(part_len - part.len()));
        part.extend_from_slice(now);
        rest = later;
        if part.len() == part_len {
            let is_last_part = is_last_frame && rest.is_empty();
            let next = if is_last_part { Vec::new() } else { buffer() };
            send(std::mem::replace(part, next), is_last_part)?;
        }
    }
    Ok(())
}

struct Chunker {
    buf: Vec<u8>,
    jobs_tx: Sender<PackJob>,
    ordered_tx: Sender<ChunkFuture>,
    raw_pool_rx: Receiver<Vec<u8>>,
}

impl Chunker {
    fn write_all(&mut self, mut bytes: &[u8]) -> Result<()> {
        while !bytes.is_empty() {
            if self.buf.len() == UNIT_LEN {
                self.flush_chunk(false)?;
            }
            let room = UNIT_LEN - self.buf.len();
            let take = room.min(bytes.len());
            self.buf.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
        }
        Ok(())
    }

    fn flush_chunk(&mut self, is_last: bool) -> Result<()> {
        let next = if is_last {
            Vec::new()
        } else {
            let mut b = self
                .raw_pool_rx
                .try_recv()
                .unwrap_or_else(|_| Vec::with_capacity(UNIT_LEN));
            b.clear();
            b
        };
        let chunk = std::mem::replace(&mut self.buf, next);
        let (tx, rx) = bounded(1);
        self.ordered_tx
            .send(rx)
            .map_err(|_| anyhow!("archive consumer stopped"))?;
        self.jobs_tx
            .send((chunk, is_last, tx))
            .map_err(|_| anyhow!("archive compressor stopped"))?;
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        self.flush_chunk(true)
    }
}

fn compress_chunk(raw: &[u8], is_last: bool, encoder: &mut Spare, out: &mut Vec<u8>) -> Result<()> {
    let bound = compress_bound(raw.len()).context("zstd: chunk too large")?;
    out.clear();
    out.reserve(MARKER_LEN + bound);
    out.resize(MARKER_LEN, 0);
    encoder
        .compress(raw, &mut Output::spare_capacity(out, bound), ZSTD_LEVEL)
        .map_err(|it| anyhow!("zstd: {it:?}"))?;
    let len = u32::try_from(out.len() - MARKER_LEN)?;
    out[..MARKER_LEN].copy_from_slice(&Marker { len, is_last }.to_bytes());
    Ok(())
}

/// Downloads and unpacks a framed zstd sccache archive directly into `cache.dat` + `index.bin`.
pub fn unpack_store(download: &Download<'_>, session_dir: &Path) -> Result<usize> {
    let workers = cpus().clamp(1, 16);
    let (chunks_tx, chunks_rx) = bounded::<Receiver<Result<Vec<u8>>>>(workers + 2);
    let (out_pool_tx, out_pool_rx) = bounded::<Vec<u8>>(workers + 4);

    std::thread::scope(|scope| {
        let _stop = download.stop_on_drop();
        for _ in 0..download.connections() {
            scope.spawn(|| download.run());
        }

        let decompressor =
            scope.spawn(move || decompress_frames(download, &chunks_tx, &out_pool_rx));

        let mut reader = ChunkReader {
            rx: chunks_rx,
            pool: out_pool_tx,
            current: Vec::new(),
            pos: 0,
        };
        let count_res = read_store_stream(&mut reader, session_dir);
        drop(reader);

        let decomp_res = decompressor
            .join()
            .map_err(|_| anyhow!("decompressor panicked"))?;
        let count = count_res?;
        decomp_res?;
        Ok(count)
    })
}

fn decompress_frames(
    download: &Download<'_>,
    chunks_tx: &Sender<Receiver<Result<Vec<u8>>>>,
    out_pool_rx: &Receiver<Vec<u8>>,
) -> Result<()> {
    let workers = cpus().clamp(1, 16);
    let (jobs_tx, jobs_rx) = bounded::<(Vec<u8>, Sender<Result<Vec<u8>>>)>(2);
    let (in_pool_tx, in_pool_rx) = bounded::<Vec<u8>>(workers + 4);

    std::thread::scope(move |scope| {
        for _ in 0..workers {
            let jobs_rx = jobs_rx.clone();
            let in_pool_tx = in_pool_tx.clone();
            let out_pool_rx = out_pool_rx.clone();
            scope.spawn(move || {
                let mut tables = SpareTables::default();
                for (compressed, reply) in jobs_rx {
                    let mut out = out_pool_rx.try_recv().unwrap_or_default();
                    let res = decompress_one(&mut tables, &compressed, &mut out).map(|()| out);
                    let _ = in_pool_tx.try_send(compressed);
                    if reply.send(res).is_err() {
                        break;
                    }
                }
            });
        }
        drop(jobs_rx);

        let mut input = DownloadReader {
            download,
            segment: download.next()?.unwrap_or_default(),
            pos: 0,
        };
        let mut marker_bytes = [0u8; MARKER_LEN];
        loop {
            input.read_exact(&mut marker_bytes)?;
            let Marker { len, is_last } =
                Marker::parse(&marker_bytes).context("zstd: invalid or missing frame marker")?;
            if u64::from(len) > 2 * CONTENT_LEN_MAX {
                bail!("zstd: frame length {len} exceeds maximum");
            }
            let mut frame = in_pool_rx.try_recv().unwrap_or_default();
            frame.resize(len as usize, 0);
            input.read_exact(&mut frame)?;

            let (tx, rx) = bounded(1);
            if chunks_tx.send(rx).is_err() || jobs_tx.send((frame, tx)).is_err() {
                return Ok(());
            }
            if is_last {
                return Ok(());
            }
        }
    })
}

fn decompress_one(tables: &mut SpareTables, frame: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let ContentSize::Known(len @ ..=CONTENT_LEN_MAX) = decompressed_size(frame) else {
        bail!("zstd: frame does not specify decompressed size");
    };
    let len = len as usize;
    out.clear();
    out.reserve(len);
    decompress_with(tables, frame, &mut Output::spare_capacity(out, len), None)
        .map_err(|it| anyhow!("zstd: {it:?}"))?;
    Ok(())
}

struct DownloadReader<'a> {
    download: &'a Download<'a>,
    segment: Vec<u8>,
    pos: usize,
}

impl DownloadReader<'_> {
    fn read_exact(&mut self, mut out: &mut [u8]) -> Result<()> {
        while !out.is_empty() {
            if self.pos == self.segment.len() {
                let prev = std::mem::take(&mut self.segment);
                if prev.capacity() > 0 {
                    self.download.recycle(prev);
                }
                self.segment = self
                    .download
                    .next()?
                    .context("zstd: the archive ends early")?;
                self.pos = 0;
            }
            let rest = &self.segment[self.pos..];
            let take = out.len().min(rest.len());
            out[..take].copy_from_slice(&rest[..take]);
            self.pos += take;
            out = &mut out[take..];
        }
        Ok(())
    }
}

struct ChunkReader {
    rx: Receiver<Receiver<Result<Vec<u8>>>>,
    pool: Sender<Vec<u8>>,
    current: Vec<u8>,
    pos: usize,
}

impl ChunkReader {
    fn read_exact_bytes(&mut self, mut out: &mut [u8]) -> Result<()> {
        while !out.is_empty() {
            if self.pos == self.current.len() {
                let prev = std::mem::take(&mut self.current);
                if prev.capacity() > 0 {
                    let _ = self.pool.try_send(prev);
                }
                let next_rx = self.rx.recv().context("archive ended before sentinel")?;
                self.current = next_rx
                    .recv()
                    .map_err(|_| anyhow!("decompressor stopped"))??;
                self.pos = 0;
                if self.current.is_empty() {
                    continue;
                }
            }
            let rest = &self.current[self.pos..];
            let take = out.len().min(rest.len());
            out[..take].copy_from_slice(&rest[..take]);
            self.pos += take;
            out = &mut out[take..];
        }
        Ok(())
    }

    fn read_u32(&mut self) -> Result<u32> {
        let mut buf = [0u8; 4];
        self.read_exact_bytes(&mut buf)?;
        Ok(u32::from_le_bytes(buf))
    }

    fn read_u64(&mut self) -> Result<u64> {
        let mut buf = [0u8; 8];
        self.read_exact_bytes(&mut buf)?;
        Ok(u64::from_le_bytes(buf))
    }

    fn copy_to(&mut self, mut len: u64, writer: &mut impl Write) -> Result<()> {
        while len > 0 {
            if self.pos == self.current.len() {
                let prev = std::mem::take(&mut self.current);
                if prev.capacity() > 0 {
                    let _ = self.pool.try_send(prev);
                }
                let next_rx = self.rx.recv().context("archive ended mid-object")?;
                self.current = next_rx
                    .recv()
                    .map_err(|_| anyhow!("decompressor stopped"))??;
                self.pos = 0;
                if self.current.is_empty() {
                    continue;
                }
            }
            let rest = &self.current[self.pos..];
            let take = (len as usize).min(rest.len());
            writer.write_all(&rest[..take])?;
            self.pos += take;
            len -= take as u64;
        }
        Ok(())
    }

    fn drain_remaining(&mut self) -> Result<()> {
        while let Ok(next_rx) = self.rx.recv() {
            let chunk = next_rx
                .recv()
                .map_err(|_| anyhow!("decompressor stopped"))??;
            let _ = self.pool.try_send(chunk);
        }
        Ok(())
    }
}

fn read_store_stream(reader: &mut ChunkReader, session_dir: &Path) -> Result<usize> {
    let mut magic = [0u8; 8];
    reader.read_exact_bytes(&mut magic)?;
    if &magic != STREAM_MAGIC {
        bail!("archive is not a valid sccache WebDAV cache");
    }

    let data_path = session_dir.join(DATA_FILE);
    let data_file = File::create(&data_path).with_context(|| data_path.display().to_string())?;
    let mut writer = BufWriter::with_capacity(256 << 10, data_file);
    let mut entries: HashMap<String, EntryMeta> = HashMap::new();
    let mut offset = 0u64;

    loop {
        let key_len = reader.read_u32()? as usize;
        if key_len == 0 {
            break;
        }
        if key_len > MAX_KEY_BYTES {
            bail!("archive entry key length {key_len} exceeds limit");
        }
        let val_len = reader.read_u64()?;
        let last_used = reader.read_u64()?;
        let mut key_bytes = vec![0u8; key_len];
        reader.read_exact_bytes(&mut key_bytes)?;
        let key = String::from_utf8(key_bytes).context("archive key is not UTF-8")?;

        reader.copy_to(val_len, &mut writer)?;
        entries.insert(
            key,
            EntryMeta {
                offset,
                len: val_len,
                last_used,
            },
        );
        offset = offset
            .checked_add(val_len)
            .context("archive data offset overflow")?;
    }

    writer.flush()?;
    reader.drain_remaining()?;

    let index_path = session_dir.join(INDEX_FILE);
    write_index_file(
        &index_path,
        false,
        entries.len(),
        entries.iter().map(|(k, v)| (k.as_str(), *v)),
    )?;
    Ok(entries.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_human_sizes() {
        assert_eq!(parse_size("").unwrap(), DEFAULT_MAX_SIZE);
        assert_eq!(parse_size("0").unwrap(), 0);
        assert_eq!(parse_size("512").unwrap(), 512);
        assert_eq!(parse_size("10K").unwrap(), 10 << 10);
        assert_eq!(parse_size("512M").unwrap(), 512 << 20);
        assert_eq!(parse_size("2G").unwrap(), 2 << 30);
        assert_eq!(
            parse_size("1.5GB").unwrap(),
            (1.5 * (1u64 << 30) as f64) as u64
        );
        assert!(parse_size("abc").is_err());
        assert!(parse_size("10Z").is_err());
    }

    #[test]
    fn quotes_windows_command_line_args() {
        let quote = |s: &str| {
            let mut out = Vec::new();
            let wide: Vec<u16> = s.encode_utf16().collect();
            append_windows_arg(&mut out, &wide);
            String::from_utf16(&out).unwrap()
        };
        assert_eq!(quote("plain"), "plain");
        assert_eq!(quote(""), "\"\"");
        assert_eq!(
            quote("C:\\Program Files\\gh-cache.exe"),
            "\"C:\\Program Files\\gh-cache.exe\""
        );
        assert_eq!(quote("C:\\my dir\\"), "\"C:\\my dir\\\\\"");
        assert_eq!(quote("a\"b\\\""), "\"a\\\"b\\\\\\\"\"");
    }

    #[test]
    fn packs_and_unpacks_store_roundtrip() {
        let src_dir = tempfile::tempdir().unwrap();
        let store = Store::open(src_dir.path()).unwrap();
        for i in 0..200 {
            let payload = format!("payload-{i}-").repeat((i % 50) + 1);
            store
                .put(
                    format!("{:02x}/{:02x}/obj-{i}", i % 16, (i / 16) % 16),
                    payload.as_bytes(),
                )
                .unwrap();
        }
        // Also add a large multi-megabyte entry spanning compression frames.
        let large: Vec<u8> = (0..(10 << 20)).map(|i| (i * 31 % 251) as u8).collect();
        store.put("ff/00/large.rlib".into(), &large).unwrap();

        let mut archive = Vec::new();
        let len = pack_store(
            &store,
            4 << 20,
            || Vec::with_capacity(4 << 20),
            |block, _is_last| {
                archive.extend_from_slice(&block);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(len as usize, archive.len());

        // Serve the compressed archive over a tiny local HTTP server so we test Download + unpack_store end-to-end.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let blob = Arc::new(archive);
        let blob_for_srv = Arc::clone(&blob);
        let srv = std::thread::spawn(move || {
            for stream in listener.incoming().take(1) {
                let mut stream = stream.unwrap();
                let mut req = [0u8; 1024];
                let _ = stream.read(&mut req);
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    blob_for_srv.len()
                );
                stream.write_all(header.as_bytes()).unwrap();
                stream.write_all(&blob_for_srv).unwrap();
            }
        });

        let dst_dir = tempfile::tempdir().unwrap();
        let url = format!("http://{addr}/archive");
        let download = Download::start(&url).unwrap();
        let count = unpack_store(&download, dst_dir.path()).unwrap();
        srv.join().unwrap();

        assert_eq!(count, 201);
        let restored = Store::open(dst_dir.path()).unwrap();
        assert!(!restored.is_dirty());
        assert_eq!(restored.stats().objects, 201);
        match restored.get("ff/00/large.rlib", None).unwrap() {
            store::GetResult::Hit { data, .. } => assert_eq!(data, large),
            _ => panic!("expected large object hit"),
        }
        match restored.get("01/00/obj-1", None).unwrap() {
            store::GetResult::Hit { data, .. } => assert_eq!(data, b"payload-1-payload-1-"),
            _ => panic!("expected small object hit"),
        }
    }
}
