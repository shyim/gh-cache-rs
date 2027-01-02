//! A replacement for `actions/cache`. The scripts in `dist` run it once per step.

mod actions;
mod archive;
mod download;
mod glob;
mod http;
mod ordered;
mod sccache;
mod service;
mod upload;

use std::env;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

use anyhow::{Context, Result, anyhow, bail};

use crate::actions::{debug, env_var, info, warning};
use crate::archive::{pack::Contents, unpack::unpack};
use crate::download::Download;
use crate::service::{Reservation, Service, version};
use crate::upload::{BLOCK_LEN, Target, Upload};

const PRIMARY_KEY: &str = "CACHE_KEY";
const MATCHED_KEY: &str = "CACHE_RESULT";
const WRITE_DENIED: &str = "cache write denied:";

fn workspace() -> Result<PathBuf> {
    match env::var_os("GITHUB_WORKSPACE").filter(|it| !it.is_empty()) {
        Some(path) => Ok(path.into()),
        None => env::current_dir().context("no current directory"),
    }
}

/// With the version of the service, and a ref that the cache can belong to.
fn can_cache() -> bool {
    if !service::is_available() {
        warning(
            "The cache service v2 is not available on this runner. \
             GitHub Enterprise Server is not supported, use actions/cache there.",
        );
        return false;
    }
    if env_var("GITHUB_REF").is_none() {
        let event = env_var("GITHUB_EVENT_NAME").unwrap_or_default();
        info(&format!(
            "[warning]Event Validation Error: The event type {event} is not supported because it's not tied to a branch or tag ref."
        ));
        return false;
    }
    true
}

/// What the runner lets this job do. Modes that are not known are no obstacle.
fn is_allowed(readable: bool) -> bool {
    let mode = env_var("ACTIONS_CACHE_MODE").unwrap_or_default();
    let mode = mode.trim().to_lowercase();
    let is_allowed = match &mode[..] {
        "none" => false,
        "read" => readable,
        "write-only" => !readable,
        _ => true,
    };
    if !is_allowed {
        let (what, kind) = if readable {
            ("restore", "reads")
        } else {
            ("save", "writes")
        };
        info(&format!(
            "Cache {what} skipped: the effective cache-mode '{mode}' does not permit {kind}."
        ));
    }
    is_allowed
}

fn check_key(key: &str) -> Result<()> {
    if key.encode_utf16().count() > 512 {
        bail!("Key Validation Error: {key} cannot be larger than 512 characters.");
    }
    if key.contains(',') {
        bail!("Key Validation Error: {key} cannot contain commas.");
    }
    Ok(())
}

fn is_same_key(a: &str, b: &str) -> bool {
    a.to_lowercase() == b.to_lowercase()
}

fn megabytes(len: u64) -> u64 {
    (len + (1 << 19)) >> 20
}

fn summary(what: &str, len: u64, start: Instant) -> String {
    let seconds = start.elapsed().as_secs_f64();
    let speed = len as f64 / f64::from(1 << 20) / seconds.max(0.001);
    format!("{what} in {seconds:.1}s ({speed:.0} MB/s compressed)")
}

/// Problems with the cache are no reason to fail. They count as a miss.
fn find_and_unpack(
    key: &str,
    restore_keys: &[String],
    paths: &[String],
    only_look: bool,
) -> Result<Option<String>> {
    let version = version(paths, actions::input_bool("enableCrossOsArchive"));
    let Some(hit) = Service::from_env()?.find(key, restore_keys, &version)? else {
        return Ok(None);
    };
    let kind = if hit.key == key { "" } else { " restore-key" };
    info(&format!("Cache hit for{kind}: {}", hit.key));
    if only_look {
        info("Lookup only - skipping download");
        return Ok(Some(hit.key));
    }
    let start = Instant::now();
    let download = Download::start(&hit.url)?;
    info(&format!(
        "Cache Size: ~{} MB ({} B)",
        megabytes(download.len),
        download.len
    ));
    unpack(&download, &workspace()?)?;
    info(&summary("Cache restored successfully", download.len, start));
    Ok(Some(hit.key))
}

fn restore(is_standalone: bool) -> Result<()> {
    if !can_cache() {
        return actions::set_output("cache-hit", "false");
    }
    // `actions/cache/restore` has outputs where `actions/cache` leaves a note for its post step.
    let note = |state: &str, output: &str, value: &str| {
        if is_standalone {
            actions::set_output(output, value)
        } else {
            actions::save_state(state, value)
        }
    };
    let key = actions::required_input("key")?;
    note(PRIMARY_KEY, "cache-primary-key", &key)?;
    let restore_keys = actions::input_lines("restore-keys");
    actions::required_input("path")?;
    let paths = actions::input_lines("path");
    let only_look = actions::input_bool("lookup-only");

    if restore_keys.len() > 9 {
        bail!("Key Validation Error: Keys are limited to a maximum of 10.");
    }
    check_key(&key)?;
    restore_keys.iter().try_for_each(|it| check_key(it))?;

    let found = if is_allowed(true) {
        find_and_unpack(&key, &restore_keys, &paths, only_look).unwrap_or_else(|error| {
            warning(&format!("Failed to restore: {error:#}"));
            None
        })
    } else {
        None
    };
    let Some(found) = found else {
        // `cache-hit` stays empty, as it does with `actions/cache`.
        if actions::input_bool("fail-on-cache-miss") {
            bail!(
                "Failed to restore cache entry. Exiting as fail-on-cache-miss is set. Input key: {key}"
            );
        }
        let keys = [&[key][..], &restore_keys].concat();
        info(&format!(
            "Cache not found for input keys: {}",
            keys.join(", ")
        ));
        return Ok(());
    };
    note(MATCHED_KEY, "cache-matched-key", &found)?;
    actions::set_output("cache-hit", &is_same_key(&key, &found).to_string())?;
    let verb = if only_look {
        "found and can be restored"
    } else {
        "restored"
    };
    info(&format!("Cache {verb} from key: {found}"));
    Ok(())
}

fn save(is_standalone: bool) -> Result<()> {
    if !can_cache() {
        return Ok(());
    }
    let state = |name| {
        if is_standalone {
            String::new()
        } else {
            actions::state(name)
        }
    };
    let key = Some(state(PRIMARY_KEY)).filter(|it| !it.is_empty());
    let key = key.unwrap_or_else(|| actions::input("key"));
    if key.is_empty() {
        info("[warning]Key is not specified.");
        return Ok(());
    }
    if is_same_key(&key, &state(MATCHED_KEY)) {
        info(&format!(
            "Cache hit occurred on the primary key {key}, not saving cache."
        ));
        return Ok(());
    }
    actions::required_input("path")?;
    let paths = actions::input_lines("path");
    check_key(&key)?;
    if !is_allowed(false) {
        return Ok(());
    }

    let (start, base) = (Instant::now(), workspace()?);
    let directory = env::current_dir().context("no current directory")?;
    let roots = glob::resolve(&paths, &directory)?;
    if roots.is_empty() {
        bail!(
            "Path Validation Error: Path(s) specified in the action for caching do(es) not exist, hence no cache is being saved."
        );
    }
    for root in &roots {
        debug(|| format!("Matched: {}", root.display()));
    }
    let (service, version) = (
        Service::from_env()?,
        version(&paths, actions::input_bool("enableCrossOsArchive")),
    );
    let cancel = std::sync::atomic::AtomicBool::new(false);
    let (contents, reservation) = std::thread::scope(|scope| {
        let reserve = scope.spawn(|| {
            let result = service.reserve(&key, &version);
            if !matches!(result, Ok(Reservation::Granted(_))) {
                cancel.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            result
        });
        let contents = Contents::collect(&roots, &base, &cancel);
        let reservation = reserve
            .join()
            .unwrap_or_else(|_| Err(anyhow!("CreateCacheEntry: panicked")));
        (contents, reservation)
    });
    let url = match reservation? {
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
    let contents = contents?;
    let target = Target::new(url);
    let len = std::thread::scope(|scope| -> Result<u64> {
        let upload = std::cell::RefCell::new(Upload::new(scope, &target));
        let len = contents.pack(
            BLOCK_LEN,
            || upload.borrow().buffer(),
            |block, is_last| upload.borrow_mut().push(block, is_last),
        )?;
        upload.into_inner().finish()?;
        Ok(len)
    })?;
    service.finalize(&key, &version, len)?;
    info(&format!("Cache Size: ~{} MB ({len} B)", megabytes(len)));
    info(&summary("Cache saved successfully", len, start));
    info(&format!("Cache saved with key: {key}"));
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let mode = args.first().map(String::as_str).unwrap_or_default();
    let result = match mode {
        "restore" => restore(false),
        "restore-only" => restore(true),
        "save" | "save-only" => {
            // Saving never fails a job.
            if let Err(error) = save(mode == "save-only") {
                warning(&format!("Failed to save: {error:#}"));
            }
            Ok(())
        }
        "sccache-start" => sccache::start(),
        "sccache-serve" => sccache::serve_cli(&args[1..]),
        "sccache-stop" => {
            // Stopping and saving never fails a job.
            if let Err(error) = sccache::stop() {
                warning(&format!("Failed to save: {error:#}"));
            }
            Ok(())
        }
        "--version" => {
            println!("{}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        _ => Err(anyhow!(
            "usage: gh-cache restore|restore-only|save|save-only|sccache-start|sccache-stop"
        )),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            actions::error(&format!("{error:#}"));
            ExitCode::FAILURE
        }
    }
}
