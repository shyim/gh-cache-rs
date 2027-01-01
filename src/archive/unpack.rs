//! A stream to files. Threads decompress, one reads the headers, and threads write.

use std::fs::{self, File, FileTimes, OpenOptions};
use std::io::{self, ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Error, Result, anyhow, bail};
use bun_zstd_decoder::{
    ContentSize, Decoder, Output, SpareTables, Status, decompress_with, decompressed_size,
};
use crossbeam_channel::{Receiver, Sender, bounded};
use tar::{Archive, EntryType};

use super::cpus;
use super::frame::{CONTENT_LEN_MAX, MARKER_LEN, Marker};
use crate::download::Download;

/// Of what is handed from thread to thread.
const CHUNK_LEN: usize = 1 << 20;
const ENDS_EARLY: &str = "zstd: the archive ends early";

/// Something that is being decompressed. They are in order, even if they are not done in order.
type Chunk = Receiver<Result<Vec<u8>>>;

fn ready(chunk: Result<Vec<u8>>) -> Chunk {
    let (sender, receiver) = bounded(1);
    let _ = sender.send(chunk);
    receiver
}

/// Decompresses to a channel until the input ends, or nobody is interested.
fn decompress(
    download: &Download<'_>,
    chunks: &Sender<Chunk>,
    spare: &Receiver<Vec<u8>>,
) -> Result<()> {
    let first = download.next()?.unwrap_or_default();
    if Marker::parse(&first).is_some() {
        decompress_frames(download, first, chunks, spare)
    } else {
        decompress_stream(download, first, chunks, spare)
    }
}

/// What `actions/cache` has saved can only be decompressed from the start to the end.
fn decompress_stream(
    download: &Download<'_>,
    first: Vec<u8>,
    chunks: &Sender<Chunk>,
    spare: &Receiver<Vec<u8>>,
) -> Result<()> {
    let buffer = || {
        let mut buffer = spare.try_recv().unwrap_or_default();
        buffer.clear();
        buffer.reserve_exact(CHUNK_LEN);
        buffer
    };
    let (mut decoder, mut chunk) = (Decoder::new(), buffer());
    let mut segment = first;
    loop {
        let mut input = &segment[..];
        let mut is_complete;
        loop {
            let room = CHUNK_LEN - chunk.len();
            let (read, status) = decoder.step(input, &mut Output::spare_capacity(&mut chunk, room));
            let status = status.map_err(|it| anyhow!("zstd: {it:?}"))?;
            input = &input[read..];
            is_complete = status == Status::Complete;
            if chunk.len() == CHUNK_LEN {
                let chunk = std::mem::replace(&mut chunk, buffer());
                if chunks.send(ready(Ok(chunk))).is_err() {
                    return Ok(());
                }
            } else if input.is_empty() {
                break;
            }
        }
        download.recycle(segment);
        segment = match download.next()? {
            Some(it) => it,
            None if is_complete => break,
            None => bail!("{ENDS_EARLY}"),
        };
    }
    let _ = chunks.send(ready(Ok(chunk)));
    Ok(())
}

/// The download as a whole, whatever the segments are.
struct Input<'a> {
    download: &'a Download<'a>,
    segment: Vec<u8>,
    position: usize,
}

impl Input<'_> {
    fn read(&mut self, mut len: usize, out: &mut Vec<u8>) -> Result<()> {
        while len > 0 {
            if self.position == self.segment.len() {
                let next = self.download.next()?.context(ENDS_EARLY)?;
                self.download
                    .recycle(std::mem::replace(&mut self.segment, next));
                self.position = 0;
            }
            let rest = &self.segment[self.position..];
            let now = &rest[..len.min(rest.len())];
            out.extend_from_slice(now);
            self.position += now.len();
            len -= now.len();
        }
        Ok(())
    }
}

fn decompress_frame(tables: &mut SpareTables, frame: &[u8], mut out: Vec<u8>) -> Result<Vec<u8>> {
    let ContentSize::Known(len @ ..=CONTENT_LEN_MAX) = decompressed_size(frame) else {
        bail!("zstd: a frame does not tell its length");
    };
    let len = len as usize;
    out.clear();
    out.reserve(len);
    decompress_with(
        tables,
        frame,
        &mut Output::spare_capacity(&mut out, len),
        None,
    )
    .map_err(|it| anyhow!("zstd: {it:?}"))?;
    Ok(out)
}

/// What we have saved is in frames, one for each thread at a time.
fn decompress_frames<'a>(
    download: &'a Download<'a>,
    first: Vec<u8>,
    chunks: &Sender<Chunk>,
    spare: &Receiver<Vec<u8>>,
) -> Result<()> {
    let workers = frame_workers().min(download.len.div_ceil(1 << 20) as usize);
    // Nothing waits here but the next one: `chunks` is what bounds the memory.
    let (jobs, todo) = bounded::<(Vec<u8>, Sender<Result<Vec<u8>>>)>(1);
    let (give_back, spare_frames) = bounded::<Vec<u8>>(workers + 2);
    // `move`, as `jobs` has to be gone before the threads are waited for. They end with it.
    std::thread::scope(move |scope| {
        for _ in 0..workers {
            let (todo, give_back) = (todo.clone(), give_back.clone());
            scope.spawn(move || {
                let mut tables = SpareTables::default();
                for (frame, chunk) in todo {
                    let buffer = spare.try_recv().unwrap_or_default();
                    let _ = chunk.send(decompress_frame(&mut tables, &frame, buffer));
                    let _ = give_back.try_send(frame);
                }
            });
        }

        let mut input = Input {
            download,
            segment: first,
            position: 0,
        };
        let mut marker = Vec::with_capacity(MARKER_LEN);
        loop {
            marker.clear();
            input.read(MARKER_LEN, &mut marker)?;
            let Marker { len, is_last } =
                Marker::parse(&marker).context("zstd: a frame is missing")?;
            // Frames are never much larger than their content.
            if u64::from(len) > 2 * CONTENT_LEN_MAX {
                bail!("zstd: a frame is too long");
            }
            let mut frame = spare_frames.try_recv().unwrap_or_default();
            frame.clear();
            frame.reserve(len as usize);
            input.read(len as usize, &mut frame)?;

            let (sender, chunk) = bounded(1);
            if chunks.send(chunk).is_err() || jobs.send((frame, sender)).is_err() {
                return Ok(());
            }
            if is_last {
                return Ok(());
            }
        }
    })
}

fn frame_workers() -> usize {
    cpus().min(16)
}

struct Chunks {
    receiver: Receiver<Chunk>,
    give_back: Sender<Vec<u8>>,
    chunk: Vec<u8>,
    position: usize,
}

impl Read for Chunks {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        while self.position == self.chunk.len() {
            let Ok(chunk) = self.receiver.recv() else {
                return Ok(0);
            };
            let chunk = chunk.recv().map_err(io::Error::other)?;
            let chunk = chunk.map_err(io::Error::other)?;
            self.position = 0;
            let _ = self
                .give_back
                .try_send(std::mem::replace(&mut self.chunk, chunk));
        }
        let bytes = &self.chunk[self.position..];
        let len = bytes.len().min(out.len());
        out[..len].copy_from_slice(&bytes[..len]);
        self.position += len;
        Ok(len)
    }
}

// Windows knows neither modes nor owners.
#[cfg_attr(windows, allow(dead_code))]
#[derive(Clone, Copy)]
struct Attributes {
    mode: u32,
    modified: (i64, u32),
    owner: (u32, u32),
}

impl Attributes {
    fn times(self) -> FileTimes {
        let (seconds, nanos) = self.modified;
        let whole = Duration::from_secs(seconds.unsigned_abs());
        let time = if seconds < 0 {
            UNIX_EPOCH.checked_sub(whole)
        } else {
            UNIX_EPOCH.checked_add(whole)
        };
        let time = time.and_then(|it| it.checked_add(Duration::from_nanos(nanos.into())));
        time.map_or(FileTimes::new(), |it: SystemTime| {
            FileTimes::new().set_modified(it)
        })
    }
}

/// What tar takes into account when it is not told otherwise.
#[cfg_attr(windows, allow(dead_code))]
#[derive(Clone, Copy)]
struct Identity {
    /// Keeps owners and all bits of the mode.
    is_root: bool,
    umask: u32,
}

impl Identity {
    #[cfg(unix)]
    fn current() -> Self {
        // SAFETY: these cannot fail. The mask is only seen changed by threads that make files at this moment, and there are none yet.
        unsafe {
            let umask = libc::umask(0o022);
            libc::umask(umask);
            Self {
                is_root: libc::geteuid() == 0,
                umask: umask as u32,
            }
        }
    }

    #[cfg(not(unix))]
    fn current() -> Self {
        Self {
            is_root: false,
            umask: 0,
        }
    }

    #[cfg_attr(windows, allow(dead_code))]
    fn mode(self, attributes: Attributes) -> u32 {
        if self.is_root {
            attributes.mode & 0o7777
        } else {
            attributes.mode & 0o777 & !self.umask
        }
    }
}

/// Removes what is in the way of a new file or link.
fn clear_way(path: &Path) -> io::Result<()> {
    let result = match fs::symlink_metadata(path) {
        // Only if it is empty.
        Ok(metadata) if metadata.is_dir() => fs::remove_dir(path),
        Ok(_) => fs::remove_file(path),
        Err(error) => Err(error),
    };
    match result {
        Err(error) if error.kind() != ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// Tries again once what is missing is there, and what is in the way is not.
fn make<T>(path: &Path, mut run: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    const ATTEMPTS: usize = 8;
    for _ in 0..ATTEMPTS {
        match run() {
            Err(error) if error.kind() == ErrorKind::NotFound => {
                fs::create_dir_all(path.parent().ok_or(error)?)?;
            }
            Err(error) if error.kind() == ErrorKind::AlreadyExists => clear_way(path)?,
            result => return result,
        }
    }
    run()
}

fn create(path: &Path, attributes: Attributes) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // The system applies the umask.
        options.mode(attributes.mode & 0o777);
    }
    #[cfg(not(unix))]
    let _ = attributes;
    make(path, || options.open(path))
}

fn finish(file: &File, attributes: Attributes, identity: Identity) -> io::Result<()> {
    #[cfg(unix)]
    if identity.is_root {
        use std::os::unix::fs::PermissionsExt;
        // This takes away some bits of the mode, so it comes first.
        std::os::unix::fs::fchown(file, Some(attributes.owner.0), Some(attributes.owner.1))?;
        file.set_permissions(fs::Permissions::from_mode(identity.mode(attributes)))?;
    }
    #[cfg(not(unix))]
    let _ = identity;
    file.set_times(attributes.times())
}

#[cfg(unix)]
fn write_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, bytes, offset)
}

#[cfg(windows)]
fn write_at(file: &File, mut bytes: &[u8], mut offset: u64) -> io::Result<()> {
    while !bytes.is_empty() {
        let written = std::os::windows::fs::FileExt::seek_write(file, bytes, offset)?;
        if written == 0 {
            return Err(ErrorKind::WriteZero.into());
        }
        (bytes, offset) = (&bytes[written..], offset + written as u64);
    }
    Ok(())
}

/// A file that several threads write to.
struct Large {
    path: PathBuf,
    file: File,
    attributes: Attributes,
    chunks_left: AtomicUsize,
}

impl Drop for Large {
    fn drop(&mut self) {
        // Nobody should take a part of a file for the whole.
        if self.chunks_left.load(Ordering::Acquire) != 0 {
            let _ = fs::remove_file(&self.path);
        }
    }
}

enum Job {
    Small {
        path: PathBuf,
        bytes: Vec<u8>,
        attributes: Attributes,
    },
    Chunk {
        file: Arc<Large>,
        offset: u64,
        bytes: Vec<u8>,
    },
}

impl Job {
    fn run(&self, identity: Identity) -> Result<()> {
        match self {
            Self::Small {
                path,
                bytes,
                attributes,
            } => create(path, *attributes)
                .and_then(|file| {
                    write_at(&file, bytes, 0)?;
                    finish(&file, *attributes, identity)
                })
                .with_context(|| path.display().to_string()),
            Self::Chunk {
                file,
                offset,
                bytes,
            } => {
                let context = || file.path.display().to_string();
                write_at(&file.file, bytes, *offset).with_context(context)?;
                if file.chunks_left.fetch_sub(1, Ordering::AcqRel) == 1 {
                    finish(&file.file, file.attributes, identity).with_context(context)?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Default)]
struct Failure {
    has_happened: AtomicBool,
    error: Mutex<Option<Error>>,
}

impl Failure {
    fn note(&self, error: Error) {
        self.error.lock().unwrap().get_or_insert(error);
        self.has_happened.store(true, Ordering::Release);
    }
}

fn path_of(mut name: &[u8], base: &Path) -> Result<PathBuf> {
    // Directories have a slash at the end. With it, the system would follow a link of that name.
    while let [rest @ .., b'/'] = name
        && !rest.is_empty()
    {
        name = rest;
    }
    #[cfg(unix)]
    let name = {
        use std::os::unix::ffi::OsStrExt;
        Path::new(std::ffi::OsStr::from_bytes(name))
    };
    #[cfg(not(unix))]
    let name = Path::new(std::str::from_utf8(name).context("a name is not UTF-8")?);
    // As with `tar -P`, absolute names and `..` lead out of `base`. Home directories are cached like that.
    Ok(base.join(name))
}

#[cfg(unix)]
fn symlink(target: &[u8], path: &Path) -> io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let target = std::ffi::OsStr::from_bytes(target);
    make(path, || std::os::unix::fs::symlink(target, path))
}

#[cfg(windows)]
fn symlink(target: &[u8], path: &Path) -> io::Result<()> {
    let target = PathBuf::from(String::from_utf8_lossy(target).replace('/', "\\"));
    let is_directory = path
        .parent()
        .is_some_and(|parent| parent.join(&target).is_dir());
    make(path, || {
        if is_directory {
            std::os::windows::fs::symlink_dir(&target, path)
        } else {
            std::os::windows::fs::symlink_file(&target, path)
        }
    })
}

fn make_link(target: &[u8], path: &Path, attributes: Attributes, identity: Identity) -> Result<()> {
    let result = symlink(target, path).and_then(|()| {
        #[cfg(unix)]
        if identity.is_root {
            let (user, group) = attributes.owner;
            std::os::unix::fs::lchown(path, Some(user), Some(group))?;
        }
        #[cfg(not(unix))]
        let _ = identity;
        fs::set_times_nofollow(path, attributes.times())
    });
    result.with_context(|| path.display().to_string())
}

fn parse_time(text: &str) -> Option<(i64, u32)> {
    let (seconds, fraction) = text.split_once('.').unwrap_or((text, ""));
    let seconds: i64 = seconds.parse().ok()?;
    let digits: String = fraction
        .chars()
        .chain("000000000".chars())
        .take(9)
        .collect();
    let nanos: u32 = digits.parse().ok()?;
    Some(match (text.starts_with('-'), nanos) {
        (true, 1..) => (seconds - 1, 1_000_000_000 - nanos),
        _ => (seconds, nanos),
    })
}

fn attributes_of<R: Read>(entry: &mut tar::Entry<'_, R>) -> Result<Attributes> {
    let header = entry.header();
    let mut attributes = Attributes {
        mode: header.mode()?,
        modified: (header.mtime()? as i64, 0),
        owner: (header.uid()? as u32, header.gid()? as u32),
    };
    if let Some(extensions) = entry.pax_extensions()? {
        for extension in extensions {
            let extension = extension?;
            let value = extension.value().unwrap_or_default();
            match extension.key() {
                Ok("mtime") => {
                    attributes.modified = parse_time(value).unwrap_or(attributes.modified)
                }
                Ok("uid") => attributes.owner.0 = value.parse().unwrap_or(attributes.owner.0),
                Ok("gid") => attributes.owner.1 = value.parse().unwrap_or(attributes.owner.1),
                _ => {}
            }
        }
    }
    Ok(attributes)
}

/// What bsdtar keeps extended attributes in. Only macOS would know what to do with them.
fn is_apple_double(path: &Path) -> bool {
    cfg!(target_os = "macos")
        && (path.file_name()).is_some_and(|it| it.as_encoded_bytes().starts_with(b"._"))
}

/// Reads the archive, and hands the files to those who write them.
fn read_entries(
    chunks: Chunks,
    base: &Path,
    identity: Identity,
    jobs: &Sender<Job>,
    failure: &Failure,
) -> Result<Vec<Late>> {
    let mut archive = Archive::new(chunks);
    let mut late = Vec::new();
    for entry in archive.entries()? {
        if failure.has_happened.load(Ordering::Acquire) {
            break;
        }
        let mut entry = entry?;
        let path = path_of(&entry.path_bytes(), base)?;
        if is_apple_double(&path) {
            continue;
        }
        let attributes = attributes_of(&mut entry)?;
        let target = entry.link_name_bytes().map(|it| it.into_owned());
        let target = || target.with_context(|| format!("{}: a link to nowhere", path.display()));
        match entry.header().entry_type() {
            EntryType::Directory => {
                make_directory(&path).with_context(|| path.display().to_string())?;
                late.push(Late::Directory(path, attributes));
            }
            EntryType::Symlink if cfg!(unix) => make_link(&target()?, &path, attributes, identity)?,
            // Windows wants to know what the target is.
            EntryType::Symlink => late.push(Late::Symlink(target()?, path, attributes)),
            EntryType::Link => late.push(Late::Hardlink(path_of(&target()?, base)?, path)),
            EntryType::Regular | EntryType::Continuous | EntryType::GNUSparse => {
                let len = entry.size();
                if !send_file(&mut entry, len, path, attributes, jobs)? {
                    break;
                }
            }
            kind => crate::actions::debug(|| format!("{}: skipped, {kind:?}", path.display())),
        }
    }
    Ok(late)
}

/// Returns whether anybody is there to take it.
fn send_file(
    entry: &mut impl Read,
    len: u64,
    path: PathBuf,
    attributes: Attributes,
    jobs: &Sender<Job>,
) -> Result<bool> {
    let mut next = |len: u64| -> Result<Vec<u8>> {
        let mut bytes = Vec::with_capacity(len as usize);
        entry.take(len).read_to_end(&mut bytes)?;
        if bytes.len() as u64 != len {
            bail!("the archive ends early");
        }
        Ok(bytes)
    };
    if len <= CHUNK_LEN as u64 {
        let bytes = next(len)?;
        return Ok(jobs
            .send(Job::Small {
                path,
                bytes,
                attributes,
            })
            .is_ok());
    }
    let file = create(&path, attributes).with_context(|| path.display().to_string())?;
    let file = Arc::new(Large {
        path,
        file,
        attributes,
        chunks_left: AtomicUsize::new(len.div_ceil(CHUNK_LEN as u64) as usize),
    });
    for offset in (0..len).step_by(CHUNK_LEN) {
        let bytes = next((len - offset).min(CHUNK_LEN as u64))?;
        let file = Arc::clone(&file);
        if jobs
            .send(Job::Chunk {
                file,
                offset,
                bytes,
            })
            .is_err()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A link to a directory will do.
fn make_directory(path: &Path) -> io::Result<()> {
    make(path, || match fs::create_dir(path) {
        Err(error) if error.kind() == ErrorKind::AlreadyExists && path.is_dir() => {
            let_in(path);
            Ok(())
        }
        result => result,
    })
}

/// Files can only go into a directory that is writable. It gets its own mode at the end.
#[cfg(unix)]
fn let_in(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    const ALL: u32 = 0o700;
    if let Ok(metadata) = fs::metadata(path)
        && metadata.permissions().mode() & ALL != ALL
    {
        let mode = metadata.permissions().mode() | ALL;
        // If it is not ours, making the files tells what is wrong.
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(mode & 0o7777));
    }
}

#[cfg(not(unix))]
fn let_in(_: &Path) {}

/// What has to wait until the files are there.
enum Late {
    Hardlink(PathBuf, PathBuf),
    Symlink(Vec<u8>, PathBuf, Attributes),
    /// It may not be writable, and its time changes with each new file.
    Directory(PathBuf, Attributes),
}

fn finish_late(late: &[Late], identity: Identity) -> Result<()> {
    for it in late {
        match it {
            Late::Hardlink(target, path) if target != path => {
                make(path, || match fs::hard_link(target, path) {
                    // Without this, a missing target would be looked for again and again.
                    Err(error) if error.kind() == ErrorKind::NotFound && !target.exists() => Err(
                        io::Error::other(format!("no {} to link to", target.display())),
                    ),
                    result => result,
                })
                .with_context(|| path.display().to_string())?;
            }
            Late::Symlink(target, path, attributes) => {
                make_link(target, path, *attributes, identity)?;
            }
            _ => {}
        }
    }
    // Those further down come first, while they can still be reached.
    for it in late.iter().rev() {
        let Late::Directory(path, attributes) = it else {
            continue;
        };
        finish_directory(path, *attributes, identity)
            .with_context(|| path.display().to_string())?;
    }
    Ok(())
}

fn finish_directory(path: &Path, attributes: Attributes, identity: Identity) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        // Like the home directory of somebody else, which was there before.
        let user = fs::metadata(path)?.uid();
        // SAFETY: it cannot fail.
        if !identity.is_root && user != unsafe { libc::geteuid() } {
            return Ok(());
        }
        if identity.is_root {
            std::os::unix::fs::chown(path, Some(attributes.owner.0), Some(attributes.owner.1))?;
        }
        fs::set_permissions(path, fs::Permissions::from_mode(identity.mode(attributes)))?;
    }
    #[cfg(not(unix))]
    let _ = identity;
    fs::set_times(path, attributes.times())
}

pub fn unpack(download: &Download<'_>, base: &Path) -> Result<()> {
    let identity = Identity::current();
    fs::create_dir_all(base)?;
    let writers = (2 * cpus()).clamp(4, 16);
    let failure = Failure::default();

    let late = std::thread::scope(|scope| {
        let _guard = download.stop_on_drop();
        for _ in 0..download.connections() {
            scope.spawn(|| download.run());
        }
        let (chunks, receiver) = bounded(frame_workers() + 2);
        let (give_back, spare) = bounded(frame_workers() + 2);
        scope.spawn(move || {
            if let Err(error) = decompress(download, &chunks, &spare) {
                let _ = chunks.send(ready(Err(error)));
            }
        });
        let (jobs, todo) = bounded::<Job>(64);
        for _ in 0..writers {
            let (todo, failure) = (todo.clone(), &failure);
            scope.spawn(move || {
                for job in todo {
                    if !failure.has_happened.load(Ordering::Acquire)
                        && let Err(error) = job.run(identity)
                    {
                        failure.note(error);
                    }
                }
            });
        }
        let chunks = Chunks {
            receiver,
            give_back,
            chunk: Vec::new(),
            position: 0,
        };
        read_entries(chunks, base, identity, &jobs, &failure)
    })?;
    if let Some(error) = failure.error.lock().unwrap().take() {
        return Err(error);
    }
    finish_late(&late, identity)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_times() {
        assert_eq!(parse_time("12"), Some((12, 0)));
        assert_eq!(parse_time("12.5"), Some((12, 500_000_000)));
        assert_eq!(parse_time("12.0000000019"), Some((12, 1)));
        assert_eq!(parse_time("-1.25"), Some((-2, 750_000_000)));
        assert_eq!(parse_time("x"), None);
    }
}
