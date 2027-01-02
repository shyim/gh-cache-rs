//! A stream to files. Threads decompress, one reads headers zero-copy, and threads write in batches.

use std::fs::{self, File, FileTimes, OpenOptions};
use std::io::{self, ErrorKind};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Error, Result, anyhow, bail};
use bun_zstd_decoder::{
    ContentSize, Decoder, Output, SpareTables, Status, decompress_with, decompressed_size,
};
use crossbeam_channel::{Receiver, Sender, bounded};

use super::cpus;
use super::frame::{CONTENT_LEN_MAX, MARKER_LEN, Marker};
use crate::download::Download;

/// Size of stream chunks and large-file write chunks.
const CHUNK_LEN: usize = 1 << 20;
const TAR_BLOCK: usize = 512;
const BATCH_MAX_ITEMS: usize = 32;
const BATCH_MAX_BYTES: usize = 256 << 10;
const ENDS_EARLY: &str = "zstd: the archive ends early";

/// A decompressed buffer that automatically returns to the pool when all readers/writers drop it.
struct PooledBuf {
    data: Vec<u8>,
    pool: Sender<Vec<u8>>,
}

impl Drop for PooledBuf {
    fn drop(&mut self) {
        let data = std::mem::take(&mut self.data);
        if data.capacity() > 0 {
            let _ = self.pool.try_send(data);
        }
    }
}

/// File bytes either borrowed zero-copy from a decompressed frame or owned when spanning frames.
enum Payload {
    Slice {
        buf: Arc<PooledBuf>,
        range: Range<usize>,
    },
    Owned(Vec<u8>),
}

impl Payload {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Slice { buf, range } => &buf.data[range.clone()],
            Self::Owned(bytes) => bytes,
        }
    }
}

/// Something that is being decompressed. They are in order, even if they are not done in order.
type Chunk = Receiver<Result<Arc<PooledBuf>>>;

fn ready(chunk: Result<Arc<PooledBuf>>) -> Chunk {
    let (sender, receiver) = bounded(1);
    let _ = sender.send(chunk);
    receiver
}

/// Decompresses to a channel until the input ends, or nobody is interested.
fn decompress(
    download: &Download<'_>,
    chunks: &Sender<Chunk>,
    give_back: &Sender<Vec<u8>>,
    spare: &Receiver<Vec<u8>>,
) -> Result<()> {
    let first = download.next()?.unwrap_or_default();
    if Marker::parse(&first).is_some() {
        decompress_frames(download, first, chunks, give_back, spare)
    } else {
        decompress_stream(download, first, chunks, give_back, spare)
    }
}

/// What `actions/cache` has saved can only be decompressed from the start to the end.
fn decompress_stream(
    download: &Download<'_>,
    first: Vec<u8>,
    chunks: &Sender<Chunk>,
    give_back: &Sender<Vec<u8>>,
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
                let filled = std::mem::replace(&mut chunk, buffer());
                let pooled = Arc::new(PooledBuf {
                    data: filled,
                    pool: give_back.clone(),
                });
                if chunks.send(ready(Ok(pooled))).is_err() {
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
    if !chunk.is_empty() {
        let pooled = Arc::new(PooledBuf {
            data: chunk,
            pool: give_back.clone(),
        });
        let _ = chunks.send(ready(Ok(pooled)));
    }
    Ok(())
}

/// A downloaded segment recycled to `download` once all compressed frames sliced from it drop.
struct DownloadBuf<'a> {
    data: Vec<u8>,
    download: &'a Download<'a>,
}

impl Drop for DownloadBuf<'_> {
    fn drop(&mut self) {
        let data = std::mem::take(&mut self.data);
        if data.capacity() > 0 {
            self.download.recycle(data);
        }
    }
}

enum CompressedFrame<'a> {
    Slice {
        buf: Arc<DownloadBuf<'a>>,
        range: Range<usize>,
    },
    Owned {
        data: Vec<u8>,
        pool: Sender<Vec<u8>>,
    },
}

impl CompressedFrame<'_> {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Slice { buf, range } => &buf.data[range.clone()],
            Self::Owned { data, .. } => data,
        }
    }
}

impl Drop for CompressedFrame<'_> {
    fn drop(&mut self) {
        if let Self::Owned { data, pool } = self {
            let buf = std::mem::take(data);
            if buf.capacity() > 0 {
                let _ = pool.try_send(buf);
            }
        }
    }
}

/// The download as a whole, whatever the segments are.
struct Input<'a> {
    download: &'a Download<'a>,
    segment: Arc<DownloadBuf<'a>>,
    position: usize,
}

impl<'a> Input<'a> {
    fn advance(&mut self) -> Result<()> {
        let next = self.download.next()?.context(ENDS_EARLY)?;
        self.segment = Arc::new(DownloadBuf {
            data: next,
            download: self.download,
        });
        self.position = 0;
        Ok(())
    }

    fn read_exact(&mut self, mut out: &mut [u8]) -> Result<()> {
        while !out.is_empty() {
            if self.position == self.segment.data.len() {
                self.advance()?;
            }
            let rest = &self.segment.data[self.position..];
            let len = out.len().min(rest.len());
            out[..len].copy_from_slice(&rest[..len]);
            self.position += len;
            out = &mut out[len..];
        }
        Ok(())
    }

    fn read_frame(
        &mut self,
        len: usize,
        spare_frames: &Receiver<Vec<u8>>,
        give_back: &Sender<Vec<u8>>,
    ) -> Result<CompressedFrame<'a>> {
        if self.position == self.segment.data.len() && len > 0 {
            self.advance()?;
        }
        if self.position + len <= self.segment.data.len() {
            let range = self.position..self.position + len;
            self.position += len;
            return Ok(CompressedFrame::Slice {
                buf: Arc::clone(&self.segment),
                range,
            });
        }
        let mut frame = spare_frames.try_recv().unwrap_or_default();
        frame.clear();
        frame.reserve(len);
        let mut remaining = len;
        while remaining > 0 {
            if self.position == self.segment.data.len() {
                self.advance()?;
            }
            let rest = &self.segment.data[self.position..];
            let now = &rest[..remaining.min(rest.len())];
            frame.extend_from_slice(now);
            self.position += now.len();
            remaining -= now.len();
        }
        Ok(CompressedFrame::Owned {
            data: frame,
            pool: give_back.clone(),
        })
    }
}

fn decompress_frame(
    tables: &mut SpareTables,
    frame: &[u8],
    mut out: Vec<u8>,
    pool: &Sender<Vec<u8>>,
) -> Result<Arc<PooledBuf>> {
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
    Ok(Arc::new(PooledBuf {
        data: out,
        pool: pool.clone(),
    }))
}

/// What we have saved is in frames, one for each thread at a time.
fn decompress_frames<'a>(
    download: &'a Download<'a>,
    first: Vec<u8>,
    chunks: &Sender<Chunk>,
    give_back_out: &Sender<Vec<u8>>,
    spare_out: &Receiver<Vec<u8>>,
) -> Result<()> {
    let workers = frame_workers().min(download.len.div_ceil(1 << 20).max(1) as usize);
    // Nothing waits here but the next one: `chunks` is what bounds the memory.
    let (jobs, todo) = bounded::<(CompressedFrame<'a>, Sender<Result<Arc<PooledBuf>>>)>(1);
    let (give_back_frames, spare_frames) = bounded::<Vec<u8>>(workers + 2);
    // `move`, as `jobs` has to be gone before the threads are waited for. They end with it.
    std::thread::scope(move |scope| {
        for _ in 0..workers {
            let todo = todo.clone();
            scope.spawn(move || {
                let mut tables = SpareTables::default();
                for (frame, chunk) in todo {
                    let buffer = spare_out.try_recv().unwrap_or_default();
                    let result =
                        decompress_frame(&mut tables, frame.as_slice(), buffer, give_back_out);
                    drop(frame);
                    let _ = chunk.send(result);
                }
            });
        }

        let mut input = Input {
            download,
            segment: Arc::new(DownloadBuf {
                data: first,
                download,
            }),
            position: 0,
        };
        let mut marker = [0u8; MARKER_LEN];
        loop {
            input.read_exact(&mut marker)?;
            let Marker { len, is_last } =
                Marker::parse(&marker).context("zstd: a frame is missing")?;
            // Frames are never much larger than their content.
            if u64::from(len) > 2 * CONTENT_LEN_MAX {
                bail!("zstd: a frame is too long");
            }
            let frame = input.read_frame(len as usize, &spare_frames, &give_back_frames)?;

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

/// Zero-copy stream over ordered decompressed frames.
struct ChunkStream {
    receiver: Receiver<Chunk>,
    current: Option<Arc<PooledBuf>>,
    position: usize,
}

impl ChunkStream {
    fn new(receiver: Receiver<Chunk>) -> Self {
        Self {
            receiver,
            current: None,
            position: 0,
        }
    }

    fn ensure(&mut self) -> Result<bool> {
        loop {
            if let Some(buf) = &self.current
                && self.position < buf.data.len()
            {
                return Ok(true);
            }
            self.current = None;
            self.position = 0;
            let Ok(chunk) = self.receiver.recv() else {
                return Ok(false);
            };
            let chunk = chunk.recv().map_err(|err| anyhow!("{err}"))??;
            if !chunk.data.is_empty() {
                self.current = Some(chunk);
                return Ok(true);
            }
        }
    }

    fn read_block(&mut self) -> Result<Option<[u8; TAR_BLOCK]>> {
        if !self.ensure()? {
            return Ok(None);
        }
        let mut block = [0u8; TAR_BLOCK];
        let mut filled = 0;
        while filled < TAR_BLOCK {
            if !self.ensure()? {
                bail!("the archive ends early");
            }
            let cur = self.current.as_ref().unwrap();
            let rest = &cur.data[self.position..];
            let take = (TAR_BLOCK - filled).min(rest.len());
            block[filled..filled + take].copy_from_slice(&rest[..take]);
            self.position += take;
            filled += take;
        }
        Ok(Some(block))
    }

    fn read_exact_vec(&mut self, len: usize, out: &mut Vec<u8>) -> Result<()> {
        out.clear();
        out.reserve(len);
        let mut remaining = len;
        while remaining > 0 {
            if !self.ensure()? {
                bail!("the archive ends early");
            }
            let cur = self.current.as_ref().unwrap();
            let rest = &cur.data[self.position..];
            let take = remaining.min(rest.len());
            out.extend_from_slice(&rest[..take]);
            self.position += take;
            remaining -= take;
        }
        Ok(())
    }

    fn read_payload(&mut self, len: usize) -> Result<Payload> {
        if len == 0 {
            return Ok(Payload::Owned(Vec::new()));
        }
        if !self.ensure()? {
            bail!("the archive ends early");
        }
        let cur = self.current.as_ref().unwrap();
        if self.position + len <= cur.data.len() {
            let range = self.position..self.position + len;
            self.position += len;
            return Ok(Payload::Slice {
                buf: Arc::clone(cur),
                range,
            });
        }
        let mut bytes = Vec::with_capacity(len);
        self.read_exact_vec(len, &mut bytes)?;
        Ok(Payload::Owned(bytes))
    }

    fn skip(&mut self, mut len: u64) -> Result<()> {
        while len > 0 {
            if !self.ensure()? {
                bail!("the archive ends early");
            }
            let cur = self.current.as_ref().unwrap();
            let avail = (cur.data.len() - self.position) as u64;
            let take = len.min(avail);
            self.position += take as usize;
            len -= take;
        }
        Ok(())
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
    uid: u32,
    umask: u32,
}

impl Identity {
    #[cfg(unix)]
    fn current() -> Self {
        // SAFETY: these cannot fail. The mask is only seen changed by threads that make files at this moment, and there are none yet.
        unsafe {
            let umask = libc::umask(0o022);
            libc::umask(umask);
            let uid = libc::geteuid();
            Self {
                is_root: uid == 0,
                uid,
                umask: umask as u32,
            }
        }
    }

    #[cfg(not(unix))]
    fn current() -> Self {
        Self {
            is_root: false,
            uid: 0,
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

    #[cfg(unix)]
    fn default_dir_mode(self) -> u32 {
        0o777 & !self.umask
    }
}

/// Caches the most recently opened parent directory fd per writer thread so sibling files use `openat`.
#[cfg(unix)]
#[derive(Default)]
struct WriterDirCache {
    dir: PathBuf,
    fd: Option<std::os::unix::io::OwnedFd>,
}

#[cfg(unix)]
impl WriterDirCache {
    fn create(&mut self, path: &Path, attributes: Attributes) -> io::Result<File> {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::io::{AsRawFd, FromRawFd};

        if let (Some(parent), Some(name)) = (path.parent(), path.file_name())
            && !parent.as_os_str().is_empty()
        {
            if self.fd.is_none() || self.dir.as_os_str() != parent.as_os_str() {
                self.fd = openat_cpath(
                    libc::AT_FDCWD,
                    parent.as_os_str().as_bytes(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
                    0,
                )
                .ok()
                .map(|fd| {
                    // SAFETY: `fd` was just returned by `openat`.
                    unsafe { std::os::unix::io::OwnedFd::from_raw_fd(fd) }
                });
                if self.fd.is_some() {
                    self.dir.clear();
                    self.dir.push(parent);
                }
            }
            if let Some(dir_fd) = &self.fd {
                match openat_cpath(
                    dir_fd.as_raw_fd(),
                    name.as_bytes(),
                    libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC,
                    (attributes.mode & 0o777) as libc::mode_t,
                ) {
                    Ok(fd) => {
                        // SAFETY: `fd` was just returned by `openat`.
                        return Ok(unsafe { File::from_raw_fd(fd) });
                    }
                    Err(err)
                        if err.kind() == ErrorKind::AlreadyExists
                            || err.kind() == ErrorKind::NotFound =>
                    {
                        self.fd = None;
                    }
                    Err(err) => return Err(err),
                }
            }
        }
        create(path, attributes)
    }
}

#[cfg(unix)]
fn openat_cpath(
    dirfd: libc::c_int,
    bytes: &[u8],
    flags: libc::c_int,
    mode: libc::mode_t,
) -> io::Result<libc::c_int> {
    if bytes.contains(&0) {
        return Err(io::Error::from(ErrorKind::InvalidInput));
    }
    let mut stack = [0u8; 512];
    let heap;
    let ptr = if bytes.len() < stack.len() {
        stack[..bytes.len()].copy_from_slice(bytes);
        stack[bytes.len()] = 0;
        stack.as_ptr().cast::<libc::c_char>()
    } else {
        let mut buf = Vec::with_capacity(bytes.len() + 1);
        buf.extend_from_slice(bytes);
        buf.push(0);
        heap = buf;
        heap.as_ptr().cast::<libc::c_char>()
    };
    // SAFETY: `ptr` is NUL-terminated; `mode` is promoted to `c_uint` for variadic `openat` on platforms where `mode_t` is narrower (e.g. macOS).
    let fd = unsafe { libc::openat(dirfd, ptr, flags, libc::c_uint::from(mode)) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(fd)
}

#[cfg(not(unix))]
#[derive(Default)]
struct WriterDirCache;

#[cfg(not(unix))]
impl WriterDirCache {
    fn create(&mut self, path: &Path, attributes: Attributes) -> io::Result<File> {
        create(path, attributes)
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

#[cfg(target_os = "linux")]
fn preallocate(file: &File, len: u64) {
    use std::os::unix::io::AsRawFd;
    if let Ok(len) = libc::off_t::try_from(len) {
        // SAFETY: `file` is open and valid; `FALLOC_FL_KEEP_SIZE` reserves extents without changing size.
        unsafe {
            let _ = libc::fallocate(file.as_raw_fd(), libc::FALLOC_FL_KEEP_SIZE, 0, len);
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn preallocate(_: &File, _: u64) {}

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

enum SmallOp {
    File {
        path: PathBuf,
        payload: Payload,
        attributes: Attributes,
    },
    #[cfg(unix)]
    Symlink {
        target: Vec<u8>,
        path: PathBuf,
        attributes: Attributes,
    },
}

enum Job {
    Batch(Vec<SmallOp>),
    Chunk {
        file: Arc<Large>,
        offset: u64,
        payload: Payload,
    },
}

impl Job {
    fn run(&self, identity: Identity, dirs: &mut WriterDirCache) -> Result<()> {
        match self {
            Self::Batch(ops) => {
                for op in ops {
                    match op {
                        SmallOp::File {
                            path,
                            payload,
                            attributes,
                        } => dirs
                            .create(path, *attributes)
                            .and_then(|file| {
                                let bytes = payload.as_slice();
                                if !bytes.is_empty() {
                                    write_at(&file, bytes, 0)?;
                                }
                                finish(&file, *attributes, identity)
                            })
                            .with_context(|| path.display().to_string())?,
                        #[cfg(unix)]
                        SmallOp::Symlink {
                            target,
                            path,
                            attributes,
                        } => make_link(target, path, *attributes, identity)?,
                    }
                }
                Ok(())
            }
            Self::Chunk {
                file,
                offset,
                payload,
            } => {
                let context = || file.path.display().to_string();
                write_at(&file.file, payload.as_slice(), *offset).with_context(context)?;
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

fn parse_time(text: &[u8]) -> Option<(i64, u32)> {
    let (sec_bytes, frac_bytes) = match text.iter().position(|&b| b == b'.') {
        Some(dot) => (&text[..dot], &text[dot + 1..]),
        None => (text, &b""[..]),
    };
    let seconds: i64 = std::str::from_utf8(sec_bytes).ok()?.parse().ok()?;
    let mut nanos: u32 = 0;
    let mut scale: u32 = 100_000_000;
    for &byte in frac_bytes {
        if !byte.is_ascii_digit() {
            return None;
        }
        if scale > 0 {
            nanos += u32::from(byte - b'0') * scale;
            scale /= 10;
        }
    }
    Some(match (text.starts_with(b"-"), nanos) {
        (true, 1..) => (seconds - 1, 1_000_000_000 - nanos),
        _ => (seconds, nanos),
    })
}

fn cstr_slice(field: &[u8]) -> &[u8] {
    match field.iter().position(|&b| b == 0) {
        Some(end) => &field[..end],
        None => field,
    }
}

fn parse_octal(field: &[u8]) -> Result<u64> {
    let trimmed = cstr_slice(field);
    let start = trimmed
        .iter()
        .position(|&b| b != b' ')
        .unwrap_or(trimmed.len());
    let end = trimmed[start..]
        .iter()
        .position(|&b| b == b' ')
        .map_or(trimmed.len(), |off| start + off);
    let digits = &trimmed[start..end];
    if digits.is_empty() {
        return Ok(0);
    }
    let mut value = 0u64;
    for &byte in digits {
        if !(b'0'..=b'7').contains(&byte) {
            bail!("tar: invalid octal number");
        }
        value = value
            .checked_mul(8)
            .and_then(|v| v.checked_add(u64::from(byte - b'0')))
            .context("tar: octal overflow")?;
    }
    Ok(value)
}

fn parse_u64_field(field: &[u8]) -> Result<u64> {
    if field.first().is_some_and(|&b| b & 0x80 != 0) {
        if field[0] & 0x40 != 0 {
            bail!("tar: unexpected negative field");
        }
        let mut value = u64::from(field[0] & 0x7f);
        for &byte in &field[1..] {
            value = (value << 8) | u64::from(byte);
        }
        return Ok(value);
    }
    parse_octal(field)
}

fn parse_i64_field(field: &[u8]) -> Result<i64> {
    if field.first().is_some_and(|&b| b & 0x80 != 0) {
        let negative = field[0] & 0x40 != 0;
        let mut value = if negative {
            i64::from(field[0] as i8)
        } else {
            i64::from(field[0] & 0x7f)
        };
        for &byte in &field[1..] {
            value = (value << 8) | i64::from(byte);
        }
        return Ok(value);
    }
    Ok(parse_octal(field)? as i64)
}

fn verify_checksum(block: &[u8; TAR_BLOCK]) -> Result<()> {
    let expected = parse_octal(&block[148..156])?;
    let mut unsigned = 8 * u32::from(b' ');
    let mut signed = 8 * i32::from(b' ');
    for (i, &byte) in block.iter().enumerate() {
        if (148..156).contains(&i) {
            continue;
        }
        unsigned += u32::from(byte);
        signed += i32::from(byte as i8);
    }
    if u64::from(unsigned) != expected && signed as u64 != expected {
        bail!("tar: invalid header checksum");
    }
    Ok(())
}

#[derive(Default, Clone)]
struct PaxOverrides {
    path: Option<Vec<u8>>,
    linkpath: Option<Vec<u8>>,
    size: Option<u64>,
    modified: Option<(i64, u32)>,
    uid: Option<u32>,
    gid: Option<u32>,
}

impl PaxOverrides {
    fn clear(&mut self) {
        self.path = None;
        self.linkpath = None;
        self.size = None;
        self.modified = None;
        self.uid = None;
        self.gid = None;
    }

    fn apply(&mut self, data: &[u8]) {
        let mut pos = 0;
        while pos < data.len() {
            let Some(space_rel) = data[pos..].iter().position(|&b| b == b' ') else {
                break;
            };
            let len_str = std::str::from_utf8(&data[pos..pos + space_rel]).ok();
            let Some(rec_len) = len_str.and_then(|s| s.parse::<usize>().ok()) else {
                break;
            };
            if rec_len == 0 || pos + rec_len > data.len() {
                break;
            }
            let record = &data[pos + space_rel + 1..pos + rec_len];
            let record = record.strip_suffix(b"\n").unwrap_or(record);
            if let Some(eq) = record.iter().position(|&b| b == b'=') {
                let key = &record[..eq];
                let value = &record[eq + 1..];
                match key {
                    b"path" => self.path = Some(value.to_vec()),
                    b"linkpath" => self.linkpath = Some(value.to_vec()),
                    b"size" => {
                        if let Ok(s) = std::str::from_utf8(value)
                            && let Ok(n) = s.parse()
                        {
                            self.size = Some(n);
                        }
                    }
                    b"mtime" => {
                        if let Some(t) = parse_time(value) {
                            self.modified = Some(t);
                        }
                    }
                    b"uid" => {
                        if let Ok(s) = std::str::from_utf8(value)
                            && let Ok(n) = s.parse()
                        {
                            self.uid = Some(n);
                        }
                    }
                    b"gid" => {
                        if let Ok(s) = std::str::from_utf8(value)
                            && let Ok(n) = s.parse()
                        {
                            self.gid = Some(n);
                        }
                    }
                    _ => {}
                }
            }
            pos += rec_len;
        }
    }
}

/// What bsdtar keeps extended attributes in. Only macOS would know what to do with them.
fn is_apple_double(path: &Path) -> bool {
    cfg!(target_os = "macos")
        && (path.file_name()).is_some_and(|it| it.as_encoded_bytes().starts_with(b"._"))
}

fn flush_batch(batch: &mut Vec<SmallOp>, batch_bytes: &mut usize, jobs: &Sender<Job>) -> bool {
    if batch.is_empty() {
        return true;
    }
    let ops = std::mem::replace(batch, Vec::with_capacity(BATCH_MAX_ITEMS));
    *batch_bytes = 0;
    jobs.send(Job::Batch(ops)).is_ok()
}

/// Reads the archive zero-copy from decompressed frames and hands batches to writer threads.
fn read_entries(
    mut stream: ChunkStream,
    base: &Path,
    jobs: &Sender<Job>,
    failure: &Failure,
) -> Result<Vec<Late>> {
    let mut late = Vec::new();
    let mut global_pax = PaxOverrides::default();
    let mut entry_pax = PaxOverrides::default();
    let mut gnu_name: Option<Vec<u8>> = None;
    let mut gnu_link: Option<Vec<u8>> = None;
    let mut meta_buf = Vec::with_capacity(1024);
    let mut name_buf = Vec::with_capacity(256);
    let mut batch = Vec::with_capacity(BATCH_MAX_ITEMS);
    let mut batch_bytes = 0usize;

    while let Some(block) = stream.read_block()? {
        if failure.has_happened.load(Ordering::Acquire) {
            break;
        }
        if block.iter().all(|&b| b == 0) {
            break;
        }
        verify_checksum(&block)?;

        let typeflag = block[156];
        let raw_size = parse_u64_field(&block[124..136])?;
        let padded = |len: u64| len.next_multiple_of(TAR_BLOCK as u64);

        match typeflag {
            b'x' => {
                let len = usize::try_from(raw_size).context("tar: PAX header too large")?;
                stream.read_exact_vec(len, &mut meta_buf)?;
                stream.skip(padded(raw_size) - raw_size)?;
                entry_pax.apply(&meta_buf);
                continue;
            }
            b'g' => {
                let len = usize::try_from(raw_size).context("tar: global PAX header too large")?;
                stream.read_exact_vec(len, &mut meta_buf)?;
                stream.skip(padded(raw_size) - raw_size)?;
                global_pax.apply(&meta_buf);
                continue;
            }
            b'L' => {
                let len = usize::try_from(raw_size).context("tar: GNU long name too large")?;
                stream.read_exact_vec(len, &mut meta_buf)?;
                stream.skip(padded(raw_size) - raw_size)?;
                while meta_buf.last() == Some(&0) {
                    meta_buf.pop();
                }
                gnu_name = Some(meta_buf.clone());
                continue;
            }
            b'K' => {
                let len = usize::try_from(raw_size).context("tar: GNU long link too large")?;
                stream.read_exact_vec(len, &mut meta_buf)?;
                stream.skip(padded(raw_size) - raw_size)?;
                while meta_buf.last() == Some(&0) {
                    meta_buf.pop();
                }
                gnu_link = Some(meta_buf.clone());
                continue;
            }
            _ => {}
        }

        let size = entry_pax.size.or(global_pax.size).unwrap_or(raw_size);
        let pad_after = padded(size) - size;

        let name_bytes: &[u8] = if let Some(ref name) = gnu_name {
            name
        } else if let Some(ref name) = entry_pax.path {
            name
        } else if let Some(ref name) = global_pax.path {
            name
        } else {
            let name = cstr_slice(&block[0..100]);
            let is_ustar = &block[257..263] == b"ustar\0";
            let prefix = if is_ustar {
                cstr_slice(&block[345..500])
            } else {
                &[]
            };
            if prefix.is_empty() {
                name
            } else {
                name_buf.clear();
                name_buf.extend_from_slice(prefix);
                name_buf.push(b'/');
                name_buf.extend_from_slice(name);
                &name_buf
            }
        };

        let path = path_of(name_bytes, base)?;
        let effective_type = if typeflag == 0 && name_bytes.ends_with(b"/") {
            b'5'
        } else {
            typeflag
        };

        if is_apple_double(&path) {
            entry_pax.clear();
            gnu_name = None;
            gnu_link = None;
            stream.skip(padded(size))?;
            continue;
        }

        let attributes = Attributes {
            mode: parse_u64_field(&block[100..108])? as u32,
            modified: entry_pax
                .modified
                .or(global_pax.modified)
                .unwrap_or((parse_i64_field(&block[136..148])?, 0)),
            owner: (
                entry_pax
                    .uid
                    .or(global_pax.uid)
                    .unwrap_or(parse_u64_field(&block[108..116])? as u32),
                entry_pax
                    .gid
                    .or(global_pax.gid)
                    .unwrap_or(parse_u64_field(&block[116..124])? as u32),
            ),
        };

        let take_target = |gnu_link: &mut Option<Vec<u8>>,
                           entry_pax: &mut PaxOverrides,
                           global_pax: &PaxOverrides|
         -> Result<Vec<u8>> {
            if let Some(link) = gnu_link.take() {
                return Ok(link);
            }
            if let Some(link) = entry_pax.linkpath.take() {
                return Ok(link);
            }
            if let Some(link) = &global_pax.linkpath {
                return Ok(link.clone());
            }
            let link = cstr_slice(&block[157..257]);
            if link.is_empty() {
                bail!("{}: a link to nowhere", path.display());
            }
            Ok(link.to_vec())
        };

        match effective_type {
            b'5' => {
                let was_created =
                    make_directory(&path).with_context(|| path.display().to_string())?;
                late.push(Late::Directory {
                    path,
                    attributes,
                    was_created,
                });
                stream.skip(padded(size))?;
            }
            b'2' => {
                let target = take_target(&mut gnu_link, &mut entry_pax, &global_pax)?;
                stream.skip(padded(size))?;
                #[cfg(unix)]
                {
                    batch.push(SmallOp::Symlink {
                        target,
                        path,
                        attributes,
                    });
                    if batch.len() >= BATCH_MAX_ITEMS
                        && !flush_batch(&mut batch, &mut batch_bytes, jobs)
                    {
                        break;
                    }
                }
                #[cfg(not(unix))]
                {
                    // Windows wants to know what the target is.
                    late.push(Late::Symlink(target, path, attributes));
                }
            }
            b'1' => {
                let target = take_target(&mut gnu_link, &mut entry_pax, &global_pax)?;
                stream.skip(padded(size))?;
                late.push(Late::Hardlink(path_of(&target, base)?, path));
            }
            b'0' | 0 | b'7' | b'S' => {
                if size <= CHUNK_LEN as u64 {
                    let payload = stream.read_payload(size as usize)?;
                    stream.skip(pad_after)?;
                    batch_bytes += size as usize;
                    batch.push(SmallOp::File {
                        path,
                        payload,
                        attributes,
                    });
                    if (batch.len() >= BATCH_MAX_ITEMS || batch_bytes >= BATCH_MAX_BYTES)
                        && !flush_batch(&mut batch, &mut batch_bytes, jobs)
                    {
                        break;
                    }
                } else {
                    if !flush_batch(&mut batch, &mut batch_bytes, jobs) {
                        break;
                    }
                    if !send_large_file(&mut stream, size, pad_after, path, attributes, jobs)? {
                        break;
                    }
                }
            }
            kind => {
                stream.skip(padded(size))?;
                crate::actions::debug(|| format!("{}: skipped, type {kind}", path.display()));
            }
        }

        entry_pax.clear();
        gnu_name = None;
        gnu_link = None;
    }

    let _ = flush_batch(&mut batch, &mut batch_bytes, jobs);
    Ok(late)
}

/// Returns whether anybody is there to take it.
fn send_large_file(
    stream: &mut ChunkStream,
    len: u64,
    pad_after: u64,
    path: PathBuf,
    attributes: Attributes,
    jobs: &Sender<Job>,
) -> Result<bool> {
    let file = create(&path, attributes).with_context(|| path.display().to_string())?;
    if len >= 16 << 20 {
        preallocate(&file, len);
    }
    let file = Arc::new(Large {
        path,
        file,
        attributes,
        chunks_left: AtomicUsize::new(len.div_ceil(CHUNK_LEN as u64) as usize),
    });
    for offset in (0..len).step_by(CHUNK_LEN) {
        let part = (len - offset).min(CHUNK_LEN as u64) as usize;
        let payload = stream.read_payload(part)?;
        let file = Arc::clone(&file);
        if jobs
            .send(Job::Chunk {
                file,
                offset,
                payload,
            })
            .is_err()
        {
            return Ok(false);
        }
    }
    stream.skip(pad_after)?;
    Ok(true)
}

/// A link to a directory will do. Returns whether a new directory was created.
fn make_directory(path: &Path) -> io::Result<bool> {
    let mut created = false;
    make(path, || match fs::create_dir(path) {
        Ok(()) => {
            created = true;
            Ok(())
        }
        Err(error) if error.kind() == ErrorKind::AlreadyExists && path.is_dir() => {
            let_in(path);
            Ok(())
        }
        result => result,
    })?;
    Ok(created)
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
    #[cfg(not(unix))]
    Symlink(Vec<u8>, PathBuf, Attributes),
    /// It may not be writable, and its time changes with each new file.
    Directory {
        path: PathBuf,
        attributes: Attributes,
        #[cfg_attr(not(unix), allow(dead_code))]
        was_created: bool,
    },
}

fn finish_late(late: &[Late], identity: Identity) -> Result<()> {
    let mut writable_dirs: Vec<(&Path, Attributes, bool)> = Vec::new();
    let mut restricted_dirs: Vec<(&Path, Attributes, bool)> = Vec::new();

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
            #[cfg(not(unix))]
            Late::Symlink(target, path, attributes) => {
                make_link(target, path, *attributes, identity)?;
            }
            Late::Directory {
                path,
                attributes,
                was_created,
            } => {
                #[cfg(unix)]
                let is_writable = identity.mode(*attributes) & 0o700 == 0o700;
                #[cfg(not(unix))]
                let is_writable = true;
                if is_writable {
                    writable_dirs.push((path.as_path(), *attributes, *was_created));
                } else {
                    restricted_dirs.push((path.as_path(), *attributes, *was_created));
                }
            }
            _ => {}
        }
    }

    // Writable directories can update their timestamps and modes concurrently without blocking traversal.
    let workers = (2 * cpus())
        .clamp(4, 16)
        .min(writable_dirs.len().div_ceil(32));
    if workers <= 1 {
        for &(path, attributes, was_created) in &writable_dirs {
            finish_directory(path, attributes, was_created, identity)
                .with_context(|| path.display().to_string())?;
        }
    } else {
        let next = AtomicUsize::new(0);
        let failure = Failure::default();
        std::thread::scope(|scope| {
            for _ in 0..workers {
                let (dirs, next, failure) = (&writable_dirs, &next, &failure);
                scope.spawn(move || {
                    const STRIDE: usize = 32;
                    while !failure.has_happened.load(Ordering::Acquire) {
                        let start = next.fetch_add(STRIDE, Ordering::Relaxed);
                        if start >= dirs.len() {
                            break;
                        }
                        let end = (start + STRIDE).min(dirs.len());
                        for &(path, attributes, was_created) in &dirs[start..end] {
                            if let Err(error) =
                                finish_directory(path, attributes, was_created, identity)
                                    .with_context(|| path.display().to_string())
                            {
                                failure.note(error);
                                return;
                            }
                        }
                    }
                });
            }
        });
        if let Some(error) = failure.error.lock().unwrap().take() {
            return Err(error);
        }
    }

    // Non-writable directories go deepest-first so parents stay accessible until children are done.
    for &(path, attributes, was_created) in restricted_dirs.iter().rev() {
        finish_directory(path, attributes, was_created, identity)
            .with_context(|| path.display().to_string())?;
    }
    Ok(())
}

fn finish_directory(
    path: &Path,
    attributes: Attributes,
    was_created: bool,
    identity: Identity,
) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let target_mode = identity.mode(attributes);
        if !identity.is_root && was_created && target_mode == identity.default_dir_mode() {
            return fs::set_times(path, attributes.times());
        }
        if !was_created {
            // Like the home directory of somebody else, which was there before.
            let user = fs::metadata(path)?.uid();
            if !identity.is_root && user != identity.uid {
                return Ok(());
            }
        }
        if identity.is_root {
            std::os::unix::fs::chown(path, Some(attributes.owner.0), Some(attributes.owner.1))?;
        }
        if !was_created || target_mode != identity.default_dir_mode() || identity.is_root {
            fs::set_permissions(path, fs::Permissions::from_mode(target_mode))?;
        }
    }
    #[cfg(not(unix))]
    let _ = (was_created, identity);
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
        let (give_back, spare) = bounded(frame_workers() + 12);
        scope.spawn(move || {
            if let Err(error) = decompress(download, &chunks, &give_back, &spare) {
                let _ = chunks.send(ready(Err(error)));
            }
        });
        let (jobs, todo) = bounded::<Job>(32);
        for _ in 0..writers {
            let (todo, failure) = (todo.clone(), &failure);
            scope.spawn(move || {
                let mut dirs = WriterDirCache::default();
                for job in todo {
                    if !failure.has_happened.load(Ordering::Acquire)
                        && let Err(error) = job.run(identity, &mut dirs)
                    {
                        failure.note(error);
                    }
                }
            });
        }
        read_entries(ChunkStream::new(receiver), base, &jobs, &failure)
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
        assert_eq!(parse_time(b"12"), Some((12, 0)));
        assert_eq!(parse_time(b"12.5"), Some((12, 500_000_000)));
        assert_eq!(parse_time(b"12.0000000019"), Some((12, 1)));
        assert_eq!(parse_time(b"-1.25"), Some((-2, 750_000_000)));
        assert_eq!(parse_time(b"x"), None);
    }

    #[test]
    fn parses_base256_and_octal() {
        assert_eq!(parse_u64_field(b"0000644\0").unwrap(), 0o644);
        assert_eq!(
            parse_u64_field(b"\x80\x00\x00\x00\x00\x00\x01\x00").unwrap(),
            256
        );
        assert_eq!(
            parse_i64_field(b"\xff\xff\xff\xff\xff\xff\xff\xff").unwrap(),
            -1
        );
    }

    #[test]
    fn unpacks_gnu_long_names_and_boundary_spanning_chunks() {
        let mut tar_bytes = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_bytes);
            let long_path = format!("dir/{}/leaf.txt", "segment-".repeat(20));
            let content = b"hello across small chunk boundaries!".repeat(40);
            let mut header = tar::Header::new_gnu();
            header.set_size(content.len() as u64);
            header.set_mode(0o644);
            header.set_mtime(1_700_000_000);
            builder
                .append_data(&mut header, &long_path, &content[..])
                .unwrap();
            builder.finish().unwrap();
        }

        // Feed the tar archive in tiny 333-byte chunks so headers and bodies span boundaries.
        let (chunks_tx, chunks_rx) = bounded::<Chunk>(64);
        let (pool_tx, _pool_rx) = bounded::<Vec<u8>>(64);
        for slice in tar_bytes.chunks(333) {
            let buf = Arc::new(PooledBuf {
                data: slice.to_vec(),
                pool: pool_tx.clone(),
            });
            chunks_tx.send(ready(Ok(buf))).unwrap();
        }
        drop(chunks_tx);

        let dir = tempfile::tempdir().unwrap();
        let identity = Identity::current();
        let failure = Failure::default();
        let (jobs_tx, jobs_rx) = bounded::<Job>(16);
        let late = std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                let mut dirs = WriterDirCache::default();
                for job in jobs_rx {
                    job.run(identity, &mut dirs).unwrap();
                }
            });
            let late =
                read_entries(ChunkStream::new(chunks_rx), dir.path(), &jobs_tx, &failure).unwrap();
            drop(jobs_tx);
            writer.join().unwrap();
            late
        });
        finish_late(&late, identity).unwrap();

        let restored = dir
            .path()
            .join(format!("dir/{}/leaf.txt", "segment-".repeat(20)));
        assert_eq!(
            fs::read(&restored).unwrap(),
            b"hello across small chunk boundaries!".repeat(40)
        );
    }

    #[test]
    fn rejects_bad_checksum() {
        let mut block = [0u8; TAR_BLOCK];
        block[0] = b'a';
        assert!(verify_checksum(&block).is_err());
    }
}
