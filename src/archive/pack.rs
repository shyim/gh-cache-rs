//! Files to a stream. Threads walk, read, make headers and compress, while the order stays.

use std::collections::BTreeMap;
use std::fs::{self, Metadata};
use std::ops::Range;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::UNIX_EPOCH;

use anyhow::{Context, Error, Result, anyhow, bail};
use bun_zstd_decoder::Output;
use bun_zstd_encoder::{Spare, compress_bound};
use crossbeam_channel::bounded;
use tar::{EntryType, Header};

use super::cpus;
use super::frame::{CONTENT_LEN_MAX, MARKER_LEN, Marker};

pub const LEVEL: i32 = 2;
/// How much of the archive is in a frame, more or less. Less makes the archive larger, more takes more memory.
const UNIT_LEN: u64 = 8 << 20;
const TAR_BLOCK: usize = 512;

enum Kind {
    File {
        len: u64,
        #[cfg(unix)]
        inode: Option<(u64, u64)>,
    },
    Directory,
    Symlink {
        target: Vec<u8>,
    },
    #[cfg_attr(windows, allow(dead_code))]
    Hardlink {
        target: Vec<u8>,
    },
}

struct Entry {
    path: PathBuf,
    name: Vec<u8>,
    kind: Kind,
    mode: u32,
    owner: [u64; 2],
    modified: (u64, u32),
}

/// What is going to be in the archive.
#[derive(Default)]
pub struct Contents {
    entries: Vec<Entry>,
}

/// `path` from `base`, without a look at the file system.
fn relative(path: &Path, base: &Path) -> PathBuf {
    let (mut to, mut from) = (path.components().peekable(), base.components().peekable());
    if to.peek() != from.peek() {
        // Another drive.
        return path.to_owned();
    }
    while to.peek().is_some() && to.peek() == from.peek() {
        to.next();
        from.next();
    }
    let up = from.map(|_| Component::ParentDir);
    let path: PathBuf = up.chain(to).collect();
    if path.as_os_str().is_empty() {
        return PathBuf::from(".");
    }
    path
}

#[cfg(unix)]
fn bytes_of(path: &Path) -> Vec<u8> {
    use std::os::unix::ffi::OsStrExt;
    path.as_os_str().as_bytes().to_owned()
}

#[cfg(not(unix))]
fn bytes_of(path: &Path) -> Vec<u8> {
    path.to_string_lossy().replace('\\', "/").into_bytes()
}

#[cfg(unix)]
fn join_name(parent: &[u8], child: &std::ffi::OsStr) -> Vec<u8> {
    use std::os::unix::ffi::OsStrExt;
    let child = child.as_bytes();
    let mut out = Vec::with_capacity(parent.len() + 1 + child.len());
    out.extend_from_slice(parent);
    out.push(b'/');
    out.extend_from_slice(child);
    out
}

#[cfg(not(unix))]
fn join_name(parent: &[u8], child: &std::ffi::OsStr) -> Vec<u8> {
    let child = child.to_string_lossy().replace('\\', "/");
    let mut out = Vec::with_capacity(parent.len() + 1 + child.len());
    out.extend_from_slice(parent);
    out.push(b'/');
    out.extend_from_slice(child.as_bytes());
    out
}

fn entry_from_metadata(path: PathBuf, name: Vec<u8>, metadata: &Metadata) -> Result<Option<Entry>> {
    let kind = if metadata.is_dir() {
        Kind::Directory
    } else if metadata.is_symlink() {
        let target = fs::read_link(&path).with_context(|| path.display().to_string())?;
        Kind::Symlink {
            target: bytes_of(&target),
        }
    } else if metadata.is_file() {
        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt;
            (metadata.nlink() >= 2).then(|| (metadata.dev(), metadata.ino()))
        };
        Kind::File {
            len: metadata.len(),
            #[cfg(unix)]
            inode,
        }
    } else {
        // Sockets and the like.
        return Ok(None);
    };
    let modified = metadata
        .modified()
        .ok()
        .and_then(|it| it.duration_since(UNIX_EPOCH).ok());
    #[cfg(unix)]
    let (mode, owner) = {
        use std::os::unix::fs::MetadataExt;
        (
            metadata.mode() & 0o7777,
            [metadata.uid(), metadata.gid()].map(u64::from),
        )
    };
    #[cfg(not(unix))]
    let (mode, owner) = (
        if matches!(kind, Kind::Directory) {
            0o755
        } else {
            0o644
        },
        [0, 0],
    );
    Ok(Some(Entry {
        path,
        name,
        kind,
        mode,
        owner,
        modified: modified.map_or((0, 0), |it| (it.as_secs(), it.subsec_nanos())),
    }))
}

struct DirTask {
    id: usize,
    entry: Entry,
}

struct DirChunk {
    id: usize,
    entries: Vec<Entry>,
    children: Vec<usize>,
}

struct WalkState {
    queue: Vec<DirTask>,
    in_flight: usize,
    error: Option<Error>,
}

struct PipelineState {
    claimed: usize,
    taken: usize,
    ready: BTreeMap<usize, Vec<u8>>,
    error: Option<Error>,
    is_over: bool,
}

struct Pipeline {
    count: usize,
    window: usize,
    state: Mutex<PipelineState>,
    not_full: Condvar,
    ready_next: Condvar,
}

impl Pipeline {
    fn new(count: usize, window: usize) -> Self {
        Self {
            count,
            window: window.max(1),
            state: Mutex::new(PipelineState {
                claimed: 0,
                taken: 0,
                ready: BTreeMap::new(),
                error: None,
                is_over: false,
            }),
            not_full: Condvar::new(),
            ready_next: Condvar::new(),
        }
    }

    fn claim(&self) -> Option<usize> {
        let mut state = self.state.lock().unwrap_or_else(|it| it.into_inner());
        while !state.is_over
            && state.claimed < self.count
            && state.claimed >= state.taken + self.window
        {
            state = self
                .not_full
                .wait(state)
                .unwrap_or_else(|it| it.into_inner());
        }
        if state.is_over || state.claimed >= self.count {
            return None;
        }
        let index = state.claimed;
        state.claimed += 1;
        Some(index)
    }

    fn finish(&self, index: usize, value: Vec<u8>) {
        let mut state = self.state.lock().unwrap_or_else(|it| it.into_inner());
        if state.is_over {
            return;
        }
        let is_next = index == state.taken;
        state.ready.insert(index, value);
        drop(state);
        if is_next {
            self.ready_next.notify_one();
        }
    }

    fn fail(&self, error: Error) {
        let mut state = self.state.lock().unwrap_or_else(|it| it.into_inner());
        state.error.get_or_insert(error);
        state.is_over = true;
        drop(state);
        self.not_full.notify_all();
        self.ready_next.notify_all();
    }

    fn is_over(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|it| it.into_inner())
            .is_over
    }

    fn take(&self) -> Result<Option<Vec<u8>>> {
        let mut state = self.state.lock().unwrap_or_else(|it| it.into_inner());
        loop {
            if let Some(error) = state.error.take() {
                return Err(error);
            }
            if state.taken == self.count {
                return Ok(None);
            }
            if state.is_over {
                return Err(anyhow!("stopped early"));
            }
            let index = state.taken;
            if let Some(value) = state.ready.remove(&index) {
                state.taken += 1;
                drop(state);
                self.not_full.notify_one();
                return Ok(Some(value));
            }
            state = self
                .ready_next
                .wait(state)
                .unwrap_or_else(|it| it.into_inner());
        }
    }

    fn stop(&self) {
        self.state
            .lock()
            .unwrap_or_else(|it| it.into_inner())
            .is_over = true;
        self.not_full.notify_all();
        self.ready_next.notify_all();
    }

    fn stop_on_drop(&self) -> impl Drop + '_ {
        struct Guard<'a>(&'a Pipeline);
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.0.stop();
            }
        }
        Guard(self)
    }
}

/// Caches the most recently opened parent directory fd on Unix so sibling files open via `openat`.
#[cfg(unix)]
#[derive(Default)]
struct DirCache {
    dir: PathBuf,
    fd: Option<std::os::unix::io::OwnedFd>,
}

#[cfg(unix)]
impl DirCache {
    fn open(&mut self, path: &Path) -> std::io::Result<std::os::unix::io::OwnedFd> {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::io::AsRawFd;

        if let (Some(parent), Some(name)) = (path.parent(), path.file_name())
            && !parent.as_os_str().is_empty()
        {
            if self.fd.is_none() || self.dir.as_os_str() != parent.as_os_str() {
                self.fd = open_cpath(
                    parent.as_os_str().as_bytes(),
                    libc::AT_FDCWD,
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
                )
                .ok();
                if self.fd.is_some() {
                    self.dir.clear();
                    self.dir.push(parent);
                }
            }
            if let Some(dir_fd) = &self.fd {
                return open_cpath(
                    name.as_bytes(),
                    dir_fd.as_raw_fd(),
                    libc::O_RDONLY | libc::O_CLOEXEC,
                );
            }
        }
        open_cpath(
            path.as_os_str().as_bytes(),
            libc::AT_FDCWD,
            libc::O_RDONLY | libc::O_CLOEXEC,
        )
    }
}

#[cfg(unix)]
fn open_cpath(
    bytes: &[u8],
    dirfd: libc::c_int,
    flags: libc::c_int,
) -> std::io::Result<std::os::unix::io::OwnedFd> {
    use std::os::unix::io::FromRawFd;

    if bytes.contains(&0) {
        return Err(std::io::Error::from(std::io::ErrorKind::InvalidInput));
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
    // SAFETY: `ptr` points to a NUL-terminated path and `dirfd` is either AT_FDCWD or a valid open fd.
    let fd = unsafe { libc::openat(dirfd, ptr, flags) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fd` was just returned by `openat` and is owned exclusively here.
    Ok(unsafe { std::os::unix::io::OwnedFd::from_raw_fd(fd) })
}

#[cfg(not(unix))]
#[derive(Default)]
struct DirCache;

impl Contents {
    /// Walks `roots` in parallel and flattens in DFS preorder so GNU tar preserves directory mtimes.
    pub fn collect(roots: &[PathBuf], base: &Path, cancel: &AtomicBool) -> Result<Self> {
        let next_id = AtomicUsize::new(0);
        let mut root_ids: Vec<usize> = Vec::with_capacity(roots.len());
        let mut initial_chunks: Vec<DirChunk> = Vec::new();
        let mut initial_tasks: Vec<DirTask> = Vec::new();

        for root in roots {
            if cancel.load(Ordering::Relaxed) {
                return Ok(Self::default());
            }
            let metadata =
                fs::symlink_metadata(root).with_context(|| root.display().to_string())?;
            let name = bytes_of(&relative(root, base));
            let Some(entry) = entry_from_metadata(root.clone(), name, &metadata)? else {
                continue;
            };
            let id = next_id.fetch_add(1, Ordering::Relaxed);
            root_ids.push(id);
            if matches!(entry.kind, Kind::Directory) {
                initial_tasks.push(DirTask { id, entry });
            } else {
                initial_chunks.push(DirChunk {
                    id,
                    entries: vec![entry],
                    children: Vec::new(),
                });
            }
        }

        let mut chunks = initial_chunks;
        if !initial_tasks.is_empty() {
            let state = Mutex::new(WalkState {
                queue: initial_tasks,
                in_flight: 0,
                error: None,
            });
            let condvar = Condvar::new();
            let workers = cpus().clamp(2, 8);
            let collected: Vec<Vec<DirChunk>> = std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(workers);
                for _ in 0..workers {
                    handles.push(scope.spawn(|| {
                        let mut local_chunks: Vec<DirChunk> = Vec::new();
                        let mut sub_tasks: Vec<DirTask> = Vec::new();
                        loop {
                            let task = {
                                let mut guard = state.lock().unwrap_or_else(|it| it.into_inner());
                                loop {
                                    if guard.error.is_some() || cancel.load(Ordering::Relaxed) {
                                        return local_chunks;
                                    }
                                    if let Some(task) = guard.queue.pop() {
                                        guard.in_flight += 1;
                                        break task;
                                    }
                                    if guard.in_flight == 0 {
                                        return local_chunks;
                                    }
                                    guard =
                                        condvar.wait(guard).unwrap_or_else(|it| it.into_inner());
                                }
                            };

                            sub_tasks.clear();
                            let result = scan_dir(task, &next_id, &mut sub_tasks);

                            let mut guard = state.lock().unwrap_or_else(|it| it.into_inner());
                            guard.in_flight -= 1;
                            match result {
                                Ok(chunk) => {
                                    local_chunks.push(chunk);
                                    let added = sub_tasks.len();
                                    guard.queue.append(&mut sub_tasks);
                                    if added == 1 {
                                        condvar.notify_one();
                                    } else if added > 1
                                        || (guard.queue.is_empty() && guard.in_flight == 0)
                                    {
                                        condvar.notify_all();
                                    }
                                }
                                Err(error) => {
                                    guard.error.get_or_insert(error);
                                    condvar.notify_all();
                                    return local_chunks;
                                }
                            }
                        }
                    }));
                }
                handles
                    .into_iter()
                    .map(|it| it.join().unwrap_or_default())
                    .collect()
            });
            if let Some(error) = state
                .into_inner()
                .unwrap_or_else(|it| it.into_inner())
                .error
            {
                return Err(error);
            }
            if cancel.load(Ordering::Relaxed) {
                return Ok(Self::default());
            }
            for part in collected {
                chunks.extend(part);
            }
        }

        let node_count = next_id.load(Ordering::Relaxed);
        let mut by_id: Vec<Option<DirChunk>> = (0..node_count).map(|_| None).collect();
        let mut total = 0usize;
        for chunk in chunks {
            let id = chunk.id;
            total += chunk.entries.len();
            by_id[id] = Some(chunk);
        }
        let mut entries = Vec::with_capacity(total);
        let mut stack: Vec<usize> = root_ids.into_iter().rev().collect();
        while let Some(id) = stack.pop() {
            if let Some(mut chunk) = by_id[id].take() {
                entries.append(&mut chunk.entries);
                for child_id in chunk.children.into_iter().rev() {
                    stack.push(child_id);
                }
            }
        }

        #[cfg(unix)]
        resolve_hardlinks(&mut entries);

        Ok(Self { entries })
    }

    fn units(&self) -> Vec<Unit> {
        let (mut units, mut start, mut len) = (Vec::new(), 0, 0);
        for (index, entry) in self.entries.iter().enumerate() {
            let file_len = match entry.kind {
                Kind::File { len, .. } => len,
                _ => 0,
            };
            if file_len > UNIT_LEN {
                if start < index {
                    units.push(Unit::Entries(start..index));
                }
                let pieces = (0..file_len).step_by(UNIT_LEN as usize);
                units.extend(pieces.map(|offset| Unit::Piece { index, offset }));
                (start, len) = (index + 1, 0);
                continue;
            }
            len += file_len + 3 * TAR_BLOCK as u64;
            if len >= UNIT_LEN {
                units.push(Unit::Entries(start..index + 1));
                (start, len) = (index + 1, 0);
            }
        }
        if start < self.entries.len() {
            units.push(Unit::Entries(start..self.entries.len()));
        }
        units
    }

    fn write(
        &self,
        unit: &Unit,
        out: &mut Vec<u8>,
        records: &mut Vec<u8>,
        dirs: &mut DirCache,
    ) -> Result<()> {
        match unit {
            Unit::Entries(range) => {
                for entry in &self.entries[range.clone()] {
                    entry.write_header(out, records);
                    if let Kind::File { len, .. } = entry.kind {
                        entry.write_content(0, len, out, dirs)?;
                        pad(out);
                    }
                }
            }
            Unit::Piece { index, offset } => {
                let entry = &self.entries[*index];
                let Kind::File { len, .. } = entry.kind else {
                    bail!("only files have pieces");
                };
                if *offset == 0 {
                    entry.write_header(out, records);
                }
                let end = len.min(offset + UNIT_LEN);
                entry.write_content(*offset, end - offset, out, dirs)?;
                // All pieces but the last one are whole blocks, as are headers.
                pad(out);
            }
        }
        Ok(())
    }

    /// Hands out the compressed archive in parts of `part_len`, but for the last one, and returns its length.
    pub fn pack(
        &self,
        part_len: usize,
        mut buffer: impl FnMut() -> Vec<u8>,
        mut send: impl FnMut(Vec<u8>, bool) -> Result<()>,
    ) -> Result<u64> {
        let units = self.units();
        if units.is_empty() {
            return Ok(0);
        }
        let compressors = cpus().clamp(1, 32).min(units.len());
        let readers = cpus().clamp(4, 16).min(units.len());
        let window = (2 * compressors + 4).max(8);
        let pipeline = Pipeline::new(units.len(), window);

        let (to_compress_tx, to_compress_rx) = bounded::<(usize, Vec<u8>)>(compressors + 2);
        let (raw_recycle_tx, raw_recycle_rx) = bounded::<Vec<u8>>(window + 2);
        let (out_recycle_tx, out_recycle_rx) = bounded::<Vec<u8>>(window + 2);

        std::thread::scope(|scope| {
            let _guard = pipeline.stop_on_drop();
            for _ in 0..readers {
                let (to_compress, raw_spare) = (to_compress_tx.clone(), raw_recycle_rx.clone());
                let (units, pipeline) = (&units, &pipeline);
                scope.spawn(move || {
                    let mut records = Vec::with_capacity(256);
                    let mut dirs = DirCache::default();
                    while let Some(index) = pipeline.claim() {
                        let mut raw = raw_spare
                            .try_recv()
                            .unwrap_or_else(|_| Vec::with_capacity(UNIT_LEN as usize + 64 * 1024));
                        raw.clear();
                        let result = (|| -> Result<()> {
                            self.write(&units[index], &mut raw, &mut records, &mut dirs)?;
                            if index + 1 == units.len() {
                                raw.resize(raw.len() + 2 * TAR_BLOCK, 0);
                            }
                            if raw.len() as u64 > CONTENT_LEN_MAX {
                                bail!("the names of these files are too long");
                            }
                            Ok(())
                        })();
                        match result {
                            Ok(()) => {
                                if to_compress.send((index, raw)).is_err() {
                                    break;
                                }
                            }
                            Err(error) => {
                                pipeline.fail(error);
                                break;
                            }
                        }
                    }
                });
            }
            drop(to_compress_tx);

            for _ in 0..compressors {
                let (to_compress, raw_give_back, out_spare) = (
                    to_compress_rx.clone(),
                    raw_recycle_tx.clone(),
                    out_recycle_rx.clone(),
                );
                let (unit_count, pipeline) = (units.len(), &pipeline);
                scope.spawn(move || {
                    let mut encoder = Spare::default();
                    for (index, raw) in to_compress {
                        if pipeline.is_over() {
                            break;
                        }
                        let mut out = out_spare.try_recv().unwrap_or_default();
                        let is_last = index + 1 == unit_count;
                        let result = compress_unit(&raw, is_last, &mut encoder, &mut out);
                        let _ = raw_give_back.try_send(raw);
                        match result {
                            Ok(()) => pipeline.finish(index, out),
                            Err(error) => {
                                pipeline.fail(error);
                                break;
                            }
                        }
                    }
                });
            }
            drop(to_compress_rx);

            let (mut part, mut total, mut taken) = (buffer(), 0u64, 0usize);
            while let Some(frame) = pipeline.take()? {
                taken += 1;
                let is_last_frame = taken == units.len();
                total += frame.len() as u64;
                let mut rest = &frame[..];
                while !rest.is_empty() {
                    let (now, later) = rest.split_at(rest.len().min(part_len - part.len()));
                    part.extend_from_slice(now);
                    rest = later;
                    if part.len() == part_len {
                        let is_last_part = is_last_frame && rest.is_empty();
                        let next = if is_last_part { Vec::new() } else { buffer() };
                        send(std::mem::replace(&mut part, next), is_last_part)?;
                    }
                }
                let _ = out_recycle_tx.try_send(frame);
            }
            if !part.is_empty() {
                send(part, true)?;
            }
            Ok(total)
        })
    }
}

fn scan_dir(
    task: DirTask,
    next_id: &AtomicUsize,
    sub_tasks: &mut Vec<DirTask>,
) -> Result<DirChunk> {
    let id = task.id;
    let dir_path = task.entry.path.clone();
    let dir_name = task.entry.name.clone();
    let mut entries = vec![task.entry];
    let mut children = Vec::new();

    let dir_entries = fs::read_dir(&dir_path).with_context(|| dir_path.display().to_string())?;
    for child in dir_entries {
        let child = child.with_context(|| dir_path.display().to_string())?;
        let path = child.path();
        // Of the link itself, if it is one.
        let metadata = child
            .metadata()
            .with_context(|| path.display().to_string())?;
        let name = join_name(&dir_name, &child.file_name());
        let Some(entry) = entry_from_metadata(path, name, &metadata)? else {
            continue;
        };
        if matches!(entry.kind, Kind::Directory) {
            let sub_id = next_id.fetch_add(1, Ordering::Relaxed);
            children.push(sub_id);
            sub_tasks.push(DirTask { id: sub_id, entry });
        } else {
            entries.push(entry);
        }
    }
    Ok(DirChunk {
        id,
        entries,
        children,
    })
}

#[cfg(unix)]
fn resolve_hardlinks(entries: &mut [Entry]) {
    let mut inodes: std::collections::HashMap<(u64, u64), usize> = std::collections::HashMap::new();
    for index in 0..entries.len() {
        let Kind::File {
            inode: Some(key), ..
        } = entries[index].kind
        else {
            continue;
        };
        if let Some(&first) = inodes.get(&key) {
            let target = entries[first].name.clone();
            entries[index].kind = Kind::Hardlink { target };
        } else {
            inodes.insert(key, index);
        }
    }
}

/// Compresses `raw` as a zstd frame behind its marker.
fn compress_unit(raw: &[u8], is_last: bool, encoder: &mut Spare, out: &mut Vec<u8>) -> Result<()> {
    let bound = compress_bound(raw.len()).context("zstd: too much at once")?;
    out.clear();
    out.reserve(MARKER_LEN + bound);
    out.resize(MARKER_LEN, 0);
    encoder
        .compress(raw, &mut Output::spare_capacity(out, bound), LEVEL)
        .map_err(|it| anyhow!("zstd: {it:?}"))?;
    let len = u32::try_from(out.len() - MARKER_LEN)?;
    out[..MARKER_LEN].copy_from_slice(&Marker { len, is_last }.to_bytes());
    Ok(())
}

enum Unit {
    Entries(Range<usize>),
    /// Up to [`UNIT_LEN`] bytes of a large file.
    Piece {
        index: usize,
        offset: u64,
    },
}

fn pad(out: &mut Vec<u8>) {
    out.resize(out.len().next_multiple_of(TAR_BLOCK), 0);
}

fn decimal_len(n: usize) -> usize {
    if n < 10 {
        1
    } else if n < 100 {
        2
    } else if n < 1_000 {
        3
    } else if n < 10_000 {
        4
    } else {
        (n.ilog10() as usize) + 1
    }
}

fn fmt_u64(mut n: u64, buf: &mut [u8; 20]) -> &[u8] {
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            return &buf[i..];
        }
    }
}

fn fmt_mtime(seconds: u64, nanos: u32, buf: &mut [u8; 32]) -> &[u8] {
    let mut sec_buf = [0u8; 20];
    let sec = fmt_u64(seconds, &mut sec_buf);
    buf[..sec.len()].copy_from_slice(sec);
    let mut pos = sec.len();
    buf[pos] = b'.';
    pos += 1;
    let mut n = nanos;
    let mut frac = [b'0'; 9];
    for digit in frac.iter_mut().rev() {
        *digit = b'0' + (n % 10) as u8;
        n /= 10;
    }
    let mut end = 9;
    while end > 0 && frac[end - 1] == b'0' {
        end -= 1;
    }
    buf[pos..pos + end].copy_from_slice(&frac[..end]);
    &buf[..pos + end]
}

/// A length that counts itself, a name and a value.
fn pax_record_parts(records: &mut Vec<u8>, name: &str, parts: &[&[u8]]) {
    let value_len: usize = parts.iter().map(|it| it.len()).sum();
    let rest = name.len() + value_len + 3;
    let mut len = rest + decimal_len(rest + 1);
    while rest + decimal_len(len) != len {
        len = rest + decimal_len(len);
    }
    let mut num = [0u8; 20];
    records.extend_from_slice(fmt_u64(len as u64, &mut num));
    records.push(b' ');
    records.extend_from_slice(name.as_bytes());
    records.push(b'=');
    for part in parts {
        records.extend_from_slice(part);
    }
    records.push(b'\n');
}

impl Entry {
    fn write_header(&self, out: &mut Vec<u8>, records: &mut Vec<u8>) {
        const NAME_MAX: usize = 100;
        /// What fits into 7 and 11 octal digits.
        const ID_MAX: u64 = 0o777_7777;
        const LEN_MAX: u64 = 0o777_7777_7777;

        let (kind, target, len): (_, &[u8], _) = match &self.kind {
            Kind::File { len, .. } => (EntryType::Regular, &[], *len),
            Kind::Directory => (EntryType::Directory, &[], 0),
            Kind::Symlink { target } => (EntryType::Symlink, target, 0),
            Kind::Hardlink { target } => (EntryType::Link, target, 0),
        };
        let is_dir = kind == EntryType::Directory;
        let name_len = self.name.len() + usize::from(is_dir);

        records.clear();
        if name_len > NAME_MAX || !self.name.is_ascii() {
            if is_dir {
                pax_record_parts(records, "path", &[&self.name, b"/"]);
            } else {
                pax_record_parts(records, "path", &[&self.name]);
            }
        }
        if target.len() > NAME_MAX || !target.is_ascii() {
            pax_record_parts(records, "linkpath", &[target]);
        }
        let mut num = [0u8; 20];
        if len > LEN_MAX {
            pax_record_parts(records, "size", &[fmt_u64(len, &mut num)]);
        }
        for (key, id) in ["uid", "gid"].into_iter().zip(self.owner) {
            if id > ID_MAX {
                pax_record_parts(records, key, &[fmt_u64(id, &mut num)]);
            }
        }
        // Cargo and make compare these times.
        let (seconds, nanos) = self.modified;
        if nanos != 0 {
            let mut time_buf = [0u8; 32];
            let time = fmt_mtime(seconds, nanos, &mut time_buf);
            pax_record_parts(records, "mtime", &[time]);
        }
        if !records.is_empty() {
            let mut header = Header::new_ustar();
            header.set_entry_type(EntryType::XHeader);
            header.set_size(records.len() as u64);
            header.set_mode(0o644);
            put_name(&mut header.as_old_mut().name, b"PaxHeaders/entry", false);
            header.set_cksum();
            out.extend_from_slice(header.as_bytes());
            out.extend_from_slice(records);
            pad(out);
        }

        let mut header = Header::new_ustar();
        header.set_entry_type(kind);
        header.set_mode(self.mode);
        header.set_size(if len > LEN_MAX { 0 } else { len });
        header.set_mtime(seconds.min(LEN_MAX));
        header.set_uid(self.owner[0].min(ID_MAX));
        header.set_gid(self.owner[1].min(ID_MAX));
        put_name(&mut header.as_old_mut().name, &self.name, is_dir);
        put_name(&mut header.as_old_mut().linkname, target, false);
        header.set_cksum();
        out.extend_from_slice(header.as_bytes());
    }

    #[cfg(unix)]
    fn write_content(
        &self,
        offset: u64,
        len: u64,
        out: &mut Vec<u8>,
        dirs: &mut DirCache,
    ) -> Result<()> {
        use std::os::unix::io::AsRawFd;

        if len == 0 {
            return Ok(());
        }
        let context = || self.path.display().to_string();
        let fd = dirs.open(&self.path).with_context(context)?;
        let raw_fd = fd.as_raw_fd();
        let len = len as usize;
        out.reserve(len);
        let start = out.len();
        let mut read_total = 0usize;
        while read_total < len {
            let spare = out.spare_capacity_mut();
            let count = len - read_total;
            let ptr = spare.as_mut_ptr().cast::<libc::c_void>();
            // SAFETY: `ptr` points to `count <= spare.len()` writable bytes in `out`.
            let n = unsafe {
                if offset == 0 {
                    libc::read(raw_fd, ptr, count)
                } else {
                    libc::pread(
                        raw_fd,
                        ptr,
                        count,
                        (offset + read_total as u64) as libc::off_t,
                    )
                }
            };
            if n < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(err).with_context(context);
            }
            if n == 0 {
                bail!("{}: file shrank as we read it", self.path.display());
            }
            read_total += n as usize;
            // SAFETY: the kernel just initialized `n` bytes at `start + read_total - n`.
            unsafe { out.set_len(start + read_total) };
        }
        Ok(())
    }

    #[cfg(not(unix))]
    fn write_content(
        &self,
        offset: u64,
        len: u64,
        out: &mut Vec<u8>,
        _: &mut DirCache,
    ) -> Result<()> {
        use std::io::Read;

        if len == 0 {
            return Ok(());
        }
        let context = || self.path.display().to_string();
        let mut file = fs::File::open(&self.path).with_context(context)?;
        if offset != 0 {
            use std::io::Seek;
            file.seek(std::io::SeekFrom::Start(offset))
                .with_context(context)?;
        }
        let end = out.len() + len as usize;
        out.reserve(len as usize);
        file.take(len).read_to_end(out).with_context(context)?;
        if out.len() != end {
            bail!("{}: file shrank as we read it", self.path.display());
        }
        Ok(())
    }
}

fn put_name(field: &mut [u8; 100], name: &[u8], is_dir: bool) {
    let len = name.len().min(field.len());
    field[..len].copy_from_slice(&name[..len]);
    if is_dir && len < field.len() {
        field[len] = b'/';
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pax_records_count_themselves() {
        for len in 0..1100 {
            let mut record = Vec::new();
            pax_record_parts(&mut record, "path", &[&vec![b'x'; len]]);
            let text = String::from_utf8(record).unwrap();
            assert_eq!(text.split_once(' ').unwrap().0.parse(), Ok(text.len()));
        }
    }

    #[test]
    fn formats_mtime_without_trailing_zeros() {
        let mut buf = [0u8; 32];
        assert_eq!(
            fmt_mtime(1_600_000_000, 250_000_000, &mut buf),
            b"1600000000.25"
        );
        assert_eq!(fmt_mtime(0, 1, &mut buf), b"0.000000001");
        assert_eq!(fmt_mtime(42, 123_456_789, &mut buf), b"42.123456789");
    }

    #[test]
    #[cfg(unix)]
    fn makes_paths_relative() {
        let relative = |path: &str, base: &str| {
            relative(Path::new(path), Path::new(base))
                .display()
                .to_string()
        };
        assert_eq!(relative("/w/r/a/b", "/w/r"), "a/b");
        assert_eq!(relative("/home/me/.npm", "/home/me/w/r"), "../../.npm");
        assert_eq!(relative("/w/r", "/w/r"), ".");
        assert_eq!(relative("/w", "/w/r"), "..");
        assert_eq!(relative("/opt", "/w/r"), "../../opt");
    }

    #[test]
    fn collects_in_dfs_preorder() {
        let dir = tempfile::tempdir().unwrap();
        for pkg in ["pkg-a", "pkg-b", "pkg-c"] {
            let leaf = dir.path().join("root").join(pkg).join("sub/deep");
            fs::create_dir_all(&leaf).unwrap();
            fs::write(leaf.join("file.txt"), "ok").unwrap();
        }
        let cancel = AtomicBool::new(false);
        let contents = Contents::collect(&[dir.path().join("root")], dir.path(), &cancel).unwrap();
        let names: Vec<String> = contents
            .entries
            .iter()
            .map(|e| String::from_utf8_lossy(&e.name).into_owned())
            .collect();
        // Every subtree must appear contiguously before any sibling directory starts.
        let mut closed = std::collections::HashSet::new();
        let mut active: Vec<String> = Vec::new();
        for name in names {
            while let Some(top) = active.last() {
                if name.starts_with(&format!("{top}/")) {
                    break;
                }
                closed.insert(active.pop().unwrap());
            }
            for ancestor in Path::new(&name).ancestors().skip(1) {
                let s = ancestor.to_string_lossy();
                assert!(
                    !closed.contains(s.as_ref()),
                    "{name} appeared after {s} was closed"
                );
            }
            active.push(name);
        }
    }
}
