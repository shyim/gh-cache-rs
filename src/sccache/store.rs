//! Append-only backing file and in-memory index for cached WebDAV objects.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};

const INDEX_MAGIC: &[u8; 8] = b"GHCIDX1\0";
pub const DATA_FILE: &str = "cache.dat";
pub const INDEX_FILE: &str = "index.bin";

pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |it| it.as_secs())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntryMeta {
    pub offset: u64,
    pub len: u64,
    pub last_used: u64,
}

impl EntryMeta {
    pub fn etag(self) -> String {
        format!("\"{:x}-{:x}\"", self.offset, self.len)
    }
}

struct Entry {
    offset: u64,
    len: u64,
    last_used: AtomicU64,
}

impl Entry {
    fn new(offset: u64, len: u64, last_used: u64) -> Self {
        Self {
            offset,
            len,
            last_used: AtomicU64::new(last_used),
        }
    }

    fn meta(&self) -> EntryMeta {
        EntryMeta {
            offset: self.offset,
            len: self.len,
            last_used: self.last_used.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ByteRange {
    FromTo(u64, u64),
    From(u64),
    Suffix(u64),
}

impl ByteRange {
    pub fn parse(header: &str) -> Option<Self> {
        let spec = header.trim().strip_prefix("bytes=")?;
        // Multi-range requests are not needed; fall back to full response if present.
        if spec.contains(',') {
            return None;
        }
        let (start, end) = spec.split_once('-')?;
        if start.is_empty() {
            let suffix: u64 = end.trim().parse().ok()?;
            return Some(Self::Suffix(suffix));
        }
        let start: u64 = start.trim().parse().ok()?;
        if end.trim().is_empty() {
            return Some(Self::From(start));
        }
        let end: u64 = end.trim().parse().ok()?;
        Some(Self::FromTo(start, end))
    }

    /// Resolves to inclusive `(start, end)` within a resource of length `total`.
    pub fn resolve(self, total: u64) -> Option<(u64, u64)> {
        if total == 0 {
            return None;
        }
        match self {
            Self::FromTo(start, end) => {
                if start >= total || start > end {
                    return None;
                }
                Some((start, end.min(total - 1)))
            }
            Self::From(start) => {
                if start >= total {
                    return None;
                }
                Some((start, total - 1))
            }
            Self::Suffix(suffix) => {
                if suffix == 0 {
                    return None;
                }
                Some((total.saturating_sub(suffix), total - 1))
            }
        }
    }
}

pub enum GetResult {
    NotFound,
    RangeNotSatisfiable {
        total: u64,
    },
    Hit {
        data: Vec<u8>,
        meta: EntryMeta,
        range: Option<(u64, u64)>,
    },
}

pub enum ChildEntry {
    Dir(String),
    File(String, EntryMeta),
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Stats {
    pub hits: u64,
    pub misses: u64,
    pub puts: u64,
    pub deletes: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub dirty: bool,
    pub objects: u64,
    pub live_bytes: u64,
}

struct WriterState {
    file: File,
    offset: u64,
}

pub struct Store {
    index_path: PathBuf,
    writer: Mutex<WriterState>,
    #[cfg(unix)]
    reader: File,
    #[cfg(not(unix))]
    reader: Mutex<File>,
    index: RwLock<HashMap<String, Entry>>,
    dirty: AtomicBool,
    hits: AtomicU64,
    misses: AtomicU64,
    puts: AtomicU64,
    deletes: AtomicU64,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
}

impl Store {
    pub fn open(dir: &Path) -> Result<Self> {
        fs::create_dir_all(dir).with_context(|| dir.display().to_string())?;
        let data_path = dir.join(DATA_FILE);
        let index_path = dir.join(INDEX_FILE);

        let mut writer_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&data_path)
            .with_context(|| data_path.display().to_string())?;
        let data_len = writer_file
            .seek(SeekFrom::End(0))
            .with_context(|| data_path.display().to_string())?;

        let reader_file = OpenOptions::new()
            .read(true)
            .open(&data_path)
            .with_context(|| data_path.display().to_string())?;

        let (entries, dirty) = if index_path.exists() {
            load_index(&index_path, data_len)?
        } else {
            (HashMap::new(), false)
        };

        Ok(Self {
            index_path,
            writer: Mutex::new(WriterState {
                file: writer_file,
                offset: data_len,
            }),
            #[cfg(unix)]
            reader: reader_file,
            #[cfg(not(unix))]
            reader: Mutex::new(reader_file),
            index: RwLock::new(entries),
            dirty: AtomicBool::new(dirty),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            puts: AtomicU64::new(0),
            deletes: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
            bytes_written: AtomicU64::new(0),
        })
    }

    pub fn put(&self, key: String, data: &[u8]) -> Result<EntryMeta> {
        if let Some(meta) = self.keep_same(&key, data)? {
            return Ok(meta);
        }
        let len = data.len() as u64;
        let offset = {
            let mut writer = self.writer.lock().unwrap_or_else(|it| it.into_inner());
            let offset = writer.offset;
            if !data.is_empty() {
                writer.file.write_all(data).context("cache.dat write")?;
            }
            writer.offset += len;
            offset
        };
        let last_used = now_secs();
        self.index
            .write()
            .unwrap_or_else(|it| it.into_inner())
            .insert(key, Entry::new(offset, len, last_used));
        self.dirty.store(true, Ordering::Release);
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.bytes_written.fetch_add(len, Ordering::Relaxed);
        Ok(EntryMeta {
            offset,
            len,
            last_used,
        })
    }

    /// An object that is there already is no change. Each time sccache starts, it writes
    /// the same `.sccache_check`, and the archive must not be saved again only for that.
    fn keep_same(&self, key: &str, data: &[u8]) -> Result<Option<EntryMeta>> {
        let existing = {
            let index = self.index.read().unwrap_or_else(|it| it.into_inner());
            index.get(key).map(Entry::meta)
        };
        let Some(meta) = existing.filter(|it| it.len == data.len() as u64) else {
            return Ok(None);
        };
        let mut stored = vec![0u8; data.len()];
        self.read_slice(meta.offset, &mut stored)?;
        Ok(if stored == data { self.head(key) } else { None })
    }

    pub fn get(&self, key: &str, range: Option<ByteRange>) -> Result<GetResult> {
        let meta = {
            let index = self.index.read().unwrap_or_else(|it| it.into_inner());
            let Some(entry) = index.get(key) else {
                self.misses.fetch_add(1, Ordering::Relaxed);
                return Ok(GetResult::NotFound);
            };
            entry.last_used.store(now_secs(), Ordering::Relaxed);
            entry.meta()
        };

        let (start, slice_len, resolved_range) = match range {
            Some(byte_range) => match byte_range.resolve(meta.len) {
                Some((start, end)) => (start, end - start + 1, Some((start, end))),
                None => return Ok(GetResult::RangeNotSatisfiable { total: meta.len }),
            },
            None => (0, meta.len, None),
        };

        let mut data = vec![0u8; usize::try_from(slice_len).context("object too large")?];
        if !data.is_empty() {
            self.read_slice(meta.offset + start, &mut data)?;
        }
        self.hits.fetch_add(1, Ordering::Relaxed);
        self.bytes_read.fetch_add(slice_len, Ordering::Relaxed);
        Ok(GetResult::Hit {
            data,
            meta,
            range: resolved_range,
        })
    }

    pub fn head(&self, key: &str) -> Option<EntryMeta> {
        let index = self.index.read().unwrap_or_else(|it| it.into_inner());
        let entry = index.get(key)?;
        entry.last_used.store(now_secs(), Ordering::Relaxed);
        Some(entry.meta())
    }

    pub fn delete(&self, key: &str) -> bool {
        let existed = self
            .index
            .write()
            .unwrap_or_else(|it| it.into_inner())
            .remove(key)
            .is_some();
        if existed {
            self.dirty.store(true, Ordering::Release);
            self.deletes.fetch_add(1, Ordering::Relaxed);
        }
        existed
    }

    pub fn has_prefix(&self, prefix: &str) -> bool {
        if prefix.is_empty() {
            return true;
        }
        let with_slash = format!("{prefix}/");
        self.index
            .read()
            .unwrap_or_else(|it| it.into_inner())
            .keys()
            .any(|key| key.starts_with(&with_slash))
    }

    pub fn list_children(&self, dir_prefix: &str) -> Vec<ChildEntry> {
        let index = self.index.read().unwrap_or_else(|it| it.into_inner());
        let mut dirs = BTreeMap::<String, ()>::new();
        let mut files = BTreeMap::<String, EntryMeta>::new();
        for (key, entry) in index.iter() {
            let rest = if dir_prefix.is_empty() {
                key.as_str()
            } else {
                let Some(rest) = key
                    .strip_prefix(dir_prefix)
                    .and_then(|it| it.strip_prefix('/'))
                else {
                    continue;
                };
                rest
            };
            if let Some((subdir, _)) = rest.split_once('/') {
                let child = if dir_prefix.is_empty() {
                    subdir.to_owned()
                } else {
                    format!("{dir_prefix}/{subdir}")
                };
                dirs.insert(child, ());
            } else if !rest.is_empty() {
                files.insert(key.clone(), entry.meta());
            }
        }
        let mut out = Vec::with_capacity(dirs.len() + files.len());
        for dir in dirs.into_keys() {
            out.push(ChildEntry::Dir(dir));
        }
        for (file, meta) in files {
            out.push(ChildEntry::File(file, meta));
        }
        out
    }

    pub fn read_slice(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.reader
                .read_exact_at(buf, offset)
                .context("cache.dat read")
        }
        #[cfg(not(unix))]
        {
            let mut file = self.reader.lock().unwrap_or_else(|it| it.into_inner());
            file.seek(SeekFrom::Start(offset))
                .context("cache.dat seek")?;
            file.read_exact(buf).context("cache.dat read")
        }
    }

    pub fn stats(&self) -> Stats {
        let index = self.index.read().unwrap_or_else(|it| it.into_inner());
        let objects = index.len() as u64;
        let live_bytes = index.values().map(|it| it.len).sum();
        Stats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            puts: self.puts.load(Ordering::Relaxed),
            deletes: self.deletes.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
            dirty: self.dirty.load(Ordering::Acquire),
            objects,
            live_bytes,
        }
    }

    pub fn is_dirty(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }

    /// Evicts oldest-used entries until total live bytes are within `max_bytes`.
    pub fn evict_to(&self, max_bytes: u64) -> (usize, u64) {
        if max_bytes == 0 {
            return (0, 0);
        }
        let mut index = self.index.write().unwrap_or_else(|it| it.into_inner());
        let mut total: u64 = index.values().map(|it| it.len).sum();
        if total <= max_bytes {
            return (0, 0);
        }
        let mut by_age: Vec<(u64, String, u64)> = index
            .iter()
            .map(|(key, entry)| {
                (
                    entry.last_used.load(Ordering::Relaxed),
                    key.clone(),
                    entry.len,
                )
            })
            .collect();
        by_age.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

        let mut evicted_count = 0usize;
        let mut evicted_bytes = 0u64;
        for (_, key, len) in by_age {
            if total <= max_bytes {
                break;
            }
            if index.remove(&key).is_some() {
                total = total.saturating_sub(len);
                evicted_count += 1;
                evicted_bytes += len;
            }
        }
        (evicted_count, evicted_bytes)
    }

    /// Returns all live entries sorted by file offset for sequential reads during packing.
    pub fn ordered_entries(&self) -> Vec<(String, EntryMeta)> {
        let index = self.index.read().unwrap_or_else(|it| it.into_inner());
        let mut entries: Vec<(String, EntryMeta)> = index
            .iter()
            .map(|(key, entry)| (key.clone(), entry.meta()))
            .collect();
        entries.sort_unstable_by_key(|(_, meta)| meta.offset);
        entries
    }

    pub fn save_index(&self) -> Result<()> {
        {
            let mut writer = self.writer.lock().unwrap_or_else(|it| it.into_inner());
            writer.file.flush().context("cache.dat flush")?;
        }
        let index = self.index.read().unwrap_or_else(|it| it.into_inner());
        let dirty = self.dirty.load(Ordering::Acquire);
        write_index_file(
            &self.index_path,
            dirty,
            index.len(),
            index
                .iter()
                .map(|(key, entry)| (key.as_str(), entry.meta())),
        )
    }
}

pub fn write_index_file<'a>(
    index_path: &Path,
    dirty: bool,
    count: usize,
    entries: impl Iterator<Item = (&'a str, EntryMeta)>,
) -> Result<()> {
    let tmp_path = index_path.with_extension("bin.tmp");
    {
        let file = File::create(&tmp_path).with_context(|| tmp_path.display().to_string())?;
        let mut writer = BufWriter::new(file);
        writer.write_all(INDEX_MAGIC)?;
        writer.write_all(&[u8::from(dirty)])?;
        writer.write_all(&(count as u64).to_le_bytes())?;
        for (key, meta) in entries {
            let key_bytes = key.as_bytes();
            let key_len = u32::try_from(key_bytes.len()).context("cache key too long")?;
            writer.write_all(&key_len.to_le_bytes())?;
            writer.write_all(&meta.offset.to_le_bytes())?;
            writer.write_all(&meta.len.to_le_bytes())?;
            writer.write_all(&meta.last_used.to_le_bytes())?;
            writer.write_all(key_bytes)?;
        }
        writer.flush()?;
    }
    // Windows cannot rename over an existing file with `fs::rename` in some cases if replaced concurrently,
    // though `index.bin` is only replaced sequentially on restore/shutdown. Remove fallback handles Windows.
    if let Err(err) = fs::rename(&tmp_path, index_path) {
        if index_path.exists() {
            let _ = fs::remove_file(index_path);
            fs::rename(&tmp_path, index_path).with_context(|| index_path.display().to_string())?;
        } else {
            return Err(err).with_context(|| index_path.display().to_string());
        }
    }
    Ok(())
}

fn load_index(path: &Path, data_len: u64) -> Result<(HashMap<String, Entry>, bool)> {
    let file = File::open(path).with_context(|| path.display().to_string())?;
    let mut reader = BufReader::new(file);
    let mut magic = [0u8; 8];
    reader.read_exact(&mut magic).context("index magic")?;
    if &magic != INDEX_MAGIC {
        bail!("invalid index magic");
    }
    let mut dirty_byte = [0u8; 1];
    reader.read_exact(&mut dirty_byte)?;
    let dirty = dirty_byte[0] != 0;

    let count = read_u64(&mut reader)? as usize;
    let mut entries = HashMap::with_capacity(count.min(1 << 20));
    for _ in 0..count {
        let key_len = read_u32(&mut reader)? as usize;
        let offset = read_u64(&mut reader)?;
        let len = read_u64(&mut reader)?;
        let last_used = read_u64(&mut reader)?;
        let mut key_bytes = vec![0u8; key_len];
        reader.read_exact(&mut key_bytes)?;
        let key = String::from_utf8(key_bytes).context("index key is not UTF-8")?;
        if offset.checked_add(len).is_none_or(|end| end > data_len) {
            bail!("index entry out of bounds for {key}");
        }
        entries.insert(key, Entry::new(offset, len, last_used));
    }
    Ok((entries, dirty))
}

fn read_u32(reader: &mut impl Read) -> io::Result<u32> {
    let mut buf = [0u8; 4];
    reader.read_exact(&mut buf)?;
    Ok(u32::from_le_bytes(buf))
}

fn read_u64(reader: &mut impl Read) -> io::Result<u64> {
    let mut buf = [0u8; 8];
    reader.read_exact(&mut buf)?;
    Ok(u64::from_le_bytes(buf))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_store_and_index() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        assert!(!store.is_dirty());
        store.put("a/b/obj1".into(), b"hello world").unwrap();
        store.put("a/c/obj2".into(), b"second payload").unwrap();
        assert!(store.is_dirty());

        match store.get("a/b/obj1", None).unwrap() {
            GetResult::Hit { data, .. } => assert_eq!(data, b"hello world"),
            _ => panic!("expected hit"),
        }
        match store
            .get("a/b/obj1", ByteRange::parse("bytes=6-10"))
            .unwrap()
        {
            GetResult::Hit { data, range, .. } => {
                assert_eq!(data, b"world");
                assert_eq!(range, Some((6, 10)));
            }
            _ => panic!("expected partial hit"),
        }
        assert!(matches!(
            store.get("missing", None).unwrap(),
            GetResult::NotFound
        ));
        store.save_index().unwrap();

        let reopened = Store::open(dir.path()).unwrap();
        assert!(reopened.is_dirty());
        assert_eq!(reopened.stats().objects, 2);
        match reopened.get("a/c/obj2", None).unwrap() {
            GetResult::Hit { data, .. } => assert_eq!(data, b"second payload"),
            _ => panic!("expected reopened hit"),
        }
        assert!(reopened.delete("a/b/obj1"));
        assert!(!reopened.delete("a/b/obj1"));
        assert_eq!(reopened.stats().objects, 1);
    }

    #[test]
    fn writing_the_same_again_is_no_change() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let first = store.put("check".into(), b"Hello").unwrap();
        store.dirty.store(false, Ordering::Release);

        let again = store.put("check".into(), b"Hello").unwrap();
        assert_eq!(again.offset, first.offset);
        assert!(!store.is_dirty());
        assert_eq!(store.stats().puts, 1);

        store.put("check".into(), b"World").unwrap();
        assert!(store.is_dirty());
        match store.get("check", None).unwrap() {
            GetResult::Hit { data, .. } => assert_eq!(data, b"World"),
            _ => panic!("expected hit"),
        }
    }

    #[test]
    fn evicts_oldest_used_entries() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        store.put("old".into(), &[1u8; 100]).unwrap();
        store.put("mid".into(), &[2u8; 100]).unwrap();
        store.put("new".into(), &[3u8; 100]).unwrap();
        {
            let index = store.index.read().unwrap();
            index["old"].last_used.store(10, Ordering::Relaxed);
            index["mid"].last_used.store(20, Ordering::Relaxed);
            index["new"].last_used.store(30, Ordering::Relaxed);
        }
        let (count, bytes) = store.evict_to(200);
        assert_eq!(count, 1);
        assert_eq!(bytes, 100);
        assert!(store.head("old").is_none());
        assert!(store.head("mid").is_some());
        assert!(store.head("new").is_some());
    }

    #[test]
    fn parses_byte_ranges() {
        assert_eq!(
            ByteRange::parse("bytes=0-9").unwrap().resolve(100),
            Some((0, 9))
        );
        assert_eq!(
            ByteRange::parse("bytes=90-999").unwrap().resolve(100),
            Some((90, 99))
        );
        assert_eq!(
            ByteRange::parse("bytes=50-").unwrap().resolve(100),
            Some((50, 99))
        );
        assert_eq!(
            ByteRange::parse("bytes=-10").unwrap().resolve(100),
            Some((90, 99))
        );
        assert_eq!(ByteRange::parse("bytes=100-").unwrap().resolve(100), None);
        assert_eq!(ByteRange::parse("bytes=5-2").unwrap().resolve(100), None);
    }
}
