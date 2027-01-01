//! Files to a stream. Threads read and make headers, the order stays.

use std::fs::{self, File, Metadata};
use std::io::Read;
use std::ops::Range;
use std::path::{Component, Path, PathBuf};
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result, anyhow, bail};
use bun_zstd_decoder::Output;
use bun_zstd_encoder::{Spare, compress_bound};
use tar::{EntryType, Header};

use super::cpus;
use super::frame::{CONTENT_LEN_MAX, MARKER_LEN, Marker};
use crate::ordered::Ordered;

const LEVEL: i32 = 3;
/// How much of the archive is in a frame, more or less. Less makes the archive larger, more takes more memory.
const UNIT_LEN: u64 = 8 << 20;
const TAR_BLOCK: usize = 512;

enum Kind {
    File {
        len: u64,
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
    #[cfg(unix)]
    inodes: std::collections::HashMap<(u64, u64), usize>,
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

impl Contents {
    pub fn add(&mut self, root: &Path, base: &Path) -> Result<()> {
        let metadata = fs::symlink_metadata(root).with_context(|| root.display().to_string())?;
        self.visit(root.to_owned(), bytes_of(&relative(root, base)), &metadata)
    }

    fn visit(&mut self, path: PathBuf, name: Vec<u8>, metadata: &Metadata) -> Result<()> {
        let kind = if metadata.is_dir() {
            Kind::Directory
        } else if metadata.is_symlink() {
            let target = fs::read_link(&path).with_context(|| path.display().to_string())?;
            let target = bytes_of(&target);
            Kind::Symlink { target }
        } else if metadata.is_file() {
            self.hardlink(metadata).unwrap_or(Kind::File {
                len: metadata.len(),
            })
        } else {
            // Sockets and the like.
            return Ok(());
        };
        let is_directory = matches!(kind, Kind::Directory);
        let modified = metadata.modified().ok();
        let modified = modified.and_then(|it| it.duration_since(UNIX_EPOCH).ok());
        #[cfg(unix)]
        let (mode, owner) = {
            use std::os::unix::fs::MetadataExt;
            (
                metadata.mode() & 0o7777,
                [metadata.uid(), metadata.gid()].map(u64::from),
            )
        };
        #[cfg(not(unix))]
        let (mode, owner) = (if is_directory { 0o755 } else { 0o644 }, [0, 0]);
        self.entries.push(Entry {
            path: path.clone(),
            name: name.clone(),
            kind,
            mode,
            owner,
            modified: modified.map_or((0, 0), |it| (it.as_secs(), it.subsec_nanos())),
        });
        if !is_directory {
            return Ok(());
        }
        let children = fs::read_dir(&path).with_context(|| path.display().to_string())?;
        for child in children {
            let child = child.with_context(|| path.display().to_string())?;
            let path = child.path();
            // Of the link itself, if it is one.
            let metadata = child
                .metadata()
                .with_context(|| path.display().to_string())?;
            let name = [&name, &b"/"[..], &bytes_of(Path::new(&child.file_name()))].concat();
            self.visit(path, name, &metadata)?;
        }
        Ok(())
    }

    #[cfg(unix)]
    fn hardlink(&mut self, metadata: &Metadata) -> Option<Kind> {
        use std::os::unix::fs::MetadataExt;
        if metadata.nlink() < 2 {
            return None;
        }
        let next = self.entries.len();
        let first = *(self.inodes)
            .entry((metadata.dev(), metadata.ino()))
            .or_insert(next);
        let target = self.entries.get(first)?.name.clone();
        Some(Kind::Hardlink { target })
    }

    #[cfg(not(unix))]
    fn hardlink(&mut self, _: &Metadata) -> Option<Kind> {
        None
    }

    fn units(&self) -> Vec<Unit> {
        let (mut units, mut start, mut len) = (Vec::new(), 0, 0);
        for (index, entry) in self.entries.iter().enumerate() {
            let file_len = match entry.kind {
                Kind::File { len } => len,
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

    fn write(&self, unit: &Unit, out: &mut Vec<u8>) -> Result<()> {
        match unit {
            Unit::Entries(range) => {
                for entry in &self.entries[range.clone()] {
                    entry.write_header(out)?;
                    if let Kind::File { len } = entry.kind {
                        entry.write_content(0, len, out)?;
                        pad(out);
                    }
                }
            }
            Unit::Piece { index, offset } => {
                let entry = &self.entries[*index];
                let Kind::File { len } = entry.kind else {
                    bail!("only files have pieces");
                };
                if *offset == 0 {
                    entry.write_header(out)?;
                }
                let end = len.min(offset + UNIT_LEN);
                entry.write_content(*offset, end - offset, out)?;
                // All pieces but the last one are whole blocks, as are headers.
                pad(out);
            }
        }
        Ok(())
    }

    /// The unit as a frame of its own, behind its marker.
    fn compress(
        &self,
        unit: &Unit,
        is_last: bool,
        raw: &mut Vec<u8>,
        encoder: &mut Spare,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        raw.clear();
        self.write(unit, raw)?;
        if is_last {
            raw.resize(raw.len() + 2 * TAR_BLOCK, 0);
        }
        if raw.len() as u64 > CONTENT_LEN_MAX {
            bail!("the names of these files are too long");
        }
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

    /// Hands out the compressed archive in parts of `part_len`, but for the last one, and returns its length.
    pub fn pack(
        &self,
        part_len: usize,
        mut buffer: impl FnMut() -> Vec<u8>,
        mut send: impl FnMut(Vec<u8>) -> Result<()>,
    ) -> Result<u64> {
        let units = self.units();
        // They also wait for the disk, so there are some more where cores are few.
        let workers = cpus().clamp(4, 32);
        let ordered = Ordered::new(units.len(), 2 * workers);
        let (give_back, spare) = crossbeam_channel::bounded::<Vec<u8>>(2 * workers);

        std::thread::scope(|scope| {
            let _guard = ordered.stop_on_drop();
            for _ in 0..workers.min(units.len()) {
                scope.spawn(|| {
                    let (mut raw, mut encoder) = (Vec::new(), Spare::default());
                    ordered.work(|index| {
                        let mut out = spare.try_recv().unwrap_or_default();
                        let is_last = index + 1 == units.len();
                        self.compress(&units[index], is_last, &mut raw, &mut encoder, &mut out)?;
                        Ok(out)
                    })
                });
            }

            let (mut part, mut total) = (buffer(), 0);
            while let Some(frame) = ordered.take()? {
                total += frame.len() as u64;
                let mut rest = &frame[..];
                while !rest.is_empty() {
                    let (now, later) = rest.split_at(rest.len().min(part_len - part.len()));
                    part.extend_from_slice(now);
                    rest = later;
                    if part.len() == part_len {
                        send(std::mem::replace(&mut part, buffer()))?;
                    }
                }
                let _ = give_back.try_send(frame);
            }
            if !part.is_empty() {
                send(part)?;
            }
            Ok(total)
        })
    }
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

/// A length that counts itself, a name and a value.
fn pax_record(records: &mut Vec<u8>, name: &str, value: &[u8]) {
    let rest = name.len() + value.len() + 3;
    let mut len = rest + 1;
    while rest + len.to_string().len() != len {
        len = rest + len.to_string().len();
    }
    records.extend_from_slice(format!("{len} {name}=").as_bytes());
    records.extend_from_slice(value);
    records.push(b'\n');
}

impl Entry {
    fn write_header(&self, out: &mut Vec<u8>) -> Result<()> {
        const NAME_MAX: usize = 100;
        /// What fits into 7 and 11 octal digits.
        const ID_MAX: u64 = 0o777_7777;
        const LEN_MAX: u64 = 0o777_7777_7777;

        let mut name = self.name.clone();
        let (kind, target, len): (_, &[u8], _) = match &self.kind {
            Kind::File { len } => (EntryType::Regular, &[], *len),
            Kind::Directory => (EntryType::Directory, &[], 0),
            Kind::Symlink { target } => (EntryType::Symlink, target, 0),
            Kind::Hardlink { target } => (EntryType::Link, target, 0),
        };
        if kind == EntryType::Directory {
            name.push(b'/');
        }

        let mut records = Vec::new();
        for (key, value) in [("path", &name[..]), ("linkpath", target)] {
            if value.len() > NAME_MAX || !value.is_ascii() {
                pax_record(&mut records, key, value);
            }
        }
        if len > LEN_MAX {
            pax_record(&mut records, "size", len.to_string().as_bytes());
        }
        for (key, id) in ["uid", "gid"].into_iter().zip(self.owner) {
            if id > ID_MAX {
                pax_record(&mut records, key, id.to_string().as_bytes());
            }
        }
        // Cargo and make compare these times.
        let (seconds, nanos) = self.modified;
        if nanos != 0 {
            let time = format!("{seconds}.{nanos:09}");
            pax_record(&mut records, "mtime", time.trim_end_matches('0').as_bytes());
        }
        if !records.is_empty() {
            let mut header = Header::new_ustar();
            header.set_entry_type(EntryType::XHeader);
            header.set_size(records.len() as u64);
            header.set_mode(0o644);
            put_name(&mut header.as_old_mut().name, b"PaxHeaders/entry");
            header.set_cksum();
            out.extend_from_slice(header.as_bytes());
            out.extend_from_slice(&records);
            pad(out);
        }

        let mut header = Header::new_ustar();
        header.set_entry_type(kind);
        header.set_mode(self.mode);
        header.set_size(if len > LEN_MAX { 0 } else { len });
        header.set_mtime(seconds.min(LEN_MAX));
        header.set_uid(self.owner[0].min(ID_MAX));
        header.set_gid(self.owner[1].min(ID_MAX));
        put_name(&mut header.as_old_mut().name, &name);
        put_name(&mut header.as_old_mut().linkname, target);
        header.set_cksum();
        out.extend_from_slice(header.as_bytes());
        Ok(())
    }

    fn write_content(&self, offset: u64, len: u64, out: &mut Vec<u8>) -> Result<()> {
        if len == 0 {
            return Ok(());
        }
        let context = || self.path.display().to_string();
        let mut file = File::open(&self.path).with_context(context)?;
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

fn put_name(field: &mut [u8; 100], name: &[u8]) {
    let len = name.len().min(field.len());
    field[..len].copy_from_slice(&name[..len]);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pax_records_count_themselves() {
        for len in 0..1100 {
            let mut record = Vec::new();
            pax_record(&mut record, "path", &vec![b'x'; len]);
            let text = String::from_utf8(record).unwrap();
            assert_eq!(text.split_once(' ').unwrap().0.parse(), Ok(text.len()));
        }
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
}
