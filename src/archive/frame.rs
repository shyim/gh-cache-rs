//! What is in front of each zstd frame, so that threads can decompress them at the same time.
//!
//! zstd skips it: for everybody else, these are ordinary archives.

/// The magic number of a skippable frame, its length, and who made it.
const START: [u8; 11] = *b"\x50\x2A\x4D\x18\x08\x00\x00\x00ghc";
const MORE: u8 = b'+';
const LAST: u8 = b'.';
pub const MARKER_LEN: usize = START.len() + 1 + size_of::<u32>();

/// More than any frame that we make. Nobody can make us reserve more.
pub const CONTENT_LEN_MAX: u64 = 64 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Marker {
    /// Of the compressed frame that follows.
    pub len: u32,
    /// Without it, an archive that was cut between two frames would look complete.
    pub is_last: bool,
}

impl Marker {
    pub fn to_bytes(self) -> [u8; MARKER_LEN] {
        let mut bytes = [0; MARKER_LEN];
        let (start, rest) = bytes.split_at_mut(START.len());
        start.copy_from_slice(&START);
        rest[0] = if self.is_last { LAST } else { MORE };
        rest[1..].copy_from_slice(&self.len.to_le_bytes());
        bytes
    }

    pub fn parse(bytes: &[u8]) -> Option<Self> {
        let (kind, len) = bytes.strip_prefix(&START)?.split_first()?;
        let is_last = match *kind {
            LAST => true,
            MORE => false,
            _ => return None,
        };
        let len = u32::from_le_bytes(*len.first_chunk()?);
        Some(Self { len, is_last })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markers_come_back() {
        for is_last in [false, true] {
            let marker = Marker {
                len: 70_000,
                is_last,
            };
            let mut bytes = marker.to_bytes().to_vec();
            assert_eq!(Marker::parse(&bytes[..MARKER_LEN - 1]), None);
            bytes.extend_from_slice(b"frame");
            assert_eq!(Marker::parse(&bytes), Some(marker));
        }
        // An ordinary frame, and the marker of pzstd.
        assert_eq!(
            Marker::parse(&[0x28, 0xB5, 0x2F, 0xFD, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
            None
        );
        assert_eq!(
            Marker::parse(b"\x50\x2A\x4D\x18\x04\x00\x00\x00\x10\x00\x00\x00\x28\xB5\x2F\xFD"),
            None
        );
    }
}
