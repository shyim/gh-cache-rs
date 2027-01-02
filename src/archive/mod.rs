//! Tar archives, compressed with zstd, that are written and read as a stream.

pub mod frame;
pub mod pack;
pub mod unpack;

use std::thread::available_parallelism;

pub fn cpus() -> usize {
    available_parallelism().map_or(2, |it| it.get())
}
