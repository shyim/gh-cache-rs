//! Gets a blob in ranges, over several connections.

use std::io::Read;
use std::sync::Mutex;

use anyhow::{Context, Result, anyhow, bail};

use crate::actions;
use crate::http::{self, ATTEMPTS, Response};
use crate::ordered::Ordered;

const SEGMENT_LEN: u64 = 4 << 20;
pub const CONNECTIONS: usize = 32;
/// How many segments are in memory.
const WINDOW: usize = 48;

pub struct Download<'a> {
    url: &'a str,
    pub len: u64,
    segments: Ordered<Vec<u8>>,
    /// The response to the first request, which has told how long the blob is.
    first: Mutex<Option<Response>>,
    is_ranged: bool,
    spare: Mutex<Vec<Vec<u8>>>,
}

fn request(url: &str, start: u64, end: u64) -> Result<Response, ureq::Error> {
    http::agent()
        .get(url)
        .header("Range", format!("bytes={start}-{}", end - 1))
        .header("Accept-Encoding", "identity")
        .call()
}

fn header<'a>(response: &'a Response, name: &str) -> Option<&'a str> {
    response.headers().get(name)?.to_str().ok()
}

/// The first position in a `Content-Range`, and the length of everything.
fn content_range(response: &Response) -> Option<(u64, u64)> {
    let (range, len) = header(response, "Content-Range")?
        .strip_prefix("bytes ")?
        .split_once('/')?;
    Some((range.split_once('-')?.0.parse().ok()?, len.parse().ok()?))
}

impl<'a> Download<'a> {
    pub fn start(url: &'a str) -> Result<Self> {
        let first = http::with_retries("Download", || request(url, 0, SEGMENT_LEN))?;
        let is_ranged = first.status().as_u16() == 206;
        let len = if is_ranged {
            content_range(&first).map(|it| it.1)
        } else {
            header(&first, "Content-Length").and_then(|it| it.parse().ok())
        };
        let len = len.context("Download: the server does not tell how long the archive is")?;
        let count = len.div_ceil(SEGMENT_LEN) as usize;
        Ok(Self {
            url,
            len,
            segments: Ordered::new(count, WINDOW),
            first: Mutex::new(Some(first)),
            is_ranged,
            spare: Mutex::new(Vec::new()),
        })
    }

    pub fn connections(&self) -> usize {
        if self.is_ranged {
            (self.len.div_ceil(SEGMENT_LEN) as usize).clamp(1, CONNECTIONS)
        } else {
            1
        }
    }

    /// For each of the [`connections`](Self::connections), in a thread of its own.
    pub fn run(&self) {
        // Without ranges, one response has all segments, one after the other.
        let mut whole = None;
        self.segments.work(|index| {
            let start = index as u64 * SEGMENT_LEN;
            let end = self.len.min(start + SEGMENT_LEN);
            let mut first = None;
            if index == 0 {
                first = self.first.lock().unwrap().take();
            }
            let mut bytes = self.spare.lock().unwrap().pop().unwrap_or_default();
            bytes.clear();
            bytes.reserve_exact((end - start) as usize);
            if self.is_ranged {
                self.fetch(first, start, end, &mut bytes)?;
            } else {
                let response = match &mut whole {
                    Some(it) => it,
                    empty => empty.insert(first.context("Download: no response")?),
                };
                read_up_to(response, end - start, &mut bytes)?;
                if bytes.len() as u64 != end - start {
                    bail!("Download: ended early");
                }
            }
            Ok(bytes)
        });
    }

    fn fetch(
        &self,
        mut response: Option<Response>,
        start: u64,
        end: u64,
        bytes: &mut Vec<u8>,
    ) -> Result<()> {
        let mut attempt = 0;
        loop {
            // Goes on where the last attempt has stopped.
            let position = start + bytes.len() as u64;
            let result = match response.take() {
                Some(it) => Ok(it),
                None => request(self.url, position, end),
            };
            let error = match result {
                Ok(response) if response.status().as_u16() == 206 => {
                    if content_range(&response) != Some((position, self.len)) {
                        bail!("Download: got another range than asked for");
                    }
                    let mut response = response;
                    match read_up_to(&mut response, end - position, bytes) {
                        Ok(()) if start + bytes.len() as u64 == end => return Ok(()),
                        Ok(()) => anyhow!("Download: ended early"),
                        Err(error) => error,
                    }
                }
                Ok(response) => {
                    let is_transient = http::is_transient(response.status().as_u16());
                    let error = http::failure("Download", response);
                    if !is_transient {
                        return Err(error);
                    }
                    error
                }
                Err(error) => anyhow!("Download: {}", http::redacted(&error)),
            };
            if start + bytes.len() as u64 > position {
                attempt = 0;
            }
            if attempt + 1 == ATTEMPTS {
                return Err(error);
            }
            actions::debug(|| format!("{error}, trying again from {position}"));
            http::back_off(attempt);
            attempt += 1;
        }
    }

    pub fn next(&self) -> Result<Option<Vec<u8>>> {
        self.segments.take()
    }

    pub fn recycle(&self, segment: Vec<u8>) {
        self.spare.lock().unwrap().push(segment);
    }

    pub fn stop_on_drop(&self) -> impl Drop + '_ {
        self.segments.stop_on_drop()
    }
}

fn read_up_to(response: &mut Response, len: u64, bytes: &mut Vec<u8>) -> Result<()> {
    response
        .body_mut()
        .as_reader()
        .take(len)
        .read_to_end(bytes)
        .context("Download")?;
    Ok(())
}
