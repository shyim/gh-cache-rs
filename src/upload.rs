//! Puts a blob together from blocks that are uploaded at the same time.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{Scope, ScopedJoinHandle};

use anyhow::{Error, Result, anyhow};
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use crossbeam_channel::{Receiver, Sender, bounded};

use crate::http;

pub const BLOCK_LEN: usize = 16 << 20;
pub const CONNECTIONS: usize = 8;
const API_VERSION: &str = "2021-08-06";

pub struct Target {
    url: String,
    error: Mutex<Option<Error>>,
    has_failed: AtomicBool,
}

impl Target {
    pub fn new(url: String) -> Self {
        Self {
            url,
            error: Mutex::new(None),
            has_failed: AtomicBool::new(false),
        }
    }

    fn put(&self, query: &str, kind: &str, bytes: &[u8]) -> Result<()> {
        let separator = if self.url.contains('?') { '&' } else { '?' };
        let url = match query {
            "" => self.url.clone(),
            _ => format!("{}{separator}{query}", self.url),
        };
        http::with_retries("Upload", || {
            let mut request = http::agent()
                .put(&url)
                .header("x-ms-version", API_VERSION)
                .header("Content-Type", kind);
            if query.is_empty() {
                request = request.header("x-ms-blob-type", "BlockBlob");
            }
            request.send(bytes)
        })?;
        Ok(())
    }

    fn put_block(&self, index: usize, bytes: &[u8]) -> Result<()> {
        let id = block_id(index).replace('=', "%3D").replace('+', "%2B");
        let query = format!("comp=block&blockid={id}");
        self.put(&query, "application/octet-stream", bytes)
    }

    fn put_block_list(&self, count: usize) -> Result<()> {
        let ids: String = (0..count)
            .map(|it| format!("<Latest>{}</Latest>", block_id(it)))
            .collect();
        let list =
            format!("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>{ids}</BlockList>");
        self.put("comp=blocklist", "application/xml", list.as_bytes())
    }

    fn fail(&self, error: Error) {
        self.error.lock().unwrap().get_or_insert(error);
        self.has_failed.store(true, Ordering::Release);
    }

    fn take_error(&self) -> Result<()> {
        match self.error.lock().unwrap().take() {
            Some(error) => Err(error),
            None if self.has_failed.load(Ordering::Acquire) => Err(anyhow!("Upload: failed")),
            None => Ok(()),
        }
    }
}

/// All of them have to have the same length.
fn block_id(index: usize) -> String {
    BASE64_STANDARD.encode(format!("{index:09}"))
}

/// Takes the blocks in order.
pub struct Upload<'scope, 'env> {
    scope: &'scope Scope<'scope, 'env>,
    target: &'env Target,
    /// Until there is a second one, this may be all.
    first: Option<Vec<u8>>,
    count: usize,
    blocks: Sender<(usize, Vec<u8>)>,
    receiver: Receiver<(usize, Vec<u8>)>,
    spare: (Sender<Vec<u8>>, Receiver<Vec<u8>>),
    threads: Vec<ScopedJoinHandle<'scope, ()>>,
}

impl<'scope, 'env> Upload<'scope, 'env> {
    pub fn new(scope: &'scope Scope<'scope, 'env>, target: &'env Target) -> Self {
        // No queue: a block that waits is memory that nobody works on.
        let (blocks, receiver) = bounded(1);
        Self {
            scope,
            target,
            first: None,
            count: 0,
            blocks,
            receiver,
            spare: bounded(CONNECTIONS + 2),
            threads: Vec::new(),
        }
    }

    /// An empty buffer for the next block.
    pub fn buffer(&self) -> Vec<u8> {
        let spare = self.spare.1.try_recv();
        spare.unwrap_or_else(|_| Vec::with_capacity(BLOCK_LEN))
    }

    pub fn push(&mut self, block: Vec<u8>) -> Result<()> {
        self.target.take_error()?;
        let index = self.count;
        self.count += 1;
        if index == 0 {
            self.first = Some(block);
            return Ok(());
        }
        if let Some(first) = self.first.take() {
            self.send(0, first)?;
        }
        self.send(index, block)
    }

    fn send(&mut self, index: usize, block: Vec<u8>) -> Result<()> {
        if self.threads.len() < CONNECTIONS {
            let (target, blocks, spare) =
                (self.target, self.receiver.clone(), self.spare.0.clone());
            self.threads.push(self.scope.spawn(move || {
                for (index, mut block) in blocks {
                    // After a failure, the rest is only drained, so that the sender is not stuck.
                    if target.has_failed.load(Ordering::Acquire) {
                        continue;
                    }
                    if let Err(error) = target.put_block(index, &block) {
                        target.fail(error);
                    }
                    block.clear();
                    let _ = spare.try_send(block);
                }
            }));
        }
        self.blocks
            .send((index, block))
            .map_err(|_| anyhow!("Upload: nobody is left"))
    }

    pub fn finish(self) -> Result<()> {
        if self.count <= 1 {
            let bytes = self.first.unwrap_or_default();
            return self.target.put("", "application/octet-stream", &bytes);
        }
        drop(self.blocks);
        for thread in self.threads {
            thread.join().map_err(|_| anyhow!("Upload: panicked"))?;
        }
        self.target.take_error()?;
        self.target.put_block_list(self.count)
    }
}
