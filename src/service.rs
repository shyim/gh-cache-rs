//! The cache service, version 2. It hands out signed URLs of blobs in Azure.

use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::actions::{self, env_var};
use crate::http;

pub struct Service {
    base: String,
    token: String,
}

pub struct Hit {
    pub key: String,
    pub url: String,
}

pub enum Reservation {
    /// Where to upload to.
    Granted(String),
    /// Somebody else has the key, or nobody may write.
    Refused(String),
}

pub fn is_available() -> bool {
    env_var("ACTIONS_RESULTS_URL").is_some() && env_var("ACTIONS_CACHE_SERVICE_V2").is_some()
}

/// The same as in `@actions/cache` where zstd is installed, so both find the caches of the other.
pub fn version(paths: &[String], is_cross_os: bool) -> String {
    let mut parts: Vec<&str> = paths.iter().map(String::as_str).collect();
    parts.push("zstd-without-long");
    if cfg!(windows) && !is_cross_os {
        parts.push("windows-only");
    }
    parts.push("1.0");
    let digest = Sha256::digest(parts.join("|"));
    digest.iter().map(|it| format!("{it:02x}")).collect()
}

/// The service answers with the names of the protobuf fields, in either spelling.
fn field<'a>(body: &'a Value, snake: &str, camel: &str) -> &'a Value {
    body.get(snake).unwrap_or(&body[camel])
}

fn text(value: &Value) -> String {
    value.as_str().unwrap_or_default().to_owned()
}

impl Service {
    pub fn from_env() -> Result<Self> {
        let base = env_var("ACTIONS_RESULTS_URL").context("ACTIONS_RESULTS_URL is not set")?;
        let token = env_var("ACTIONS_RUNTIME_TOKEN").context("ACTIONS_RUNTIME_TOKEN is not set")?;
        Ok(Self {
            base: base.trim_end_matches('/').to_owned(),
            token,
        })
    }

    fn call(&self, method: &str, request: &Value) -> Result<Value> {
        let url = format!(
            "{}/twirp/github.actions.results.api.v1.CacheService/{method}",
            self.base
        );
        let body = request.to_string();
        let mut response = http::with_retries(method, || {
            http::agent()
                .post(&url)
                .header("Content-Type", "application/json")
                .header("Authorization", format!("Bearer {}", self.token))
                .send(&body)
        })?;
        let text = response.body_mut().read_to_string()?;
        let body: Value =
            serde_json::from_str(&text).with_context(|| format!("{method}: not JSON"))?;
        for url in [
            field(&body, "signed_upload_url", "signedUploadUrl"),
            field(&body, "signed_download_url", "signedDownloadUrl"),
        ] {
            mask_signature(url.as_str().unwrap_or_default());
        }
        Ok(body)
    }

    pub fn find(&self, key: &str, restore_keys: &[String], version: &str) -> Result<Option<Hit>> {
        let request = json!({ "key": key, "restore_keys": restore_keys, "version": version });
        let body = self.call("GetCacheEntryDownloadURL", &request)?;
        if body["ok"] != true {
            actions::debug(|| format!("Cache not found for version {version}"));
            return Ok(None);
        }
        let hit = Hit {
            key: text(field(&body, "matched_key", "matchedKey")),
            url: text(field(&body, "signed_download_url", "signedDownloadUrl")),
        };
        if hit.key.is_empty() || hit.url.is_empty() {
            bail!("GetCacheEntryDownloadURL: incomplete response");
        }
        Ok(Some(hit))
    }

    pub fn reserve(&self, key: &str, version: &str) -> Result<Reservation> {
        let request = json!({ "key": key, "version": version });
        let body = self.call("CreateCacheEntry", &request)?;
        let url = text(field(&body, "signed_upload_url", "signedUploadUrl"));
        if body["ok"] != true || url.is_empty() {
            return Ok(Reservation::Refused(text(&body["message"])));
        }
        Ok(Reservation::Granted(url))
    }

    pub fn finalize(&self, key: &str, version: &str, size: u64) -> Result<()> {
        // 64-bit numbers are strings in the JSON of protobuf.
        let request = json!({ "key": key, "version": version, "size_bytes": size.to_string() });
        let body = self.call("FinalizeCacheEntryUpload", &request)?;
        if body["ok"] == true {
            return Ok(());
        }
        let message = text(&body["message"]);
        Err(if message.is_empty() {
            anyhow!(
                "Unable to finalize cache with key {key}, another job may be finalizing this cache."
            )
        } else {
            anyhow!(message)
        })
    }
}

fn mask_signature(url: &str) {
    let query = url.split_once('?').map_or("", |it| it.1);
    for signature in query.split('&').filter_map(|it| it.strip_prefix("sig=")) {
        actions::mask(signature);
        actions::mask(&percent_decoded(signature));
    }
}

fn percent_decoded(text: &str) -> String {
    let (bytes, mut out, mut at) = (text.as_bytes(), Vec::new(), 0);
    while let Some(&byte) = bytes.get(at) {
        let code = (byte == b'%')
            .then(|| text.get(at + 1..at + 3))
            .flatten()
            .and_then(|it| u8::from_str_radix(it, 16).ok());
        out.push(code.unwrap_or(byte));
        at += if code.is_some() { 3 } else { 1 };
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg(unix)]
    fn version_is_that_of_the_toolkit() {
        // printf 'node_modules|~/.npm|zstd-without-long|1.0' | sha256sum
        let paths = ["node_modules", "~/.npm"].map(str::to_owned);
        assert_eq!(
            version(&paths, false),
            "1cbc60d75cb9cbdfdc7cee051451c7a3706c8311eed5c886ca3ea62cbc8efee6"
        );
    }

    #[test]
    fn decodes_signatures() {
        assert_eq!(percent_decoded("a%2Bb%3D%zz%"), "a+b=%zz%");
    }
}
