//! Lightweight HTTP/1.1 + WebDAV server backed by [`Store`].

use std::io::{self, BufRead, BufReader, BufWriter, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use serde_json::json;

use super::store::{ByteRange, ChildEntry, EntryMeta, GetResult, Store};

const MAX_HEADER_BYTES: usize = 64 << 10;
const MAX_BODY_BYTES: usize = 512 << 20;
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

pub const HEALTH_PATH: &str = "/_gh_cache/health";
pub const SHUTDOWN_PATH: &str = "/_gh_cache/shutdown";
pub const TOKEN_HEADER: &str = "x-gh-cache-token";

struct ServerState {
    store: Arc<Store>,
    read_only: bool,
    control_token: String,
    shutdown: AtomicBool,
    active_requests: AtomicUsize,
    wake_addr: SocketAddr,
}

pub fn serve(
    listener: TcpListener,
    store: Arc<Store>,
    read_only: bool,
    control_token: String,
) -> Result<()> {
    let local_addr = listener.local_addr()?;
    let wake_addr = match local_addr {
        SocketAddr::V4(addr) if addr.ip().is_unspecified() => {
            SocketAddr::from(([127, 0, 0, 1], addr.port()))
        }
        SocketAddr::V6(addr) if addr.ip().is_unspecified() => {
            SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], addr.port()))
        }
        other => other,
    };

    let state = Arc::new(ServerState {
        store,
        read_only,
        control_token,
        shutdown: AtomicBool::new(false),
        active_requests: AtomicUsize::new(0),
        wake_addr,
    });

    for incoming in listener.incoming() {
        if state.shutdown.load(Ordering::Acquire) {
            break;
        }
        let stream = match incoming {
            Ok(stream) => stream,
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) => {
                if state.shutdown.load(Ordering::Acquire) {
                    break;
                }
                eprintln!("accept error: {err}");
                continue;
            }
        };
        let state = Arc::clone(&state);
        std::thread::spawn(move || {
            let _ = handle_connection(stream, &state);
        });
    }
    drop(listener);

    // Give the shutdown response thread a brief moment to finish writing & flushing.
    let deadline = Instant::now() + SHUTDOWN_DRAIN_TIMEOUT;
    while state.active_requests.load(Ordering::Acquire) > 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

struct ActiveGuard<'a>(&'a AtomicUsize);

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn handle_connection(stream: TcpStream, state: &ServerState) -> io::Result<()> {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(IDLE_TIMEOUT));
    let _ = stream.set_write_timeout(Some(IDLE_TIMEOUT));

    let write_stream = stream.try_clone()?;
    let mut reader = BufReader::with_capacity(16 * 1024, stream);
    let mut writer = BufWriter::with_capacity(16 * 1024, write_stream);

    while let Some(req) = read_request_head(&mut reader)? {
        state.active_requests.fetch_add(1, Ordering::AcqRel);
        let _guard = ActiveGuard(&state.active_requests);

        let keep_alive = req.keep_alive && !state.shutdown.load(Ordering::Acquire);
        let should_continue = handle_request(req, &mut reader, &mut writer, state, keep_alive)?;
        writer.flush()?;

        if !should_continue || state.shutdown.load(Ordering::Acquire) {
            break;
        }
    }
    Ok(())
}

struct RequestHead {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    keep_alive: bool,
}

impl RequestHead {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    fn is_chunked(&self) -> bool {
        self.headers
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case("transfer-encoding"))
            .any(|(_, v)| v.to_ascii_lowercase().contains("chunked"))
    }

    fn content_length(&self) -> Option<usize> {
        self.header("content-length")
            .and_then(|v| v.trim().parse().ok())
    }

    fn expects_continue(&self) -> bool {
        self.header("expect")
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("100-continue"))
    }
}

fn read_request_head(reader: &mut BufReader<TcpStream>) -> io::Result<Option<RequestHead>> {
    let mut total_bytes = 0usize;
    let mut request_line = String::new();
    loop {
        request_line.clear();
        let n = match reader.read_line(&mut request_line) {
            Ok(0) => return Ok(None),
            Ok(n) => n,
            Err(err)
                if matches!(
                    err.kind(),
                    ErrorKind::WouldBlock
                        | ErrorKind::TimedOut
                        | ErrorKind::ConnectionReset
                        | ErrorKind::ConnectionAborted
                        | ErrorKind::BrokenPipe
                ) =>
            {
                return Ok(None);
            }
            Err(err) => return Err(err),
        };
        total_bytes += n;
        if total_bytes > MAX_HEADER_BYTES {
            return Err(io::Error::new(ErrorKind::InvalidData, "headers too large"));
        }
        // RFC 9112 allows leading empty lines before the request-line.
        if !request_line.trim().is_empty() {
            break;
        }
    }

    let mut parts = request_line.trim_end_matches(['\r', '\n']).split(' ');
    let method = parts.next().unwrap_or_default().to_owned();
    let target = parts.next().unwrap_or_default().to_owned();
    let version = parts.next().unwrap_or("HTTP/1.1");
    if method.is_empty() || target.is_empty() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "malformed request line",
        ));
    }

    let mut headers = Vec::new();
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            return Ok(None);
        }
        total_bytes += n;
        if total_bytes > MAX_HEADER_BYTES {
            return Err(io::Error::new(ErrorKind::InvalidData, "headers too large"));
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((name, value)) = trimmed.split_once(':') {
            headers.push((name.trim().to_ascii_lowercase(), value.trim().to_owned()));
        }
    }

    let conn = headers
        .iter()
        .find(|(k, _)| k == "connection")
        .map(|(_, v)| v.to_ascii_lowercase());
    let keep_alive = match version {
        "HTTP/1.0" => conn.as_deref().is_some_and(|v| v.contains("keep-alive")),
        _ => !conn.as_deref().is_some_and(|v| v.contains("close")),
    };

    Ok(Some(RequestHead {
        method,
        target,
        headers,
        keep_alive,
    }))
}

fn read_body(
    req: &RequestHead,
    reader: &mut BufReader<TcpStream>,
    writer: &mut BufWriter<TcpStream>,
) -> Result<Vec<u8>, BodyError> {
    if req.expects_continue() {
        writer
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
            .and_then(|()| writer.flush())
            .map_err(BodyError::Io)?;
    }

    if req.is_chunked() {
        let mut body = Vec::new();
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).map_err(BodyError::Io)?;
            if n == 0 {
                return Err(BodyError::BadRequest);
            }
            let size_hex = line
                .trim_end_matches(['\r', '\n'])
                .split(';')
                .next()
                .unwrap_or_default()
                .trim();
            let size = usize::from_str_radix(size_hex, 16).map_err(|_| BodyError::BadRequest)?;
            if size == 0 {
                // Consume optional trailer headers until empty line.
                loop {
                    line.clear();
                    let n = reader.read_line(&mut line).map_err(BodyError::Io)?;
                    if n == 0 || line == "\r\n" || line == "\n" {
                        break;
                    }
                }
                break;
            }
            if body.len().saturating_add(size) > MAX_BODY_BYTES {
                return Err(BodyError::TooLarge);
            }
            let start = body.len();
            body.resize(start + size, 0);
            reader
                .read_exact(&mut body[start..])
                .map_err(BodyError::Io)?;
            // Consume trailing CRLF after chunk payload.
            line.clear();
            reader.read_line(&mut line).map_err(BodyError::Io)?;
        }
        return Ok(body);
    }

    if let Some(len) = req.content_length() {
        if len > MAX_BODY_BYTES {
            return Err(BodyError::TooLarge);
        }
        let mut body = vec![0u8; len];
        if len > 0 {
            reader.read_exact(&mut body).map_err(BodyError::Io)?;
        }
        return Ok(body);
    }

    Ok(Vec::new())
}

enum BodyError {
    TooLarge,
    BadRequest,
    Io(io::Error),
}

fn drain_body(
    req: &RequestHead,
    reader: &mut BufReader<TcpStream>,
    writer: &mut BufWriter<TcpStream>,
) -> io::Result<bool> {
    if !req.is_chunked() && req.content_length().unwrap_or(0) == 0 {
        return Ok(true);
    }
    match read_body(req, reader, writer) {
        Ok(_) => Ok(true),
        Err(BodyError::Io(err)) => Err(err),
        Err(_) => Ok(false),
    }
}

fn handle_request(
    req: RequestHead,
    reader: &mut BufReader<TcpStream>,
    writer: &mut BufWriter<TcpStream>,
    state: &ServerState,
    keep_alive: bool,
) -> io::Result<bool> {
    let raw_path = req
        .target
        .split(['?', '#'])
        .next()
        .unwrap_or(&req.target)
        .to_owned();

    if raw_path == HEALTH_PATH && req.method == "GET" {
        let ok = drain_body(&req, reader, writer)?;
        write_response(writer, 200, "OK", &[], b"ok", keep_alive && ok)?;
        return Ok(keep_alive && ok);
    }

    if raw_path == SHUTDOWN_PATH && req.method == "POST" {
        let _ = drain_body(&req, reader, writer)?;
        let valid = req
            .header(TOKEN_HEADER)
            .is_some_and(|tok| tok == state.control_token);
        if !valid {
            write_response(writer, 403, "Forbidden", &[], b"", false)?;
            return Ok(false);
        }

        state.shutdown.store(true, Ordering::SeqCst);
        // Wait briefly for other concurrent WebDAV requests to complete before saving index.
        let deadline = Instant::now() + SHUTDOWN_DRAIN_TIMEOUT;
        while state.active_requests.load(Ordering::Acquire) > 1 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }

        if let Err(err) = state.store.save_index() {
            let msg = format!("failed to save index: {err:#}");
            write_response(
                writer,
                500,
                "Internal Server Error",
                &[("Content-Type", "text/plain")],
                msg.as_bytes(),
                false,
            )?;
            let _ = TcpStream::connect(state.wake_addr);
            return Ok(false);
        }

        let stats = state.store.stats();
        let payload = json!({
            "hits": stats.hits,
            "misses": stats.misses,
            "puts": stats.puts,
            "deletes": stats.deletes,
            "bytes_read": stats.bytes_read,
            "bytes_written": stats.bytes_written,
            "dirty": stats.dirty,
            "objects": stats.objects,
            "live_bytes": stats.live_bytes,
        })
        .to_string();
        write_response(
            writer,
            200,
            "OK",
            &[("Content-Type", "application/json")],
            payload.as_bytes(),
            false,
        )?;
        writer.flush()?;
        // Wake up the accept loop immediately.
        let _ = TcpStream::connect(state.wake_addr);
        return Ok(false);
    }

    let Ok((key, is_dir_hint)) = normalize_path(&raw_path) else {
        write_response(writer, 400, "Bad Request", &[], b"", false)?;
        return Ok(false);
    };

    match req.method.as_str() {
        "OPTIONS" => {
            let ok = drain_body(&req, reader, writer)?;
            write_response(
                writer,
                200,
                "OK",
                &[
                    ("DAV", "1"),
                    ("Allow", "OPTIONS, GET, HEAD, PUT, DELETE, MKCOL, PROPFIND"),
                ],
                b"",
                keep_alive && ok,
            )?;
            Ok(keep_alive && ok)
        }
        "MKCOL" => {
            let ok = drain_body(&req, reader, writer)?;
            if state.read_only {
                write_response(writer, 403, "Forbidden", &[], b"", keep_alive && ok)?;
            } else {
                write_response(writer, 201, "Created", &[], b"", keep_alive && ok)?;
            }
            Ok(keep_alive && ok)
        }
        "PROPFIND" => {
            let ok = drain_body(&req, reader, writer)?;
            let depth = req.header("depth").unwrap_or("0").trim();
            if is_dir_hint || key.is_empty() {
                let xml = build_dir_propfind(&key, depth != "0", &state.store);
                write_response(
                    writer,
                    207,
                    "Multi-Status",
                    &[("Content-Type", "application/xml; charset=utf-8")],
                    xml.as_bytes(),
                    keep_alive && ok,
                )?;
            } else if let Some(meta) = state.store.head(&key) {
                let xml = build_file_propfind(&key, meta);
                write_response(
                    writer,
                    207,
                    "Multi-Status",
                    &[("Content-Type", "application/xml; charset=utf-8")],
                    xml.as_bytes(),
                    keep_alive && ok,
                )?;
            } else if state.store.has_prefix(&key) {
                let xml = build_dir_propfind(&key, depth != "0", &state.store);
                write_response(
                    writer,
                    207,
                    "Multi-Status",
                    &[("Content-Type", "application/xml; charset=utf-8")],
                    xml.as_bytes(),
                    keep_alive && ok,
                )?;
            } else {
                write_response(writer, 404, "Not Found", &[], b"", keep_alive && ok)?;
            }
            Ok(keep_alive && ok)
        }
        "HEAD" => {
            let ok = drain_body(&req, reader, writer)?;
            if key.is_empty() || is_dir_hint {
                write_response(writer, 404, "Not Found", &[], b"", keep_alive && ok)?;
                return Ok(keep_alive && ok);
            }
            match state.store.head(&key) {
                Some(meta) => {
                    let len_str = meta.len.to_string();
                    let etag = meta.etag();
                    let last_mod = format_http_date(meta.last_used);
                    write_head_response(
                        writer,
                        200,
                        "OK",
                        &[
                            ("Content-Type", "application/octet-stream"),
                            ("Content-Length", &len_str),
                            ("Accept-Ranges", "bytes"),
                            ("ETag", &etag),
                            ("Last-Modified", &last_mod),
                        ],
                        keep_alive && ok,
                    )?;
                }
                None => {
                    write_head_response(
                        writer,
                        404,
                        "Not Found",
                        &[("Content-Length", "0")],
                        keep_alive && ok,
                    )?;
                }
            }
            Ok(keep_alive && ok)
        }
        "GET" => {
            let ok = drain_body(&req, reader, writer)?;
            if key.is_empty() || is_dir_hint {
                write_response(writer, 404, "Not Found", &[], b"", keep_alive && ok)?;
                return Ok(keep_alive && ok);
            }
            let range = req.header("range").and_then(ByteRange::parse);
            match state.store.get(&key, range) {
                Ok(GetResult::NotFound) => {
                    write_response(writer, 404, "Not Found", &[], b"", keep_alive && ok)?;
                }
                Ok(GetResult::RangeNotSatisfiable { total }) => {
                    let cr = format!("bytes */{total}");
                    write_response(
                        writer,
                        416,
                        "Range Not Satisfiable",
                        &[("Content-Range", &cr)],
                        b"",
                        keep_alive && ok,
                    )?;
                }
                Ok(GetResult::Hit { data, meta, range }) => {
                    let etag = meta.etag();
                    let last_mod = format_http_date(meta.last_used);
                    if let Some((start, end)) = range {
                        let cr = format!("bytes {start}-{end}/{}", meta.len);
                        write_response(
                            writer,
                            206,
                            "Partial Content",
                            &[
                                ("Content-Type", "application/octet-stream"),
                                ("Accept-Ranges", "bytes"),
                                ("Content-Range", &cr),
                                ("ETag", &etag),
                                ("Last-Modified", &last_mod),
                            ],
                            &data,
                            keep_alive && ok,
                        )?;
                    } else {
                        write_response(
                            writer,
                            200,
                            "OK",
                            &[
                                ("Content-Type", "application/octet-stream"),
                                ("Accept-Ranges", "bytes"),
                                ("ETag", &etag),
                                ("Last-Modified", &last_mod),
                            ],
                            &data,
                            keep_alive && ok,
                        )?;
                    }
                }
                Err(err) => {
                    let msg = format!("{err:#}");
                    write_response(
                        writer,
                        500,
                        "Internal Server Error",
                        &[("Content-Type", "text/plain")],
                        msg.as_bytes(),
                        false,
                    )?;
                    return Ok(false);
                }
            }
            Ok(keep_alive && ok)
        }
        "PUT" => {
            if state.read_only {
                write_response(writer, 403, "Forbidden", &[], b"", false)?;
                return Ok(false);
            }
            if key.is_empty() || is_dir_hint {
                write_response(writer, 400, "Bad Request", &[], b"", false)?;
                return Ok(false);
            }
            let body = match read_body(&req, reader, writer) {
                Ok(body) => body,
                Err(BodyError::TooLarge) => {
                    write_response(writer, 413, "Payload Too Large", &[], b"", false)?;
                    return Ok(false);
                }
                Err(BodyError::BadRequest) => {
                    write_response(writer, 400, "Bad Request", &[], b"", false)?;
                    return Ok(false);
                }
                Err(BodyError::Io(err)) => return Err(err),
            };
            match state.store.put(key, &body) {
                Ok(meta) => {
                    let etag = meta.etag();
                    write_response(writer, 201, "Created", &[("ETag", &etag)], b"", keep_alive)?;
                    Ok(keep_alive)
                }
                Err(err) => {
                    let msg = format!("{err:#}");
                    write_response(
                        writer,
                        500,
                        "Internal Server Error",
                        &[("Content-Type", "text/plain")],
                        msg.as_bytes(),
                        false,
                    )?;
                    Ok(false)
                }
            }
        }
        "DELETE" => {
            let ok = drain_body(&req, reader, writer)?;
            if state.read_only {
                write_response(writer, 403, "Forbidden", &[], b"", keep_alive && ok)?;
                return Ok(keep_alive && ok);
            }
            if !key.is_empty() && state.store.delete(&key) {
                write_response(writer, 204, "No Content", &[], b"", keep_alive && ok)?;
            } else {
                write_response(writer, 404, "Not Found", &[], b"", keep_alive && ok)?;
            }
            Ok(keep_alive && ok)
        }
        _ => {
            let ok = drain_body(&req, reader, writer)?;
            write_response(
                writer,
                405,
                "Method Not Allowed",
                &[("Allow", "OPTIONS, GET, HEAD, PUT, DELETE, MKCOL, PROPFIND")],
                b"",
                keep_alive && ok,
            )?;
            Ok(keep_alive && ok)
        }
    }
}

fn write_head_response(
    writer: &mut BufWriter<TcpStream>,
    status: u16,
    reason: &str,
    headers: &[(&str, &str)],
    keep_alive: bool,
) -> io::Result<()> {
    write!(writer, "HTTP/1.1 {status} {reason}\r\n")?;
    for (name, value) in headers {
        write!(writer, "{name}: {value}\r\n")?;
    }
    let conn = if keep_alive { "keep-alive" } else { "close" };
    write!(writer, "Connection: {conn}\r\n\r\n")
}

fn write_response(
    writer: &mut BufWriter<TcpStream>,
    status: u16,
    reason: &str,
    headers: &[(&str, &str)],
    body: &[u8],
    keep_alive: bool,
) -> io::Result<()> {
    write!(writer, "HTTP/1.1 {status} {reason}\r\n")?;
    for (name, value) in headers {
        write!(writer, "{name}: {value}\r\n")?;
    }
    let conn = if keep_alive { "keep-alive" } else { "close" };
    if status != 204 {
        write!(writer, "Content-Length: {}\r\n", body.len())?;
    }
    write!(writer, "Connection: {conn}\r\n\r\n")?;
    if status != 204 && !body.is_empty() {
        writer.write_all(body)?;
    }
    Ok(())
}

fn normalize_path(raw: &str) -> Result<(String, bool)> {
    let decoded = percent_decode(raw)?;
    let is_dir_hint = decoded == "/" || decoded.ends_with('/');
    let mut segments = Vec::new();
    for seg in decoded.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            bail!("parent traversal not allowed");
        }
        segments.push(seg);
    }
    Ok((segments.join("/"), is_dir_hint))
}

fn percent_decode(input: &str) -> Result<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                bail!("truncated percent escape");
            }
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3])?;
            let val = u8::from_str_radix(hex, 16)?;
            out.push(val);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    Ok(String::from_utf8(out)?)
}

fn encode_href(path: &str, is_dir: bool) -> String {
    let mut out = String::from("/");
    for (i, seg) in path.split('/').filter(|s| !s.is_empty()).enumerate() {
        if i > 0 {
            out.push('/');
        }
        for &b in seg.as_bytes() {
            let unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~');
            if unreserved {
                out.push(b as char);
            } else {
                use std::fmt::Write;
                let _ = write!(out, "%{b:02X}");
            }
        }
    }
    if is_dir && !out.ends_with('/') {
        out.push('/');
    }
    out
}

fn xml_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

fn build_file_propfind(key: &str, meta: EntryMeta) -> String {
    let href = xml_escape(&encode_href(key, false));
    let etag = xml_escape(&meta.etag());
    let last_mod = format_http_date(meta.last_used);
    format!(
        r#"<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:"><D:response><D:href>{href}</D:href><D:propstat><D:prop><D:getcontentlength>{}</D:getcontentlength><D:getlastmodified>{last_mod}</D:getlastmodified><D:getetag>{etag}</D:getetag><D:resourcetype/></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response></D:multistatus>"#,
        meta.len
    )
}

fn build_dir_propfind(prefix: &str, include_children: bool, store: &Store) -> String {
    use std::fmt::Write;
    let mut xml =
        String::from(r#"<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">"#);
    let self_href = xml_escape(&encode_href(prefix, true));
    let _ = write!(
        xml,
        r#"<D:response><D:href>{self_href}</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"#
    );
    if include_children {
        for child in store.list_children(prefix) {
            match child {
                ChildEntry::Dir(dir) => {
                    let href = xml_escape(&encode_href(&dir, true));
                    let _ = write!(
                        xml,
                        r#"<D:response><D:href>{href}</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"#
                    );
                }
                ChildEntry::File(file, meta) => {
                    let href = xml_escape(&encode_href(&file, false));
                    let etag = xml_escape(&meta.etag());
                    let last_mod = format_http_date(meta.last_used);
                    let _ = write!(
                        xml,
                        r#"<D:response><D:href>{href}</D:href><D:propstat><D:prop><D:getcontentlength>{}</D:getcontentlength><D:getlastmodified>{last_mod}</D:getlastmodified><D:getetag>{etag}</D:getetag><D:resourcetype/></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"#,
                        meta.len
                    );
                }
            }
        }
    }
    xml.push_str("</D:multistatus>");
    xml
}

/// Formats a Unix timestamp in seconds as an IMF-fixdate (RFC 9110).
pub fn format_http_date(secs: u64) -> String {
    const DAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let days = secs / 86_400;
    let rem = secs % 86_400;
    let hour = rem / 3_600;
    let minute = (rem % 3_600) / 60;
    let second = rem % 60;
    let weekday = ((days + 4) % 7) as usize;

    // Howard Hinnant's civil_from_days algorithm.
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };

    format!(
        "{}, {:02} {} {:04} {:02}:{:02}:{:02} GMT",
        DAYS[weekday],
        day,
        MONTHS[(month - 1) as usize],
        year,
        hour,
        minute,
        second
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_imf_fixdate() {
        assert_eq!(format_http_date(0), "Thu, 01 Jan 1970 00:00:00 GMT");
        assert_eq!(
            format_http_date(1_700_000_000),
            "Tue, 14 Nov 2023 22:13:20 GMT"
        );
    }

    #[test]
    fn normalizes_paths_and_rejects_traversal() {
        assert_eq!(normalize_path("/").unwrap(), (String::new(), true));
        assert_eq!(
            normalize_path("/a/b/c%20d").unwrap(),
            ("a/b/c d".to_owned(), false)
        );
        assert_eq!(normalize_path("/a//b/").unwrap(), ("a/b".to_owned(), true));
        assert!(normalize_path("/a/../b").is_err());
    }

    #[test]
    fn webdav_lifecycle_and_chunked_put() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(dir.path()).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server_store = Arc::clone(&store);
        let handle = std::thread::spawn(move || {
            serve(listener, server_store, false, "secret-token".into()).unwrap();
        });

        let mut stream = TcpStream::connect(addr).unwrap();
        // MKCOL + chunked PUT + GET + PROPFIND on one keep-alive connection.
        stream
            .write_all(
                b"MKCOL /a/b/ HTTP/1.1\r\nHost: localhost\r\n\r\n\
                  PUT /a/b/item HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n\
                  5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n\
                  GET /a/b/item HTTP/1.1\r\nHost: localhost\r\n\r\n\
                  PROPFIND /a/b/item HTTP/1.1\r\nHost: localhost\r\nDepth: 0\r\nContent-Length: 0\r\n\r\n\
                  POST /_gh_cache/shutdown HTTP/1.1\r\nHost: localhost\r\nX-GH-Cache-Token: secret-token\r\nConnection: close\r\n\r\n",
            )
            .unwrap();
        stream.flush().unwrap();

        let mut raw = String::new();
        stream.read_to_string(&mut raw).unwrap();
        assert!(raw.contains("HTTP/1.1 201 Created"), "{raw}");
        assert!(raw.contains("hello world"), "{raw}");
        assert!(raw.contains("HTTP/1.1 207 Multi-Status"), "{raw}");
        assert!(
            raw.contains("<D:getcontentlength>11</D:getcontentlength>"),
            "{raw}"
        );
        assert!(raw.contains("\"hits\":1"), "{raw}");
        assert!(raw.contains("\"puts\":1"), "{raw}");

        handle.join().unwrap();
    }
}
