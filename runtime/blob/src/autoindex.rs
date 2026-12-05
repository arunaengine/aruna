//! Lists directories of http staging sources by parsing the anchors of autoindex pages.
//! The opendal Http service cannot list, so responses that are not an index are rejected.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::egress::{EgressGuard, REDIRECT_HOPS};
use crate::walk::{Child, Step, Walk};
use aruna_core::errors::StagingSourceError;
use aruna_core::structs::execution::source_access::{SourceEntry, SourceEntryKind};
use chrono::{Datelike, NaiveDate, NaiveTime};
use html5ever::tendril::StrTendril;
use html5ever::tokenizer::states::RawKind;
use html5ever::tokenizer::{
    BufferQueue, TagKind, Token, TokenSink, TokenSinkResult, Tokenizer, TokenizerOpts,
};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use reqwest::StatusCode;
use reqwest::header::{ACCEPT, CONTENT_TYPE, LOCATION};
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::time::{Duration, SystemTime};

const MAX_INDEX_BYTES: usize = 16 * 1024 * 1024;
const MAX_INDEX_FETCHES: usize = 64;
const FETCH_TIMEOUT: Duration = Duration::from_secs(30);
/// Path segments keep only the RFC 3986 unreserved characters unescaped.
const SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AutoindexEntry {
    pub name: String,
    pub is_dir: bool,
    pub size: Option<u64>,
    pub modified: Option<SystemTime>,
}

struct Anchor {
    href: String,
    text: String,
    trailing: String,
}

/// Lists one directory level (or a recursive walk) of an http staging source by parsing
/// autoindex pages, in walk order after the cursor names in `after`, with the same limit,
/// truncation and `files_only` rules as `list_operator`.
pub(crate) async fn list_http_autoindex(
    guard: &EgressGuard,
    config: &HashMap<String, String>,
    path: &str,
    after: Vec<String>,
    limit: usize,
    recursive: bool,
    files_only: bool,
) -> Result<(Vec<SourceEntry>, bool), StagingSourceError> {
    let client = HttpIndexClient::from_config(guard, config)?;
    let mut walk = Walk::new(path, after, recursive);
    let mut entries = Vec::new();
    let mut fetches = 0usize;
    loop {
        let (path, child) = match walk.step() {
            Step::List(directory) => {
                if fetches == MAX_INDEX_FETCHES {
                    // Without an entry the next page could not move on, so the walk fails.
                    if entries.is_empty() {
                        return Err(StagingSourceError::InvalidListing(format!(
                            "the source holds more than {MAX_INDEX_FETCHES} directory indexes \
                             without entries; list a narrower path"
                        )));
                    }
                    return Ok((entries, true));
                }
                fetches += 1;
                let (base_path, html) = client.fetch_index(&directory).await?;
                let parsed = parse_autoindex(&base_path, &html).ok_or_else(|| {
                    StagingSourceError::ListError(
                        "http source response is not a recognizable directory index".to_string(),
                    )
                })?;
                walk.listed(parsed.into_iter().map(index_child).collect());
                continue;
            }
            Step::Entry { path, child } => (path, child),
            Step::Done => return Ok((entries, false)),
        };
        if child.is_dir && files_only {
            continue;
        }
        if entries.len() == limit {
            return Ok((entries, true));
        }
        let kind = match child.is_dir {
            true => SourceEntryKind::Directory,
            false => SourceEntryKind::File,
        };
        let entry = child.value;
        entries.push(SourceEntry {
            name: entry.name,
            path,
            kind,
            size: entry.size.filter(|_| kind == SourceEntryKind::File),
            modified: entry.modified,
            etag: None,
            stat: None,
        });
    }
}

fn index_child(entry: AutoindexEntry) -> Child<AutoindexEntry> {
    Child {
        name: entry.name.clone(),
        is_dir: entry.is_dir,
        value: entry,
    }
}

struct HttpIndexClient<'guard> {
    guard: &'guard EgressGuard,
    base: reqwest::Url,
    username: Option<String>,
    password: Option<String>,
    token: Option<String>,
}

impl<'guard> HttpIndexClient<'guard> {
    fn from_config(
        guard: &'guard EgressGuard,
        config: &HashMap<String, String>,
    ) -> Result<Self, StagingSourceError> {
        let endpoint = config.get("endpoint").ok_or_else(|| {
            StagingSourceError::OperatorCreationFailed(
                "http connector endpoint is missing".to_string(),
            )
        })?;
        let mut base = reqwest::Url::parse(endpoint).map_err(|error| {
            StagingSourceError::OperatorCreationFailed(format!("invalid http endpoint: {error}"))
        })?;
        if !base.path().ends_with('/') {
            let path = format!("{}/", base.path());
            base.set_path(&path);
        }
        if let Some(root) = config.get("root") {
            base = join_directory(&base, root)?;
        }
        Ok(Self {
            guard,
            base,
            username: config.get("username").cloned(),
            password: config.get("password").cloned(),
            token: config.get("token").cloned(),
        })
    }

    /// Follows redirects hop by hop, so each hop is screened and paced as its own request.
    async fn fetch_index(&self, path: &str) -> Result<(String, String), StagingSourceError> {
        let mut url = join_directory(&self.base, path)?;
        let mut visited = Vec::new();
        let mut response = loop {
            let mut request = (self.guard.hop_request(url.clone(), &visited)?)
                .timeout(FETCH_TIMEOUT)
                .header(ACCEPT, "text/html");
            // Credentials go only to the connector's own origin, as an automatic redirect does.
            let own = url.origin() == self.base.origin();
            if let Some(token) = self.token.as_ref().filter(|_| own) {
                request = request.bearer_auth(token);
            } else if let Some(username) = self.username.as_ref().filter(|_| own) {
                request = request.basic_auth(username, self.password.as_deref());
            }
            let unpaced =
                |error: crate::pace::PaceError| StagingSourceError::ListError(error.to_string());
            crate::pace::turn().await.map_err(unpaced)?;
            let response = request.send().await.map_err(|error| {
                let error = error.without_url();
                StagingSourceError::ListError(format!("http request failed: {error}"))
            })?;
            crate::pace::answered(response.status(), response.headers()).map_err(unpaced)?;
            let next = (response.status().is_redirection() && visited.len() < REDIRECT_HOPS)
                .then(|| response.headers().get(LOCATION))
                .flatten()
                .and_then(|location| location.to_str().ok())
                .and_then(|location| url.join(location).ok());
            match next {
                Some(next) => visited.push(std::mem::replace(&mut url, next)),
                None => break response,
            }
        };

        let status = response.status();
        if status == StatusCode::NOT_FOUND || status == StatusCode::GONE {
            return Err(StagingSourceError::NotFound);
        }
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(StagingSourceError::AccessDenied);
        }
        if !status.is_success() {
            return Err(StagingSourceError::ListError(format!(
                "http source returned status {status}"
            )));
        }
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_ascii_lowercase();
        if !content_type.starts_with("text/html") && !content_type.starts_with("application/xhtml")
        {
            return Err(StagingSourceError::ListError(format!(
                "http source returned `{}` instead of an HTML directory index",
                if content_type.is_empty() {
                    "an unknown content type"
                } else {
                    content_type.as_str()
                }
            )));
        }

        let mut base_path = response.url().path().to_string();
        if !base_path.ends_with('/') {
            base_path.push('/');
        }
        let mut body: Vec<u8> = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|error| {
            StagingSourceError::ListError(format!("http request failed: {}", error.without_url()))
        })? {
            if body.len() + chunk.len() > MAX_INDEX_BYTES {
                return Err(StagingSourceError::ListError(
                    "directory index response exceeds the size limit".to_string(),
                ));
            }
            body.extend_from_slice(&chunk);
        }
        Ok((base_path, String::from_utf8_lossy(&body).into_owned()))
    }
}

fn join_directory(base: &reqwest::Url, path: &str) -> Result<reqwest::Url, StagingSourceError> {
    let segments = path
        .split('/')
        .filter(|segment| !segment.is_empty())
        .map(|segment| utf8_percent_encode(segment, SEGMENT).to_string())
        .collect::<Vec<_>>();
    if segments.is_empty() {
        return Ok(base.clone());
    }
    let relative = format!("./{}/", segments.join("/"));
    base.join(&relative)
        .map_err(|error| StagingSourceError::ListError(format!("invalid listing path: {error}")))
}

/// Parses an autoindex HTML document into directory entries.
/// `base_path` resolves absolute-path hrefs; `None` means not a directory index.
pub(crate) fn parse_autoindex(base_path: &str, html: &str) -> Option<Vec<AutoindexEntry>> {
    let anchors = collect_anchors(html);
    let is_index = html.to_ascii_lowercase().contains("index of")
        || anchors.iter().any(|anchor| {
            anchor.href.trim() == "../"
                || anchor.text.trim().eq_ignore_ascii_case("parent directory")
        });
    if !is_index {
        return None;
    }

    let base_path = normalized_base_path(base_path);
    let mut entries: Vec<AutoindexEntry> = Vec::new();
    let mut index_by_name: HashMap<String, usize> = HashMap::new();
    for anchor in anchors {
        let Some((name, is_dir)) = entry_from_anchor(&base_path, &anchor) else {
            continue;
        };
        let (size, modified) = parse_trailing(&anchor.trailing);
        match index_by_name.get(&name) {
            // Fancy indexes link both an icon and the name to the same
            // target; merge duplicates instead of listing them twice.
            Some(&existing) => {
                let entry = &mut entries[existing];
                entry.size = entry.size.or(size);
                entry.modified = entry.modified.or(modified);
            }
            None => {
                index_by_name.insert(name.clone(), entries.len());
                entries.push(AutoindexEntry {
                    name,
                    is_dir,
                    size,
                    modified,
                });
            }
        }
    }
    Some(entries)
}

fn normalized_base_path(base_path: &str) -> String {
    let mut normalized = if base_path.starts_with('/') {
        base_path.to_string()
    } else {
        format!("/{base_path}")
    };
    if !normalized.ends_with('/') {
        normalized.push('/');
    }
    normalized
}

/// Which part of the page the tokenizer is in, as anchors divide it.
#[derive(Clone, Copy, PartialEq)]
enum Part {
    Before,
    Text,
    Trailing,
    Skipped,
}

/// Collects each linked anchor with its text and the text up to the next anchor. Tags in both
/// count as a space, and an anchor without a link drops everything up to the next anchor.
struct Anchors {
    found: RefCell<Vec<Anchor>>,
    part: Cell<Part>,
}

impl TokenSink for Anchors {
    type Handle = ();

    fn process_token(&self, token: Token, _line: u64) -> TokenSinkResult<()> {
        let mut found = self.found.borrow_mut();
        let text = match token {
            Token::TagToken(tag) if &*tag.name == "a" => {
                let part = match (tag.kind, self.part.get()) {
                    (TagKind::EndTag, Part::Text) => Part::Trailing,
                    (TagKind::EndTag, part) => part,
                    (TagKind::StartTag, _) => {
                        let href = (tag.attrs.iter()).find(|attr| &*attr.name.local == "href");
                        match href {
                            Some(href) => {
                                found.push(Anchor {
                                    href: href.value.trim().to_string(),
                                    text: String::new(),
                                    trailing: String::new(),
                                });
                                Part::Text
                            }
                            None => Part::Skipped,
                        }
                    }
                };
                self.part.set(part);
                return TokenSinkResult::Continue;
            }
            Token::TagToken(tag) => {
                push_text(&mut found, self.part.get(), " ");
                return raw_state(tag.kind, &tag.name);
            }
            Token::CharacterTokens(text) => text,
            _ => return TokenSinkResult::Continue,
        };
        push_text(&mut found, self.part.get(), &text);
        TokenSinkResult::Continue
    }
}

fn push_text(found: &mut [Anchor], part: Part, text: &str) {
    match (part, found.last_mut()) {
        (Part::Text, Some(anchor)) => anchor.text.push_str(text),
        (Part::Trailing, Some(anchor)) => anchor.trailing.push_str(text),
        _ => {}
    }
}

/// The raw text state the HTML tree builder would switch the tokenizer to after this tag, so
/// markup inside scripts, styles and titles is not read as anchors.
fn raw_state(kind: TagKind, name: &str) -> TokenSinkResult<()> {
    match (kind, name) {
        (TagKind::StartTag, "script") => TokenSinkResult::RawData(RawKind::ScriptData),
        (TagKind::StartTag, "style" | "xmp" | "iframe" | "noembed" | "noframes") => {
            TokenSinkResult::RawData(RawKind::Rawtext)
        }
        (TagKind::StartTag, "textarea" | "title") => TokenSinkResult::RawData(RawKind::Rcdata),
        _ => TokenSinkResult::Continue,
    }
}

fn collect_anchors(html: &str) -> Vec<Anchor> {
    let sink = Anchors {
        found: RefCell::new(Vec::new()),
        part: Cell::new(Part::Before),
    };
    let tokenizer = Tokenizer::new(sink, TokenizerOpts::default());
    let input = BufferQueue::default();
    input.push_back(StrTendril::from(html));
    let _ = tokenizer.feed(&input);
    tokenizer.end();
    tokenizer.sink.found.into_inner()
}

fn entry_from_anchor(base_path: &str, anchor: &Anchor) -> Option<(String, bool)> {
    let text = anchor.text.trim();
    if text.eq_ignore_ascii_case("parent directory") || text == ".." || text == "../" {
        return None;
    }

    let href = anchor.href.as_str();
    if href.is_empty() || href.starts_with('#') || href.starts_with('?') {
        return None;
    }
    // Full and protocol-relative URLs may point anywhere; skip them instead
    // of guessing whether they stay inside the listed directory.
    if href.starts_with("//") || href.contains("://") {
        return None;
    }
    let relative = if let Some(absolute) = href.strip_prefix('/') {
        // Server-absolute href: only direct children of the listed directory
        // are index rows.
        let full = format!("/{absolute}");
        full.strip_prefix(base_path)?.to_string()
    } else {
        let mut trimmed = href;
        while let Some(rest) = trimmed.strip_prefix("./") {
            trimmed = rest;
        }
        // A scheme prefix (mailto:, javascript:, ...) means this is not a
        // plain relative path.
        if trimmed
            .split('/')
            .next()
            .is_some_and(|head| head.contains(':'))
        {
            return None;
        }
        trimmed.to_string()
    };
    if relative.is_empty() || relative.contains('?') || relative.contains('#') {
        return None;
    }

    let is_dir = relative.ends_with('/');
    let segment = relative.trim_end_matches('/');
    if segment.is_empty() || segment.contains('/') {
        return None;
    }
    let name = percent_decode_str(segment).decode_utf8().ok()?.into_owned();
    if name.is_empty()
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\\')
        || name.chars().any(|character| character.is_control())
    {
        return None;
    }
    Some((name, is_dir))
}

fn parse_trailing(trailing: &str) -> (Option<u64>, Option<SystemTime>) {
    let tokens = trailing.split_whitespace().collect::<Vec<_>>();
    for (index, token) in tokens.iter().enumerate() {
        let Some(date) = parse_date(token) else {
            continue;
        };
        let time = tokens.get(index + 1).and_then(|time| parse_time(time));
        let size = match time {
            Some(_) => tokens.get(index + 2),
            None => tokens.get(index + 1),
        };
        let modified = date.and_time(time.unwrap_or_default()).and_utc();
        return (
            size.and_then(|size| parse_size_token(size)),
            Some(SystemTime::from(modified)),
        );
    }
    (None, None)
}

/// A listing date: `YYYY-MM-DD` (Apache fancy index, NCBI) or `DD-Mon-YYYY` (nginx).
fn parse_date(token: &str) -> Option<NaiveDate> {
    let date = NaiveDate::parse_from_str(token, "%Y-%m-%d")
        .or_else(|_| NaiveDate::parse_from_str(token, "%d-%b-%Y"))
        .ok()?;
    (1970..=9999).contains(&date.year()).then_some(date)
}

fn parse_time(token: &str) -> Option<NaiveTime> {
    NaiveTime::parse_from_str(token, "%H:%M:%S")
        .or_else(|_| NaiveTime::parse_from_str(token, "%H:%M"))
        .ok()
}

fn parse_size_token(token: &str) -> Option<u64> {
    if token == "-" {
        return None;
    }
    if token.bytes().all(|byte| byte.is_ascii_digit()) {
        return token.parse().ok();
    }
    let (number, suffix) = token.split_at(token.len().checked_sub(1)?);
    let multiplier: u64 = match suffix {
        "K" | "k" => 1024,
        "M" | "m" => 1024 * 1024,
        "G" | "g" => 1024 * 1024 * 1024,
        "T" | "t" => 1024_u64.pow(4),
        _ => return None,
    };
    let value: f64 = number.parse().ok()?;
    if !value.is_finite() || value < 0.0 {
        return None;
    }
    Some((value * multiplier as f64) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::egress::EgressPolicy;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn test_guard() -> EgressGuard {
        EgressGuard::new(EgressPolicy::loopback()).unwrap()
    }

    const NGINX_FIXTURE: &str = include_str!("../tests/fixtures/autoindex_nginx.html");
    const APACHE_PRE_FIXTURE: &str = include_str!("../tests/fixtures/apache_pre.html");
    const APACHE_TABLE_FIXTURE: &str = include_str!("../tests/fixtures/apache_table.html");
    const NON_INDEX_FIXTURE: &str = include_str!("../tests/fixtures/non_index.html");

    fn epoch(seconds: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(seconds)
    }

    #[test]
    fn parses_nginx_autoindex() {
        let entries = parse_autoindex("/download/", NGINX_FIXTURE).unwrap();

        assert_eq!(entries.len(), 4);
        assert_eq!(entries[0].name, "patches");
        assert!(entries[0].is_dir);
        assert_eq!(entries[0].size, None);
        assert_eq!(entries[1].name, "nginx-0.1.0.tar.gz");
        assert!(!entries[1].is_dir);
        assert_eq!(entries[1].size, Some(220_038));
        assert_eq!(entries[1].modified, Some(epoch(1_096_990_740)));
        assert_eq!(entries[3].name, "release notes.txt");
        assert_eq!(entries[3].size, Some(1_024));
    }

    #[test]
    fn parses_apache_pre() {
        let entries = parse_autoindex("/refseq/release/", APACHE_PRE_FIXTURE).unwrap();

        // The parent link and the absolute footer URL are not index rows.
        let names = entries
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            [
                "announcements",
                "complete",
                "viral",
                "README",
                "RELEASE_NUMBER"
            ]
        );
        assert!(entries[0].is_dir);
        assert_eq!(entries[0].modified, Some(epoch(1_783_601_880)));
        let readme = &entries[3];
        assert!(!readme.is_dir);
        assert_eq!(readme.size, Some(18 * 1024));
        let release_number = &entries[4];
        assert_eq!(release_number.size, Some(4));
    }

    #[test]
    fn parses_apache_table() {
        let entries = parse_autoindex("/pub/data/", APACHE_TABLE_FIXTURE).unwrap();

        // Sort links (?C=N;O=D) and the parent row are skipped.
        let names = entries
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, ["genomes", "checksums.txt", "reads&meta.tsv"]);
        assert!(entries[0].is_dir);
        assert_eq!(entries[0].modified, Some(epoch(1_783_606_800)));
        assert_eq!(entries[1].size, Some((2.5f64 * 1024.0) as u64));
        assert_eq!(entries[2].size, Some(731));
    }

    #[test]
    fn rejects_non_index() {
        assert_eq!(parse_autoindex("/", NON_INDEX_FIXTURE), None);
    }

    // A `>` inside a quoted attribute does not end the tag, so the link after it still counts.
    #[test]
    fn quoted_angle_bracket() {
        let html = r#"<html><head><title>Index of /dir/</title></head><body><pre>
<a title="x > y" href="file.txt">file.txt</a>   2024-01-02 10:00   5
<a href="next.txt" title="a > b">next.txt</a>   03-Feb-2024 11:30   7
</pre></body></html>"#;

        let entries = parse_autoindex("/dir/", html).unwrap();

        let rows = entries
            .iter()
            .map(|entry| (entry.name.as_str(), entry.size))
            .collect::<Vec<_>>();
        assert_eq!(rows, [("file.txt", Some(5)), ("next.txt", Some(7))]);
        assert_eq!(entries[0].modified, Some(epoch(1_704_189_600)));
        assert_eq!(entries[1].modified, Some(epoch(1_706_959_800)));
    }

    #[test]
    fn sanitizes_listing_hrefs() {
        let html = r##"<html><head><title>Index of /base/dir</title></head><body><pre>
<a href="../">../</a>
<a href="../evil.txt">../evil.txt</a>
<a href="%2e%2e/">dotdot</a>
<a href="/outside/path/">outside</a>
<a href="/base/dir/child2/">child2/</a>
<a href="/base/dir/deep/nested.txt">nested</a>
<a href="sub/dir.txt">nested relative</a>
<a href="?C=N;O=D">sort</a>
<a href="#section">fragment</a>
<a href="mailto:admin@example.org">mail</a>
<a href="https://other.example.org/file.txt">full url</a>
<a href="./child/">child/</a>
<a href="foo%20bar.txt">foo bar.txt</a>
</pre></body></html>"##;

        let entries = parse_autoindex("/base/dir/", html).unwrap();

        let names = entries
            .iter()
            .map(|entry| (entry.name.as_str(), entry.is_dir))
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            [("child2", true), ("child", true), ("foo bar.txt", false)]
        );
    }

    async fn spawn_index_server(
        routes: Vec<(&'static str, &'static str, String)>,
    ) -> (tokio::task::JoinHandle<()>, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let routes = routes.clone();
                tokio::spawn(async move {
                    let mut buffer = vec![0u8; 4096];
                    let mut request = Vec::new();
                    loop {
                        let Ok(read) = socket.read(&mut buffer).await else {
                            return;
                        };
                        if read == 0 {
                            return;
                        }
                        request.extend_from_slice(&buffer[..read]);
                        if request.windows(4).any(|window| window == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let request = String::from_utf8_lossy(&request).into_owned();
                    let path = request
                        .split_whitespace()
                        .nth(1)
                        .unwrap_or_default()
                        .to_string();
                    let response = match routes
                        .iter()
                        .find(|(route_path, ..)| *route_path == path)
                    {
                        Some((_, "redirect", location)) => format!(
                            "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        ),
                        Some((_, content_type, body)) => format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        ),
                        None =>
                            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                .to_string(),
                    };
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        (server, format!("http://{address}"))
    }

    fn index_page(title_path: &str, rows: &str) -> String {
        format!(
            "<html><head><title>Index of {title_path}</title></head><body><h1>Index of {title_path}</h1><hr><pre><a href=\"../\">../</a>\n{rows}</pre><hr></body></html>"
        )
    }

    /// A page of `config`'s source from its root, after the path `after` names.
    async fn page(
        config: &HashMap<String, String>,
        after: &[&str],
        limit: usize,
        (recursive, files_only): (bool, bool),
    ) -> Result<(Vec<SourceEntry>, bool), StagingSourceError> {
        let after = after.iter().map(ToString::to_string).collect();
        let guard = test_guard();
        list_http_autoindex(&guard, config, "", after, limit, recursive, files_only).await
    }

    #[tokio::test]
    async fn lists_limited_autoindex() {
        let rows = concat!(
            "<a href=\"sub/\">sub/</a>                 19-Jul-2026 10:00       -\n",
            "<a href=\"a.txt\">a.txt</a>               19-Jul-2026 10:01       10\n",
            "<a href=\"b.txt\">b.txt</a>               19-Jul-2026 10:02       20\n",
        );
        let (server, endpoint) = spawn_index_server(vec![(
            "/data/",
            "text/html; charset=utf-8",
            index_page("/data/", rows),
        )])
        .await;
        let config = HashMap::from([
            ("endpoint".to_string(), endpoint),
            ("root".to_string(), "data".to_string()),
        ]);

        let (entries, truncated) = page(&config, &[], 2, (false, false)).await.unwrap();

        // Pages follow name order; the next one continues after the last name listed.
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].name, "a.txt");
        assert_eq!(entries[0].kind, SourceEntryKind::File);
        assert_eq!(entries[0].size, Some(10));
        assert_eq!(entries[1].name, "b.txt");
        assert!(truncated);

        let (entries, truncated) = page(&config, &["b.txt"], 2, (false, false)).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "sub");
        assert_eq!(entries[0].kind, SourceEntryKind::Directory);
        assert!(!truncated);

        server.abort();
        let _ = server.await;
    }

    // A redirected index fetch of a paced task takes one token per hop.
    #[tokio::test]
    async fn redirect_hops_paced() {
        use crate::pace::{Pace, paced};
        let rows = "<a href=\"a.txt\">a.txt</a>               19-Jul-2026 10:01       10\n";
        let (server, endpoint) = spawn_index_server(vec![
            ("/data/", "redirect", "/moved/".to_string()),
            ("/moved/", "text/html", index_page("/moved/", rows)),
        ])
        .await;
        let config = HashMap::from([
            ("endpoint".to_string(), endpoint),
            ("root".to_string(), "data".to_string()),
        ]);
        let pace = Pace::new(ulid::Ulid::from_bytes([4; 16]), 4);
        let start = std::time::Instant::now();
        let listed = paced(pace, page(&config, &[], 10, (false, false))).await;
        let (entries, _) = listed.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "a.txt");
        assert!(start.elapsed() >= Duration::from_millis(250));
        server.abort();
        let _ = server.await;
    }

    /// A chain of directory indexes, `depth` deep, with `file` in the top index when given.
    fn chain(depth: usize, file: Option<&str>) -> Vec<(&'static str, &'static str, String)> {
        (0..=depth)
            .map(|level| {
                let path: &'static str = format!("/{}", "d/".repeat(level)).leak();
                let mut rows = "<a href=\"d/\">d/</a>     19-Jul-2026 10:00       -\n".to_string();
                if let Some(file) = file.filter(|_| level == 0) {
                    rows.push_str(&format!(
                        "<a href=\"{file}\">{file}</a>     19-Jul-2026 10:00       5\n"
                    ));
                }
                (path, "text/html", index_page(path, &rows))
            })
            .collect()
    }

    #[tokio::test]
    async fn bounds_index_fetches() {
        // Without one entry after the fetch budget the walk fails: no page could move on.
        let (server, endpoint) = spawn_index_server(chain(MAX_INDEX_FETCHES, None)).await;
        let config = HashMap::from([("endpoint".to_string(), endpoint)]);
        let walked = page(&config, &[], 10, (true, true)).await;
        assert!(matches!(walked, Err(StagingSourceError::InvalidListing(_))));
        server.abort();
        let _ = server.await;

        // With an entry the walk stops at the budget and reports more.
        let (server, endpoint) = spawn_index_server(chain(MAX_INDEX_FETCHES, Some("a.txt"))).await;
        let config = HashMap::from([("endpoint".to_string(), endpoint)]);
        let (entries, truncated) = page(&config, &[], 10, (true, true)).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert!(truncated);
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn lists_autoindex_recursively() {
        let root_rows = concat!(
            "<a href=\"sub/\">sub/</a>                 19-Jul-2026 10:00       -\n",
            "<a href=\"a.txt\">a.txt</a>               19-Jul-2026 10:01       10\n",
        );
        let sub_rows = "<a href=\"nested.txt\">nested.txt</a>      19-Jul-2026 10:03       30\n";
        let (server, endpoint) = spawn_index_server(vec![
            ("/", "text/html", index_page("/", root_rows)),
            ("/sub/", "text/html", index_page("/sub/", sub_rows)),
        ])
        .await;
        let config = HashMap::from([("endpoint".to_string(), endpoint)]);

        let (entries, truncated) = page(&config, &[], 10, (true, true)).await.unwrap();

        let paths = entries
            .iter()
            .map(|entry| entry.path.as_str())
            .collect::<Vec<_>>();
        assert_eq!(paths, ["a.txt", "sub/nested.txt"]);
        assert!(!truncated);

        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn rejects_json_content() {
        let (server, endpoint) = spawn_index_server(vec![(
            "/",
            "application/json",
            "{\"not\":\"an index\"}".to_string(),
        )])
        .await;
        let config = HashMap::from([("endpoint".to_string(), endpoint)]);

        let error = page(&config, &[], 10, (false, false)).await.unwrap_err();
        assert!(matches!(error, StagingSourceError::ListError(_)));

        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn index_size_bounded() {
        let index = index_page("/", "<a href=\"a.txt\">a.txt</a>  19-Jul-2026 10:01  10\n");
        let exact = format!("{index}{}", " ".repeat(MAX_INDEX_BYTES - index.len()));
        let over = format!("{exact} ");
        let (server, endpoint) = spawn_index_server(vec![
            ("/exact/", "text/html", exact),
            ("/over/", "text/html", over),
        ])
        .await;
        let list = async |root: &str| {
            let config = HashMap::from([
                ("endpoint".to_string(), endpoint.clone()),
                ("root".to_string(), root.to_string()),
            ]);
            page(&config, &[], 10, (false, false)).await
        };

        let (entries, _) = list("exact").await.unwrap();
        assert_eq!(entries.len(), 1);
        let error = list("over").await.unwrap_err();
        assert!(
            matches!(&error, StagingSourceError::ListError(message) if message.contains("size limit")),
            "{error:?}"
        );

        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn errors_hide_credentials() {
        const CANARY: &str = "canary-346-index";
        let (server, endpoint) = spawn_index_server(vec![(
            "/",
            "application/json",
            "{\"not\":\"an index\"}".to_string(),
        )])
        .await;
        // Accepts and closes every connection, so each request fails in transport.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closing = format!("http://{}/", listener.local_addr().unwrap());
        let closer = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                drop(socket);
            }
        });

        let token = HashMap::from([("token".to_string(), CANARY.to_string())]);
        let password = HashMap::from([
            ("username".to_string(), "reader".to_string()),
            ("password".to_string(), CANARY.to_string()),
        ]);
        let mut shown = Vec::new();
        for (endpoint, secret) in [
            (endpoint.clone(), token.clone()),
            (endpoint, password.clone()),
            (closing.clone(), token),
            (closing.clone(), password),
            // A key written into the address query must not come back either.
            (format!("{closing}?token={CANARY}"), HashMap::new()),
        ] {
            let mut config = secret;
            config.insert("endpoint".to_string(), endpoint);
            let error = page(&config, &[], 10, (false, false)).await.unwrap_err();
            shown.push(format!("{error} {error:?}"));
        }
        assert_eq!(shown.len(), 5);
        assert!(shown[4].contains("http request failed"), "{}", shown[4]);
        for text in shown {
            assert!(!text.contains(CANARY), "{text}");
        }

        closer.abort();
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn strict_blocks_index() {
        // The autoindex client is no longer a raw reqwest client.
        let (server, endpoint) =
            spawn_index_server(vec![("/", "text/html", index_page("/", ""))]).await;
        let guard = EgressGuard::new(EgressPolicy::strict()).unwrap();
        let config = HashMap::from([("endpoint".to_string(), endpoint)]);

        let error = list_http_autoindex(&guard, &config, "", Vec::new(), 10, false, false)
            .await
            .unwrap_err();

        assert!(matches!(error, StagingSourceError::EgressDenied(_)));

        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn maps_missing_directory() {
        let (server, endpoint) = spawn_index_server(Vec::new()).await;
        let config = HashMap::from([("endpoint".to_string(), endpoint)]);

        let error = list_http_autoindex(
            &test_guard(),
            &config,
            "missing",
            Vec::new(),
            10,
            false,
            false,
        )
        .await
        .unwrap_err();
        assert_eq!(error, StagingSourceError::NotFound);

        server.abort();
        let _ = server.await;
    }
}
