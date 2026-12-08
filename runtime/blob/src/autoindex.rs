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
#[path = "autoindex_tests.rs"]
mod tests;
