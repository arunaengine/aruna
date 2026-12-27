//! Compiles permission path patterns and keeps role grants inside their own subtree.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::structs::identity::auth::{PathRestriction, Permission};
use globset::GlobMatcher;
use std::borrow::Cow;
use thiserror::Error;

/// Maximum number of path restrictions a token or credential may carry.
pub const MAX_TOKEN_RESTRICTIONS: usize = 50;
/// Maximum byte length of a single restriction pattern.
pub const MAX_RESTRICTION_BYTES: usize = 512;
/// Maximum combined byte length of all restriction patterns.
pub const MAX_RESTRICTIONS_BYTES: usize = 16 * 1024;

/// Compiles a permission path pattern with separator-anchored wildcards: `*` and
/// `?` never cross `/`, only `**` spans segments, so a pattern scoped to one
/// subtree cannot leak into a deeper namespace (globset default lets `*` cross).
pub fn compile_permission_matcher(pattern: &str) -> Result<GlobMatcher, globset::Error> {
    Ok(globset::GlobBuilder::new(pattern)
        .literal_separator(true)
        .backslash_escape(true)
        .build()?
        .compile_matcher())
}

/// Whether a permission path pattern matches a concrete path, treating a
/// pattern that fails to compile as non-matching (fail-closed).
pub fn permission_pattern_matches(pattern: &str, path: &str) -> bool {
    compile_permission_matcher(pattern)
        .map(|matcher| matcher.is_match(path))
        .unwrap_or(false)
}

/// The path subtree a group's roles may grant on.
pub fn role_subtree_root(
    realm_id: impl std::fmt::Display,
    group_id: impl std::fmt::Display,
) -> String {
    format!("/{realm_id}/g/{group_id}")
}

/// A group-role permission pattern may only grant on its own group subtree: it
/// must compile and be the subtree root or literally prefixed by it, so
/// wildcards cannot reach another group, realm, or admin namespace.
pub fn role_path_confined(pattern: &str, subtree_root: &str) -> bool {
    if compile_permission_matcher(pattern).is_err() {
        return false;
    }
    pattern == subtree_root || pattern.starts_with(&format!("{subtree_root}/"))
}

/// Whether a concrete path is a root itself or lies below it.
pub fn path_within(path: &str, root: &str) -> bool {
    path == root
        || path
            .strip_prefix(root)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

/// Escapes a literal permission path so glob metacharacters and backslashes in bucket or prefix
/// names match only themselves when a recursive wildcard is appended.
pub fn escape_permission_path(path: &str) -> String {
    globset::escape(path).replace('\\', "\\\\")
}

/// Whether `pattern` can match any path at or below `subtree_root` (fail-closed on globs and
/// malformed patterns).
pub fn pattern_overlaps_subtree(pattern: &str, subtree_root: &str) -> bool {
    if compile_permission_matcher(pattern).is_err() {
        return true;
    }
    let bound = bind_wildcards(pattern, subtree_root);
    let (literal, has_glob) = literal_prefix(bound.as_ref());
    if !has_glob {
        return path_within(literal.trim_end_matches('/'), subtree_root);
    }
    let dir = literal.trim_end_matches('/');
    path_within(dir, subtree_root) || subtree_root.starts_with(&literal)
}

/// The pattern with each whole `*` segment after a literal prefix taken from `path` and escaped
/// as a literal segment, so a restriction naming any node yields this node's literal root.
pub fn bind_wildcards<'a>(pattern: &'a str, path: &str) -> Cow<'a, str> {
    if !pattern.split('/').any(|segment| segment == "*") {
        return Cow::Borrowed(pattern);
    }
    let mut concrete = path.split('/');
    let mut aligned = true;
    let bound: Vec<Cow<'_, str>> = (pattern.split('/'))
        .map(|segment| match (segment, concrete.next()) {
            ("*", Some(own)) if aligned && !own.is_empty() => {
                Cow::Owned(escape_permission_path(own))
            }
            _ => {
                // Later segments align with `path` only while each one matches one segment.
                aligned &=
                    segment != "*" && !segment.contains(GLOB_CHARS) && !segment.contains('\\');
                Cow::Borrowed(segment)
            }
        })
        .collect();
    Cow::Owned(bound.join("/"))
}

/// Whether restrictions allow every path below `root`: one allow must cover the whole subtree
/// and no deny may reach into it. Group-wide checks ask for a literal `root/**` this way.
pub fn restrictions_cover_subtree<'a>(
    restrictions: impl IntoIterator<Item = (&'a str, &'a Permission)>,
    root: &str,
    required: &Permission,
) -> bool {
    let mut covered = false;
    for (pattern, permission) in restrictions {
        let bound = bind_wildcards(pattern, root);
        let pattern = bound.as_ref();
        match permission {
            Permission::DENY => {
                if compile_permission_matcher(pattern).is_err() {
                    return false;
                }
                let (literal, has_glob) = literal_prefix(pattern);
                let dir = literal.trim_end_matches('/');
                if dir.is_empty()
                    || path_within(dir, root)
                    || (has_glob && root.starts_with(&literal))
                    || (!has_glob && path_within(root, dir))
                {
                    return false;
                }
            }
            Permission::READ if *required != Permission::READ => {}
            _ => {
                covered |= pattern == "/**"
                    || pattern.ends_with("/**")
                        && pattern_root(pattern).is_some_and(|base| path_within(root, &base));
            }
        }
    }
    covered
}

const GLOB_CHARS: [char; 6] = ['*', '?', '[', ']', '{', '}'];

/// The literal subtree a pattern grants on: the pattern itself when it holds no
/// wildcard, the parent of a trailing `/**`, and nothing otherwise, so an
/// unsupported wildcard never widens a derived scope.
fn pattern_root(pattern: &str) -> Option<String> {
    if let Some(root) = pattern.strip_suffix("/**") {
        return literal_path(root).filter(|root| !root.is_empty());
    }
    literal_path(pattern)
}

/// Decodes the leading literal prefix of `pattern` (handling backslash escapes and singleton
/// character classes such as `[*]`) and stops before the first genuine wildcard or malformed escape.
fn literal_prefix(pattern: &str) -> (String, bool) {
    let mut literal = String::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    while let Some(next) = chars.next() {
        match next {
            '\\' => match chars.next() {
                Some(escaped) => literal.push(escaped),
                None => return (literal, true),
            },
            '[' => {
                let mut look = chars.clone();
                if let (Some(escaped), Some(']')) = (look.next(), look.next())
                    && escaped.is_ascii()
                    && !matches!(escaped, '!' | '^' | '-' | '\\' | '/')
                {
                    chars = look;
                    literal.push(escaped);
                } else {
                    return (literal, true);
                }
            }
            next if GLOB_CHARS.contains(&next) => return (literal, true),
            next => literal.push(next),
        }
    }
    (literal, false)
}

/// The path a pattern without wildcards names. A one-character class such as `[*]` or a
/// backslash escape such as `\\` decodes to that literal character.
fn literal_path(pattern: &str) -> Option<String> {
    let (literal, has_glob) = literal_prefix(pattern);
    (!has_glob).then_some(literal)
}

/// Splits patterns into the allowed and denied roots at or below `root`; one that covers `root`
/// contributes `root`. The flag of a pattern says that it names one path only, and a deny keeps it.
fn split_roots<'a>(
    patterns: impl IntoIterator<Item = (&'a str, &'a Permission, bool)>,
    root: &str,
) -> (Vec<String>, Vec<(String, bool)>) {
    let mut allowed = Vec::new();
    let mut denied = Vec::new();
    for (pattern, permission, exact) in patterns {
        let covered = if permission_pattern_matches(pattern, root) {
            Some(root.to_string())
        } else {
            pattern_root(pattern).filter(|candidate| path_within(candidate, root))
        };
        let Some(covered) = covered else {
            continue;
        };
        match permission {
            Permission::DENY => denied.push((covered, exact)),
            _ => allowed.push(covered),
        }
    }
    (allowed, denied)
}

/// The subtrees at or below `root` a caller may reach, from its role patterns
/// and narrowed by a credential's restrictions. Whether a concrete path inside
/// one is readable stays with the ordinary permission check.
pub fn readable_roots(
    granted: &[(String, Permission)],
    restrictions: Option<&[PathRestriction]>,
    root: &str,
) -> Vec<String> {
    let exact = |pattern: &str| literal_path(pattern).is_some();
    let (mut allowed, mut denied) = split_roots(
        granted
            .iter()
            .map(|(pattern, permission)| (pattern.as_str(), permission, exact(pattern))),
        root,
    );
    if let Some(restrictions) = restrictions {
        let bound: Vec<_> = (restrictions.iter())
            .map(|restriction| bind_wildcards(&restriction.pattern, root))
            .collect();
        let (restricted, restricted_denied) = split_roots(
            (bound.iter().zip(restrictions))
                .map(|(pattern, held)| (pattern.as_ref(), &held.permission, exact(&held.pattern))),
            root,
        );
        allowed = narrow_roots(&allowed, &restricted);
        denied.extend(restricted_denied);
    }
    // A deny without wildcards closes its own path and nothing below it.
    allowed.retain(|candidate| {
        !(denied.iter())
            .any(|(deny, exact)| candidate == deny || !exact && path_within(candidate, deny))
    });
    allowed.sort();
    allowed.dedup();
    allowed
}

/// Keeps the deeper root of every overlapping pair, so a narrowing set can only
/// shrink the reachable subtrees.
fn narrow_roots(granted: &[String], narrowing: &[String]) -> Vec<String> {
    let mut kept = Vec::new();
    for candidate in granted {
        for other in narrowing {
            if path_within(candidate, other) {
                kept.push(candidate.clone());
            } else if path_within(other, candidate) {
                kept.push(other.clone());
            }
        }
    }
    kept
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RestrictionLimitError {
    #[error("too many path restrictions ({count})")]
    TooManyRestrictions { count: usize },
    #[error("path restriction pattern too long ({bytes} bytes)")]
    PatternTooLong { bytes: usize },
    #[error("path restrictions total size too large ({bytes} bytes)")]
    TotalTooLarge { bytes: usize },
}

/// Fail-closed size limits on token and credential path restrictions, enforced
/// at issuance and validation so an oversized restriction set cannot exhaust the
/// permission evaluator.
pub fn validate_restriction_limits(
    restrictions: &[PathRestriction],
) -> Result<(), RestrictionLimitError> {
    if restrictions.len() > MAX_TOKEN_RESTRICTIONS {
        return Err(RestrictionLimitError::TooManyRestrictions {
            count: restrictions.len(),
        });
    }
    let mut total = 0usize;
    for restriction in restrictions {
        let bytes = restriction.pattern.len();
        if bytes > MAX_RESTRICTION_BYTES {
            return Err(RestrictionLimitError::PatternTooLong { bytes });
        }
        total = total.saturating_add(bytes);
    }
    if total > MAX_RESTRICTIONS_BYTES {
        return Err(RestrictionLimitError::TotalTooLarge { bytes: total });
    }
    Ok(())
}

#[cfg(test)]
#[path = "permission_path_tests.rs"]
mod tests;
