//! Converts S3 byte ranges and checks whether path restrictions reach into a bucket.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::permission_path::{
    bind_wildcards, compile_permission_matcher, permission_pattern_matches,
    validate_restriction_limits,
};
use aruna_core::structs::identity::auth::{PathRestriction, Permission};
use aruna_core::structs::storage::object_read::ObjectRangeRequest;

pub(super) fn object_range_request(range: s3s::dto::Range) -> ObjectRangeRequest {
    match range {
        s3s::dto::Range::Int { first, last } => match last {
            Some(end) => ObjectRangeRequest::StartEnd { start: first, end },
            None => ObjectRangeRequest::Start { start: first },
        },
        s3s::dto::Range::Suffix { length } => ObjectRangeRequest::Suffix { length },
    }
}

/// Whether a credential's restrictions leave any allowed scope at or below one
/// bucket: an allow reaches the bucket and is not cancelled by a deny.
pub(super) fn restrictions_reach(
    restrictions: Option<&[PathRestriction]>,
    bucket_path: &str,
) -> bool {
    let Some(restrictions) = restrictions else {
        return true;
    };
    if validate_restriction_limits(restrictions).is_err()
        || (restrictions.iter()).any(|rule| compile_permission_matcher(&rule.pattern).is_err())
    {
        return false;
    }
    let denies: Vec<_> = (restrictions.iter())
        .filter(|rule| rule.permission == Permission::DENY)
        .map(|rule| bind_wildcards(&rule.pattern, bucket_path))
        .collect();
    if denies.iter().any(|deny| covers_path(deny, bucket_path)) {
        return false;
    }
    (restrictions.iter())
        .filter(|rule| rule.permission != Permission::DENY)
        .any(|rule| {
            let allow = bind_wildcards(&rule.pattern, bucket_path);
            pattern_reaches(&allow, bucket_path)
                && !denies.iter().any(|deny| deny_covers(deny, &allow))
        })
}

fn covers_path(pattern: &str, path: &str) -> bool {
    permission_pattern_matches(pattern, path)
        || (pattern.strip_suffix("/**")).is_some_and(|base| permission_pattern_matches(base, path))
}

fn deny_covers(deny: &str, allow: &str) -> bool {
    let literal = |path: &str| !path.contains(['*', '?', '[', ']', '{', '}', '\\']);
    let parent = (allow.strip_suffix("/**"))
        .or_else(|| allow.strip_suffix("/*"))
        .or_else(|| allow.rsplit_once('/').map(|(base, _)| base));
    deny == allow
        || (deny.ends_with("/**")
            && parent.is_some_and(|base| literal(base) && covers_path(deny, base)))
        || (literal(allow) && permission_pattern_matches(deny, allow))
}

fn pattern_reaches(pattern: &str, bucket_path: &str) -> bool {
    if permission_pattern_matches(pattern, bucket_path) {
        return true;
    }
    let (mut braces, mut bracket, mut escaped) = (0usize, false, false);
    for (index, ch) in pattern.char_indices() {
        match ch {
            _ if escaped => escaped = false,
            '\\' => escaped = true,
            '[' | ']' => bracket = ch == '[',
            '{' if !bracket => braces += 1,
            '}' if !bracket => braces = braces.saturating_sub(1),
            '/' if !bracket
                && braces == 0
                && index > 0
                && index + 1 < pattern.len()
                && permission_pattern_matches(&pattern[..index], bucket_path) =>
            {
                return true;
            }
            _ => {}
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn any_node_reaches() {
        let restrictions = [PathRestriction {
            pattern: "/r/g/G/data/*/b/**".to_string(),
            permission: Permission::READ,
        }];
        for node in ["n1", "n2"] {
            let bucket = format!("/r/g/G/data/{node}/b");
            assert!(restrictions_reach(Some(&restrictions), &bucket));
            assert!(!restrictions_reach(
                Some(&restrictions),
                &format!("{bucket}x")
            ));
        }
    }

    #[test]
    fn hides_denied_buckets() {
        let rule = |pattern: &str, permission| PathRestriction {
            pattern: pattern.to_string(),
            permission,
        };
        let denied = [
            rule("/r/g/G/data/**", Permission::READ),
            rule("/r/g/G/data/n1/secret/**", Permission::DENY),
        ];
        assert!(!restrictions_reach(Some(&denied), "/r/g/G/data/n1/secret"));
        assert!(restrictions_reach(Some(&denied), "/r/g/G/data/n1/open"));

        let same = [
            rule("/r/g/G/data/*/b/logs/**", Permission::READ),
            rule("/r/g/G/data/n1/b/logs/**", Permission::DENY),
        ];
        assert!(!restrictions_reach(Some(&same), "/r/g/G/data/n1/b"));
        assert!(restrictions_reach(Some(&same), "/r/g/G/data/n2/b"));

        // A deny on one folder leaves the rest of the bucket visible.
        let partial = [
            rule("/r/g/G/data/n1/study/**", Permission::READ),
            rule("/r/g/G/data/n1/study/private/**", Permission::DENY),
        ];
        assert!(restrictions_reach(Some(&partial), "/r/g/G/data/n1/study"));
    }

    #[test]
    fn keeps_wildcard_buckets() {
        let rule = |pattern: &str| {
            [PathRestriction {
                pattern: pattern.to_string(),
                permission: Permission::READ,
            }]
        };
        let bucket = "/r/g/G/data/n1/study-1";
        for pattern in [
            "/r/g/G/data/n1/study-*/**",
            "/r/g/G/data/n1/study-*/logs/**",
            "/r/g/G/data/n1/{study-1,study-2}/logs/**",
            "/r/g/G/data/**/logs/**",
        ] {
            assert!(
                restrictions_reach(Some(&rule(pattern)), bucket),
                "{pattern}"
            );
        }
        assert!(!restrictions_reach(
            Some(&rule("/r/g/G/data/n1/study-*/logs/**")),
            "/r/g/G/data/n1/other"
        ));
    }
}
