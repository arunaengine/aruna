//! Tests permission path wildcards, boundaries and the restrictions that keep grants in their subtree.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    MAX_RESTRICTION_BYTES, MAX_TOKEN_RESTRICTIONS, RestrictionLimitError,
    permission_pattern_matches, readable_roots, validate_restriction_limits,
};
use crate::structs::identity::auth::{PathRestriction, Permission};

#[test]
fn single_star_bounded() {
    // A single-segment wildcard must stay within one path segment.
    assert!(permission_pattern_matches("/realm/*", "/realm/group"));
    assert!(!permission_pattern_matches(
        "/realm/*",
        "/realm/g/abc/meta/doc"
    ));
    assert!(!permission_pattern_matches(
        "/realm/*/meta",
        "/realm/g/abc/meta"
    ));
}

#[test]
fn double_star_spans() {
    assert!(permission_pattern_matches(
        "/realm/**",
        "/realm/g/abc/meta/doc"
    ));
    assert!(permission_pattern_matches(
        "/realm/g/abc/data/**",
        "/realm/g/abc/data/node/bucket/key"
    ));
    assert!(!permission_pattern_matches(
        "/realm/g/abc/data/**",
        "/realm/g/abc/meta/doc"
    ));
}

#[test]
fn matches_boundaries() {
    assert!(permission_pattern_matches("/realm/g/abc", "/realm/g/abc"));
    assert!(!permission_pattern_matches("/realm/g/abc", "/realm/g/abcd"));
    // `**` at the tail also matches the empty suffix of the anchored prefix.
    assert!(permission_pattern_matches(
        "/realm/g/abc/**",
        "/realm/g/abc/x"
    ));
}

#[test]
fn matches_bare_prefix() {
    // A group-wide metadata watch derives the path with a trailing slash.
    assert!(permission_pattern_matches(
        "/realm/g/abc/meta/**",
        "/realm/g/abc/meta/"
    ));
    assert!(permission_pattern_matches(
        "/realm/g/abc/**",
        "/realm/g/abc/meta/"
    ));
}

#[test]
fn malformed_never_matches() {
    assert!(!permission_pattern_matches("/realm/[", "/realm/anything"));
}

#[test]
fn subtree_needs_cover() {
    use super::restrictions_cover_subtree;
    let root = "/r/g/G/meta";
    let check = |patterns: &[(&str, Permission)], required: Permission| {
        restrictions_cover_subtree(
            patterns
                .iter()
                .map(|(pattern, permission)| (*pattern, permission)),
            root,
            &required,
        )
    };
    assert!(check(
        &[("/r/g/G/**", Permission::WRITE)],
        Permission::WRITE
    ));
    assert!(check(
        &[("/r/g/G/meta/**", Permission::READ)],
        Permission::READ
    ));
    assert!(!check(
        &[("/r/g/G/meta/**", Permission::READ)],
        Permission::WRITE
    ));
    // A top-level wildcard or a subtree below the root covers only part of it.
    assert!(!check(
        &[("/r/g/G/meta/*", Permission::WRITE)],
        Permission::WRITE
    ));
    assert!(!check(
        &[("/r/g/G/meta/a/**", Permission::WRITE)],
        Permission::WRITE
    ));
    // A deny inside the subtree removes the cover; one elsewhere does not.
    let denied = [
        ("/r/g/G/**", Permission::WRITE),
        ("/r/g/G/meta/private/**", Permission::DENY),
    ];
    assert!(!check(&denied, Permission::WRITE));
    let elsewhere = [
        ("/r/g/G/**", Permission::WRITE),
        ("/r/g/G/data/**", Permission::DENY),
    ];
    assert!(check(&elsewhere, Permission::WRITE));
}

// The exact group data path is the marker that lets a restricted token run work in a group;
// it grants no child path, and a subtree pattern never names the group root itself.
#[test]
fn marker_matches_exactly() {
    let marker = "/r/g/G/data/n1";
    assert!(permission_pattern_matches(marker, marker));
    assert!(!permission_pattern_matches(marker, "/r/g/G/data/n1/b/key"));
    assert!(!permission_pattern_matches("/r/g/G/data/n1/**", marker));
    assert!(permission_pattern_matches(
        "/r/g/G/data/n1/**",
        "/r/g/G/data/n1/b"
    ));
}

#[test]
fn binds_aligned_wildcards() {
    use super::bind_wildcards;
    let path = "/r/g/G/data/n1/b";
    assert_eq!(
        bind_wildcards("/r/g/G/data/*/b/**", path),
        "/r/g/G/data/n1/b/**"
    );
    // A segment after `**` or a partial wildcard no longer lines up with the path.
    assert_eq!(bind_wildcards("/r/**/*/b", path), "/r/**/*/b");
    assert_eq!(bind_wildcards("/r/g/G/da*/*/b", path), "/r/g/G/da*/*/b");
    assert_eq!(
        bind_wildcards("/r/g/G/data/n1/b/*", path),
        "/r/g/G/data/n1/b/*"
    );
}

#[test]
fn rejects_excess_restrictions() {
    let restriction = PathRestriction {
        pattern: "/realm/g/abc/data/**".to_string(),
        permission: Permission::READ,
    };
    let within = vec![restriction.clone(); MAX_TOKEN_RESTRICTIONS];
    assert!(validate_restriction_limits(&within).is_ok());

    let too_many = vec![restriction.clone(); MAX_TOKEN_RESTRICTIONS + 1];
    assert_eq!(
        validate_restriction_limits(&too_many),
        Err(RestrictionLimitError::TooManyRestrictions {
            count: MAX_TOKEN_RESTRICTIONS + 1
        })
    );

    let long = vec![PathRestriction {
        pattern: "a".repeat(MAX_RESTRICTION_BYTES + 1),
        permission: Permission::READ,
    }];
    assert_eq!(
        validate_restriction_limits(&long),
        Err(RestrictionLimitError::PatternTooLong {
            bytes: MAX_RESTRICTION_BYTES + 1
        })
    );
}

fn granted(patterns: &[(&str, Permission)]) -> Vec<(String, Permission)> {
    patterns
        .iter()
        .map(|(pattern, permission)| (pattern.to_string(), permission.clone()))
        .collect()
}

const BUCKET: &str = "/realm/g/group/data/node/study";

#[test]
fn pattern_covers_root() {
    let granted = granted(&[("/realm/g/group/data/**", Permission::READ)]);
    assert_eq!(readable_roots(&granted, None, BUCKET), vec![BUCKET]);
}

#[test]
fn pattern_yields_subpath() {
    let granted = granted(&[
        (
            "/realm/g/group/data/node/study/imaging/**",
            Permission::READ,
        ),
        ("/realm/g/group/meta/**", Permission::WRITE),
    ]);
    assert_eq!(
        readable_roots(&granted, None, BUCKET),
        vec![format!("{BUCKET}/imaging")]
    );
}

#[test]
fn unrelated_yields_nothing() {
    let granted = granted(&[("/realm/g/other/data/**", Permission::WRITE)]);
    assert!(readable_roots(&granted, None, BUCKET).is_empty());
}

#[test]
fn deny_removes_root() {
    let granted = granted(&[
        (
            "/realm/g/group/data/node/study/imaging/**",
            Permission::READ,
        ),
        ("/realm/g/group/data/node/study/**", Permission::DENY),
    ]);
    assert!(readable_roots(&granted, None, BUCKET).is_empty());
}

// A deny of exactly the bucket closes the bucket itself, and the folder below stays reachable.
#[test]
fn exact_deny_narrow() {
    let folder = format!("{BUCKET}/imaging/**");
    let role = granted(&[("/realm/g/group/data/**", Permission::READ)]);
    let roots = |pattern: &str| {
        let restrictions = [
            (folder.as_str(), Permission::READ),
            (pattern, Permission::DENY),
        ]
        .map(|(pattern, permission)| PathRestriction {
            pattern: pattern.to_string(),
            permission,
        });
        let own = granted(&[(&folder, Permission::READ), (pattern, Permission::DENY)]);
        let narrowed = readable_roots(&role, Some(&restrictions), BUCKET);
        assert_eq!(narrowed, readable_roots(&own, None, BUCKET), "{pattern}");
        narrowed
    };
    assert_eq!(roots(BUCKET), vec![format!("{BUCKET}/imaging")]);

    // The denied path itself stays closed, and a wildcard keeps its whole effect.
    let whole = format!("{BUCKET}/**");
    let denied = [format!("{BUCKET}/imaging"), whole, folder.clone()];
    for pattern in denied.iter().map(String::as_str) {
        assert!(roots(pattern).is_empty(), "{pattern}");
    }
    assert!(roots("/realm/g/group/data/*/study").is_empty());
    let whole_bucket = granted(&[
        ("/realm/g/group/data/**", Permission::READ),
        (BUCKET, Permission::DENY),
    ]);
    assert!(readable_roots(&whole_bucket, None, BUCKET).is_empty());
}

#[test]
fn restrictions_narrow_roots() {
    // A credential restricted deeper than the role keeps only its own scope.
    let granted = granted(&[("/realm/g/group/data/**", Permission::READ)]);
    let restrictions = vec![PathRestriction {
        pattern: format!("{BUCKET}/imaging/**"),
        permission: Permission::READ,
    }];
    assert_eq!(
        readable_roots(&granted, Some(&restrictions), BUCKET),
        vec![format!("{BUCKET}/imaging")]
    );

    let elsewhere = vec![PathRestriction {
        pattern: "/realm/g/group/data/node/other/**".to_string(),
        permission: Permission::READ,
    }];
    assert!(readable_roots(&granted, Some(&elsewhere), BUCKET).is_empty());
}

#[test]
fn any_node_roots() {
    let granted = granted(&[("/r/g/G/data/**", Permission::WRITE)]);
    let restrictions = [PathRestriction {
        pattern: "/r/g/G/data/*/b/**".to_string(),
        permission: Permission::READ,
    }];
    assert_eq!(
        readable_roots(&granted, Some(&restrictions), "/r/g/G/data/n2"),
        vec!["/r/g/G/data/n2/b".to_string()]
    );
}

#[test]
fn escaped_literal_roots() {
    // A restriction that escapes glob characters of a folder name names that literal folder.
    let granted = granted(&[("/r/g/G/data/**", Permission::READ)]);
    let restrictions = [PathRestriction {
        pattern: "/r/g/G/data/*/b/results [[]1[]] [*][?][{][}]/**".to_string(),
        permission: Permission::READ,
    }];
    assert_eq!(
        readable_roots(&granted, Some(&restrictions), "/r/g/G/data/n2/b"),
        vec!["/r/g/G/data/n2/b/results [1] *?{}".to_string()]
    );
    // A class of more than one character stays a wildcard and grants nothing.
    let class = [PathRestriction {
        pattern: "/r/g/G/data/*/b/results [12]/**".to_string(),
        permission: Permission::READ,
    }];
    assert!(readable_roots(&granted, Some(&class), "/r/g/G/data/n2/b").is_empty());

    // Backslashes in literal prefixes are escaped so globset matches only literal backslashes
    // and derived roots decode them back consistently.
    let raw = "/r/g/G/data/n2/b/team\\west [1]?";
    let pat = format!("{}/**", super::escape_permission_path(raw));
    assert!(permission_pattern_matches(&pat, &format!("{raw}/a.txt")));
    assert!(!permission_pattern_matches(
        &pat,
        "/r/g/G/data/n2/b/teamwest [1]?/a.txt"
    ));
    let escaped_restr = [PathRestriction {
        pattern: pat.clone(),
        permission: Permission::READ,
    }];
    assert_eq!(
        readable_roots(&granted, Some(&escaped_restr), "/r/g/G/data/n2/b"),
        vec![raw.to_string()]
    );
    assert!(super::restrictions_cover_subtree(
        [(pat.as_str(), &Permission::READ)],
        raw,
        &Permission::READ
    ));
    // Concrete segments bound into a `*` wildcard preserve literal backslashes and globs.
    let bound_root = "/r/g/G/data/team\\west/sub";
    let wild = "/r/g/G/data/*/sub/**";
    assert!(super::restrictions_cover_subtree(
        [(wild, &Permission::READ)],
        bound_root,
        &Permission::READ
    ));
    let wild_restr = [PathRestriction {
        pattern: wild.to_string(),
        permission: Permission::READ,
    }];
    assert_eq!(
        readable_roots(&granted, Some(&wild_restr), "/r/g/G/data/team\\west"),
        vec![bound_root.to_string()]
    );

    // Escaped literal glob characters do not trigger false overlaps or sibling denies.
    let lit_public = "/r/g/G/data/n1/b/team*/public";
    let lit_private = format!(
        "{}/**",
        super::escape_permission_path("/r/g/G/data/n1/b/team*/private")
    );
    assert!(!super::pattern_overlaps_subtree(&lit_private, lit_public));
    assert!(super::restrictions_cover_subtree(
        [
            ("/r/g/G/data/**", &Permission::READ),
            (lit_private.as_str(), &Permission::DENY),
        ],
        lit_public,
        &Permission::READ
    ));
    let lit_public_pat = format!("{}/**", super::escape_permission_path(lit_public));
    assert!(!super::restrictions_cover_subtree(
        [
            ("/r/g/G/data/**", &Permission::READ),
            (lit_public_pat.as_str(), &Permission::DENY),
        ],
        lit_public,
        &Permission::READ
    ));
}

#[test]
fn wildcard_grants_nothing() {
    let granted = granted(&[("/realm/g/group/data/node/study/*/imaging", Permission::READ)]);
    assert!(readable_roots(&granted, None, BUCKET).is_empty());
}

#[test]
fn detects_subtree_overlap() {
    use super::pattern_overlaps_subtree;
    let sub = "/r/g/G/data/n1/uploads/bakta";
    for overlapping in [
        "/**",
        "/r/g/G/**",
        "/r/g/G/data/**",
        "/r/g/G/data/*/uploads/**",
        "/r/g/G/data/n1/uploads/**",
        "/r/g/G/data/n1/uploads/bak*/**",
        "/r/g/G/data/n1/uploads/bakta/**",
        "/r/g/G/data/n1/uploads/b\\akta/**",
        "/r/g/G/data/n1/uploads/[é]/**",
        "/r/g/G/data/n1/uploads/bak[é]/**",
        "/r/g/G/data/n1/uploads/other\\",
        "/r/g/G/data/n1/uploads/bakta/cd/**",
        "/r/g/G/data/n1/uploads/bakta",
    ] {
        assert!(pattern_overlaps_subtree(overlapping, sub), "{overlapping}");
    }
    let escaped_ref = format!(
        "{}/**",
        super::escape_permission_path("/r/g/G/data/n1/uploads/team\\west/ref")
    );
    for disjoint in [
        "/r/g/G/data/n1/uploads/ref/**",
        "/r/g/G/data/n1/uploads/bakta_ref/**",
        "/r/g/G/data/*/other/**",
        "/r/g/G/data/n2/uploads/**",
        escaped_ref.as_str(),
    ] {
        assert!(!pattern_overlaps_subtree(disjoint, sub), "{disjoint}");
    }
    // Non-ASCII bracket classes stay wildcards for DENY coverage and derived roots too.
    assert!(!super::restrictions_cover_subtree(
        [
            ("/r/g/G/data/**", &Permission::READ),
            ("/r/g/G/data/n1/uploads/[é]/**", &Permission::DENY),
        ],
        sub,
        &Permission::READ
    ));
    let non_ascii_grant = [PathRestriction {
        pattern: "/r/g/G/data/n1/uploads/[é]/**".to_string(),
        permission: Permission::READ,
    }];
    assert!(
        readable_roots(
            &granted(&[("/r/g/G/data/**", Permission::READ)]),
            Some(&non_ascii_grant),
            "/r/g/G/data/n1/uploads",
        )
        .is_empty()
    );
}
