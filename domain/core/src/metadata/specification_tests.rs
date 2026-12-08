//! Tests the community profile markers and the built-in profile tags.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{CRATE_PROFILE_IRI, is_builtin_profile, is_rocrate_specification};

#[test]
fn community_profiles_markers() {
    assert!(is_rocrate_specification("https://w3id.org/ro/crate/1.3"));
    assert!(is_rocrate_specification(
        "https://w3id.org/ro/wfrun/workflow/0.5"
    ));
    assert!(is_rocrate_specification(
        "https://w3id.org/workflowhub/workflow-ro-crate/1.0"
    ));
    assert!(!is_rocrate_specification(
        "https://w3id.org/aruna/profile/01J"
    ));
    assert!(!is_rocrate_specification("https://example.org/profile"));
}

#[test]
fn builtin_profile_tags() {
    // The built-in Profile must tag, so it is never a bare version marker.
    assert!(is_builtin_profile(CRATE_PROFILE_IRI));
    assert!(!is_rocrate_specification(CRATE_PROFILE_IRI));
    assert!(!is_builtin_profile("https://w3id.org/ro/wfrun/process/0.4"));
    for iri in [super::ZENODO_PROFILE_IRI, super::INVENIO_PROFILE_IRI] {
        assert!(is_builtin_profile(iri) && !is_rocrate_specification(iri));
    }
}
