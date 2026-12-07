//! Tests search cursor signing, tamper checks, result merging and pagination ties.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

fn secret_key(seed: u8) -> iroh::SecretKey {
    iroh::SecretKey::from_bytes(&[seed; 32])
}

fn node_id(seed: u8) -> NodeId {
    secret_key(seed).public()
}

fn signed_cursor(
    fingerprint: [u8; 32],
    watermark: SearchWatermark,
    resume: Vec<(NodeId, u32)>,
    seed: u8,
) -> SearchCursor {
    let secret = secret_key(seed);
    SearchCursor::new_signed(fingerprint, watermark, resume, secret.public(), |bytes| {
        secret.sign(bytes)
    })
    .expect("search cursor signs")
}

fn hit(graph: &str, subject: &str, score: f32) -> MetadataSearchHit {
    MetadataSearchHit {
        document_id: graph.to_string(),
        group_id: "01G".to_string(),
        document_path: format!("datasets/{graph}"),
        graph_iri: format!("https://w3id.org/aruna/{graph}"),
        subject_iri: subject.to_string(),
        score,
        title: subject.to_string(),
        snippet: None,
        subject_types: Vec::new(),
    }
}

#[test]
fn cursor_roundtrips() {
    let signer = node_id(9);
    let cursor = signed_cursor(
        [7u8; 32],
        SearchWatermark {
            score: 0.8,
            graph_iri: "https://w3id.org/aruna/01A".to_string(),
            subject_iri: "./file.txt".to_string(),
        },
        vec![(node_id(1), 3), (node_id(2), 0)],
        9,
    );
    let decoded = SearchCursor::decode(&cursor.encode().unwrap(), &[signer]).unwrap();
    assert_eq!(decoded, cursor);
    assert_eq!(decoded.payload.watermark.score.to_bits(), 0.8f32.to_bits());
    let positions = decoded.resume_positions();
    assert_eq!(positions.get(&node_id(1)), Some(&3));
    assert_eq!(positions.get(&node_id(2)), Some(&0));
}

#[test]
fn decode_rejects_garbage() {
    assert_eq!(
        SearchCursor::decode("not*base64", &[node_id(1)]),
        Err(SearchCursorError::Invalid)
    );
    assert_eq!(
        SearchCursor::decode("QUJD", &[node_id(1)]),
        Err(SearchCursorError::Invalid)
    );

    let mut cursor = signed_cursor(
        [0u8; 32],
        SearchWatermark {
            score: 1.0,
            graph_iri: "g".to_string(),
            subject_iri: "s".to_string(),
        },
        Vec::new(),
        1,
    );
    cursor.version = 1;
    assert_eq!(
        SearchCursor::decode(&cursor.encode().unwrap(), &[node_id(1)]),
        Err(SearchCursorError::Invalid)
    );
}

#[test]
fn decode_rejects_tampering() {
    let signer = node_id(1);
    let cursor = signed_cursor(
        [0u8; 32],
        SearchWatermark {
            score: 1.0,
            graph_iri: "g".to_string(),
            subject_iri: "s".to_string(),
        },
        vec![(node_id(2), 1)],
        1,
    );

    assert_eq!(
        SearchCursor::decode(&cursor.encode().unwrap(), &[node_id(9)]),
        Err(SearchCursorError::Invalid)
    );

    let mut forged = cursor;
    forged.payload.resume[0].1 = 99;
    assert_eq!(
        SearchCursor::decode(&forged.encode().unwrap(), &[signer]),
        Err(SearchCursorError::Invalid)
    );
}

#[test]
fn decode_caps_resume() {
    let watermark = || SearchWatermark {
        score: 1.0,
        graph_iri: "g".to_string(),
        subject_iri: "s".to_string(),
    };
    let at_cap = signed_cursor(
        [0u8; 32],
        watermark(),
        (0..MAX_RESUME_NODES)
            .map(|index| (node_id(index as u8), 0))
            .collect(),
        1,
    );
    assert!(SearchCursor::decode(&at_cap.encode().unwrap(), &[node_id(1)]).is_ok());

    // A cursor forged past the cap (bypassing issuance) is still rejected.
    let secret = secret_key(1);
    let resume: Vec<_> = (0..=MAX_RESUME_NODES)
        .map(|index| (*node_id(index as u8).as_bytes(), 0u32))
        .collect();
    let mark = watermark();
    let payload = SearchCursorPayload {
        watermark: mark,
        resume,
    };
    let signing_bytes = cursor_signing_bytes(
        SEARCH_CURSOR_CONTEXT,
        SEARCH_CURSOR_VERSION,
        *secret.public().as_bytes(),
        [0u8; 32],
        &payload,
    )
    .unwrap();
    let forged = SearchCursor {
        version: SEARCH_CURSOR_VERSION,
        signer: *secret.public().as_bytes(),
        fingerprint: [0u8; 32],
        payload,
        signature: secret.sign(&signing_bytes),
    };
    assert_eq!(
        SearchCursor::decode(&forged.encode().unwrap(), &[secret.public()]),
        Err(SearchCursorError::Invalid)
    );
}

#[test]
fn issuance_caps_resume() {
    // Above-cap fan-out is truncated at issuance so replay never 400s.
    let over = signed_cursor(
        [0u8; 32],
        SearchWatermark {
            score: 1.0,
            graph_iri: "g".to_string(),
            subject_iri: "s".to_string(),
        },
        (0..=MAX_RESUME_NODES)
            .map(|index| (node_id(index as u8), index as u32))
            .collect(),
        1,
    );
    assert_eq!(over.payload.resume.len(), MAX_RESUME_NODES);
    assert!(SearchCursor::decode(&over.encode().unwrap(), &[node_id(1)]).is_ok());
}

#[test]
fn fingerprint_binds_query() {
    let base = query_fingerprint("alpha", None, Some(ApiQueryMode::Distributed), None, None);
    assert_eq!(
        base,
        query_fingerprint("alpha", None, Some(ApiQueryMode::Distributed), None, None)
    );
    assert_ne!(
        base,
        query_fingerprint("beta", None, Some(ApiQueryMode::Distributed), None, None)
    );
    assert_ne!(
        base,
        query_fingerprint(
            "alpha",
            Some(&["g".to_string()]),
            Some(ApiQueryMode::Distributed),
            None,
            None
        )
    );
    assert_ne!(
        base,
        query_fingerprint("alpha", None, Some(ApiQueryMode::Local), None, None)
    );
    assert_ne!(
        base,
        query_fingerprint(
            "alpha",
            None,
            Some(ApiQueryMode::Distributed),
            Some("https://w3id.org/ro/crate/1.2"),
            None
        )
    );
    let group = GroupId::from_bytes([7u8; 16]);
    assert_ne!(
        base,
        query_fingerprint(
            "alpha",
            None,
            Some(ApiQueryMode::Distributed),
            None,
            Some(group)
        )
    );
    assert_ne!(
        query_fingerprint(
            "alpha",
            None,
            Some(ApiQueryMode::Distributed),
            None,
            Some(group)
        ),
        query_fingerprint(
            "alpha",
            None,
            Some(ApiQueryMode::Distributed),
            None,
            Some(GroupId::from_bytes([8u8; 16]))
        )
    );
}

#[test]
fn merge_keeps_snippet() {
    let mut bare = hit("01A", "./file.txt", 0.5);
    bare.snippet = None;
    let mut enriched = hit("01A", "./file.txt", 0.8);
    enriched.snippet = Some("matched text".to_string());

    let merged = merge_search_hits(vec![bare, enriched]);
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].score, 0.8);
    assert_eq!(merged[0].snippet.as_deref(), Some("matched text"));

    // Enrichment survives even when the lower-scored copy is the enriched one.
    let mut top = hit("01B", "./file.txt", 0.9);
    top.snippet = None;
    let mut low = hit("01B", "./file.txt", 0.2);
    low.snippet = Some("kept".to_string());
    let merged = merge_search_hits(vec![top, low]);
    assert_eq!(merged[0].score, 0.9);
    assert_eq!(merged[0].snippet.as_deref(), Some("kept"));
}

#[test]
fn merge_keeps_types() {
    // Only the node that described the subject knows its rdf:type IRIs.
    let types = vec!["http://schema.org/MediaObject".to_string()];
    let bare = hit("01A", "./file.txt", 0.9);
    let mut typed = hit("01A", "./file.txt", 0.4);
    typed.subject_types = types.clone();
    assert_eq!(
        merge_search_hits(vec![bare.clone(), typed.clone()])[0].subject_types,
        types
    );

    let mut winner = hit("01B", "./file.txt", 0.9);
    winner.subject_types = types.clone();
    let mut loser = hit("01B", "./file.txt", 0.4);
    loser.subject_types = vec!["http://schema.org/Dataset".to_string()];
    assert_eq!(
        merge_search_hits(vec![loser, winner])[0].subject_types,
        types
    );
}

#[test]
fn merge_orders_keys() {
    let merged = merge_search_hits(vec![
        hit("01B", "./file-b.txt", 0.7),
        hit("01A", "./file-b.txt", 0.7),
        hit("01A", "./file-a.txt", 0.7),
        hit("01C", "./file-c.txt", 0.9),
    ]);
    let keys: Vec<_> = merged
        .iter()
        .map(|h| (h.graph_iri.as_str(), h.subject_iri.as_str()))
        .collect();
    assert_eq!(
        keys,
        // Equal scores follow craqle's hash tie-break, not IRI order.
        vec![
            ("https://w3id.org/aruna/01C", "./file-c.txt"),
            ("https://w3id.org/aruna/01B", "./file-b.txt"),
            ("https://w3id.org/aruna/01A", "./file-a.txt"),
            ("https://w3id.org/aruna/01A", "./file-b.txt"),
        ]
    );
}

#[test]
fn merge_exact_scores() {
    let make = |document_id: &str, score: f32, title: &str| {
        let mut copy = hit("01A", "./file.txt", score);
        copy.document_id = document_id.to_string();
        copy.title = title.to_string();
        copy
    };
    // Craqle ranks exact scores, so a slightly higher score beats a smaller id.
    let low_id = make("01AAA", 0.100_000_1, "low-id");
    let high_id = make("01BBB", 0.100_000_4, "high-id");
    let merged = merge_search_hits(vec![low_id.clone(), high_id.clone()]);
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].document_id, "01BBB");

    let tied = make("01CCC", 0.100_000_4, "tied");
    let merged_one = merge_search_hits(vec![high_id.clone(), tied.clone()]);
    let merged_two = merge_search_hits(vec![tied, high_id]);
    assert_eq!(merged_one[0].document_id, "01BBB");
    assert_eq!(merged_two[0].document_id, "01BBB");
    assert_eq!(merged_one[0].title, merged_two[0].title);
}

#[test]
fn paginate_hashed_ties() {
    // Craqle's hash tie-break puts b before a although a has the smaller IRIs;
    // the coordinator must follow it or page two drops a.
    let a = hit("01A", "./a", 0.5);
    let b = hit("01B", "./b", 0.5);
    assert_eq!(compare_hits(&b, &a), Ordering::Less);

    // Page 1: the node returns its craqle-ordered top-1 prefix.
    let page1 = paginate(
        vec![NodeSearchResult {
            node_id: node_id(1),
            hits: vec![b.clone()],
            saturated: true,
        }],
        None,
        1,
        MAX_PAGINATION_DEPTH,
    );
    assert_eq!(page1.hits.len(), 1);
    assert_eq!(page1.hits[0].subject_iri, "./b");
    let next = page1.next.expect("node was saturated");

    // Page 2: the deeper fetch surfaces a, which must still be emitted.
    let page2 = paginate(
        vec![NodeSearchResult {
            node_id: node_id(1),
            hits: vec![b, a],
            saturated: false,
        }],
        Some(next.watermark),
        1,
        MAX_PAGINATION_DEPTH,
    );
    let subjects: Vec<_> = page2
        .hits
        .iter()
        .map(|hit| hit.subject_iri.as_str())
        .collect();
    assert_eq!(subjects, vec!["./a"]);
}

#[test]
fn tie_cut_pages() {
    // A node that cuts equal-score candidates in `tie_order` pages without loss,
    // although 01C precedes 01A there and would be cut after it by document id.
    let candidates = vec![hit("01A", "./root", 1.0), hit("01C", "./root", 1.0)];
    let cut = |depth: usize| {
        let mut hits = candidates.clone();
        hits.sort_by(|left, right| {
            tie_order(
                (&left.graph_iri, &left.subject_iri),
                (&right.graph_iri, &right.subject_iri),
            )
        });
        hits.truncate(depth);
        hits
    };
    assert_eq!(cut(1)[0].document_id, "01C");

    let mut watermark = None;
    let mut emitted = Vec::new();
    for depth in 1..=candidates.len() {
        let page = paginate(
            vec![NodeSearchResult {
                node_id: node_id(1),
                hits: cut(depth),
                saturated: depth < candidates.len(),
            }],
            watermark,
            1,
            MAX_PAGINATION_DEPTH,
        );
        emitted.extend(page.hits.into_iter().map(|hit| hit.document_id));
        watermark = page.next.map(|next| next.watermark);
    }
    assert_eq!(emitted, vec!["01C", "01A"]);
    assert!(watermark.is_none());
}

#[test]
fn paginate_first_page() {
    let node = NodeSearchResult {
        node_id: node_id(1),
        hits: vec![
            hit("01A", "./a", 0.9),
            hit("01B", "./b", 0.8),
            hit("01C", "./c", 0.7),
        ],
        saturated: true,
    };
    let page = paginate(vec![node], None, 2, MAX_PAGINATION_DEPTH);
    assert_eq!(page.hits.len(), 2);
    assert_eq!(page.hits[0].subject_iri, "./a");
    assert_eq!(page.hits[1].subject_iri, "./b");
    let next = page.next.expect("more pages remain");
    assert_eq!(next.watermark.subject_iri, "./b");
    // Two raw hits are at or above the watermark, so resume past them.
    assert_eq!(next.resume, vec![(node_id(1), 2)]);
}

#[test]
fn paginate_second_page() {
    let hits = vec![
        hit("01A", "./a", 0.9),
        hit("01B", "./b", 0.8),
        hit("01C", "./c", 0.7),
    ];
    let watermark = SearchWatermark {
        score: 0.8,
        graph_iri: "https://w3id.org/aruna/01B".to_string(),
        subject_iri: "./b".to_string(),
    };
    let node = NodeSearchResult {
        node_id: node_id(1),
        hits,
        saturated: false,
    };
    let page = paginate(vec![node], Some(watermark), 2, MAX_PAGINATION_DEPTH);
    assert_eq!(page.hits.len(), 1);
    assert_eq!(page.hits[0].subject_iri, "./c");
    assert!(page.next.is_none());
}

#[test]
fn paginate_dedups_hits() {
    let left = NodeSearchResult {
        node_id: node_id(1),
        hits: vec![hit("01A", "./shared", 0.9), hit("01B", "./l", 0.6)],
        saturated: false,
    };
    let right = NodeSearchResult {
        node_id: node_id(2),
        hits: vec![hit("01A", "./shared", 0.5), hit("01C", "./r", 0.7)],
        saturated: false,
    };
    let page = paginate(vec![left, right], None, 1, MAX_PAGINATION_DEPTH);
    assert_eq!(page.hits.len(), 1);
    assert_eq!(page.hits[0].subject_iri, "./shared");
    assert_eq!(page.hits[0].score, 0.9);
    let next = page.next.unwrap();
    let resume: HashMap<_, _> = next.resume.into_iter().collect();
    // Resume counts each node's raw hits at or above the watermark by local
    // score: node 1 owns the 0.9 copy, node 2's 0.5 sorts below and counts zero.
    assert_eq!(resume.get(&node_id(1)), Some(&1));
    assert_eq!(resume.get(&node_id(2)), Some(&0));
}

#[test]
fn paginate_saturated_node() {
    let watermark = SearchWatermark {
        score: 0.9,
        graph_iri: "https://w3id.org/aruna/01A".to_string(),
        subject_iri: "./a".to_string(),
    };
    let node = NodeSearchResult {
        node_id: node_id(1),
        hits: vec![hit("01A", "./a", 0.9)],
        saturated: true,
    };
    let page = paginate(vec![node], Some(watermark.clone()), 2, MAX_PAGINATION_DEPTH);
    assert!(page.hits.is_empty());
    let next = page.next.expect("saturation keeps paging");
    assert_eq!(next.watermark, watermark);
    assert_eq!(next.resume, vec![(node_id(1), 1)]);
}

#[test]
fn saturated_duplicate_progresses() {
    // Node 1 owns the winning copy and is exhausted; node 2 holds the same
    // hit at a lower score plus a deeper unique hit that paging must reach.
    let a_hits = [hit("01S", "./shared", 0.9)];
    let b_hits = [hit("01S", "./shared", 0.5), hit("01U", "./unique", 0.3)];
    let mut watermark = Some(SearchWatermark {
        score: 0.9,
        graph_iri: "https://w3id.org/aruna/01S".to_string(),
        subject_iri: "./shared".to_string(),
    });
    let mut resume: HashMap<NodeId, u32> = HashMap::new();
    let mut emitted = Vec::new();

    for _ in 0..4 {
        let depth = MAX_PAGINATION_DEPTH;
        let a_limit = resume_fetch_limit(&resume, node_id(1), 1, depth);
        let b_limit = resume_fetch_limit(&resume, node_id(2), 1, depth);
        let a_page: Vec<_> = a_hits.iter().take(a_limit).cloned().collect();
        let b_page: Vec<_> = b_hits.iter().take(b_limit).cloned().collect();
        let node_results = vec![
            NodeSearchResult {
                node_id: node_id(1),
                saturated: a_page.len() >= a_limit,
                hits: a_page,
            },
            NodeSearchResult {
                node_id: node_id(2),
                saturated: b_page.len() >= b_limit,
                hits: b_page,
            },
        ];
        let page = paginate(node_results, watermark.clone(), 1, depth);
        emitted.extend(page.hits.iter().map(|hit| hit.subject_iri.clone()));
        match page.next {
            Some(cursor) => {
                watermark = Some(cursor.watermark);
                resume = cursor.resume.into_iter().collect();
            }
            None => break,
        }
    }

    assert!(
        emitted.iter().any(|subject| subject == "./unique"),
        "duplicate-only prefix stalled paging: {emitted:?}"
    );
}

#[test]
fn paginate_churn() {
    let watermark = SearchWatermark {
        score: 0.8,
        graph_iri: "https://w3id.org/aruna/01B".to_string(),
        subject_iri: "./b".to_string(),
    };
    // A higher-scored hit appears between pages; it sorts above the watermark
    // and must be suppressed rather than duplicated onto a later page.
    let node = NodeSearchResult {
        node_id: node_id(1),
        hits: vec![
            hit("01Z", "./new", 0.95),
            hit("01A", "./a", 0.9),
            hit("01C", "./c", 0.7),
        ],
        saturated: false,
    };
    let page = paginate(vec![node], Some(watermark), 5, MAX_PAGINATION_DEPTH);
    let subjects: Vec<_> = page.hits.iter().map(|h| h.subject_iri.as_str()).collect();
    assert_eq!(subjects, vec!["./c"]);
}

#[test]
fn paginate_stops_depth() {
    let node = NodeSearchResult {
        node_id: node_id(1),
        hits: vec![hit("01A", "./a", 0.9), hit("01B", "./b", 0.8)],
        saturated: true,
    };
    let page = paginate(vec![node], None, 1, 1);
    assert_eq!(page.hits.len(), 1);
    // Deepest resume (1) has reached the cap, so no continuation is offered,
    // but the response still marks the page as truncated rather than exhausted.
    assert!(page.next.is_none());
    assert!(page.truncated);
}

#[test]
fn resume_defaults_deepest() {
    let mut resume = HashMap::new();
    resume.insert(node_id(1), 4);
    resume.insert(node_id(2), 7);
    assert_eq!(resume_fetch_limit(&resume, node_id(1), 3, 1000), 7);
    // Unknown node uses the deepest known resume plus a page.
    assert_eq!(resume_fetch_limit(&resume, node_id(9), 3, 1000), 10);
    // Empty resume is the first-page case.
    assert_eq!(resume_fetch_limit(&HashMap::new(), node_id(9), 3, 1000), 3);
    // Depth cap clamps the fetch.
    assert_eq!(resume_fetch_limit(&resume, node_id(2), 100, 25), 25);
}
