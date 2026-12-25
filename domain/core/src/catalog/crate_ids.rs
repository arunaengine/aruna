//! Writes the ids of an RO-Crate as addresses, so that no graph has to leave them out.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use serde_json::Value;

use super::rocrate_jsonld::JsonLdKeywords;

/// The id as an address: `a b[1]` becomes `a%20b%5B1%5D`. An id that is one already stays, also
/// with letters beyond ASCII.
pub fn encode_id(id: &str) -> String {
    if id.starts_with("_:") {
        return id.to_string();
    }
    let host = id.find("://").map_or(0, |scheme| {
        let host = &id[scheme + 3..];
        scheme + 3 + host.find(['/', '?', '#']).unwrap_or(host.len())
    });
    let mut encoded = String::with_capacity(id.len());
    for (at, letter) in id.char_indices() {
        let kept = match letter {
            '\0'..=' ' | '\x7f' | '"' | '<' | '>' | '\\' | '^' | '`' | '{' | '|' | '}' => false,
            // Brackets are only allowed around the number of a host.
            '[' | ']' => at < host,
            '%' => (id.as_bytes().get(at + 1..at + 3))
                .is_some_and(|digits| digits.iter().all(u8::is_ascii_hexdigit)),
            _ => true,
        };
        match kept {
            true => encoded.push(letter),
            false => encoded.push_str(&format!("%{:02X}", u32::from(letter))),
        }
    }
    encoded
}

/// Encodes every id of the document, entities and references alike. Callers store the result, since
/// each node builds a stored document by itself. Text that is no JSON stays as it is.
pub fn encode_document(jsonld: &mut String) {
    let Ok(mut document) = serde_json::from_str::<Value>(jsonld) else {
        return;
    };
    let keywords = JsonLdKeywords::new(&document);
    if encode_value(&mut document, &keywords) {
        *jsonld = document.to_string();
    }
}

/// Encodes the ids below the value and tells whether one changed.
fn encode_value(value: &mut Value, keywords: &JsonLdKeywords) -> bool {
    match value {
        Value::Array(values) => (values.iter_mut()).fold(false, |changed, value| {
            encode_value(value, keywords) | changed
        }),
        Value::Object(object) => {
            let entries = object.iter_mut().filter(|(key, _)| !opaque(key));
            entries.fold(false, |changed, (key, value)| match value {
                Value::String(id) if keywords.is_id(key) => {
                    let encoded = encode_id(id);
                    std::mem::replace(id, encoded) != *id || changed
                }
                value => encode_value(value, keywords) | changed,
            })
        }
        _ => false,
    }
}

/// Values of these keys hold no ids of the document.
fn opaque(key: &str) -> bool {
    matches!(key, "@context" | "@value")
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    #[test]
    fn encodes_once() {
        for (id, encoded) in [
            ("./data/my file.txt", "./data/my%20file.txt"),
            ("./data/my%20file.txt", "./data/my%20file.txt"),
            ("./scan [1].png", "./scan%20%5B1%5D.png"),
            ("./100%.csv", "./100%25.csv"),
            ("./50% off%2.csv", "./50%25%20off%252.csv"),
            ("s3://bucket/a{b}.txt", "s3://bucket/a%7Bb%7D.txt"),
            ("http://[::1]:80/[a]", "http://[::1]:80/%5Ba%5D"),
            ("#Lena \u{fc}.", "#Lena%20\u{fc}."),
            ("_:b 1", "_:b 1"),
            ("https://e.org/a?b=c#d", "https://e.org/a?b=c#d"),
        ] {
            assert_eq!(encode_id(id), encoded);
            assert_eq!(encode_id(encoded), encoded, "{id} stays once it is encoded");
        }
    }

    #[test]
    fn encodes_references() {
        let mut document =
            r##"{"@context": ["https://w3id.org/ro/crate/1.2/context", {"key": "@id"}],
            "@graph": [{"key": "#a b", "name": "a b", "url": "s3://b/a b",
            "author": [{"@id": "#c d"}], "size": {"@value": {"@id": "e f"}, "@type": "@json"}}]}"##
                .to_string();
        encode_document(&mut document);
        let document: Value = serde_json::from_str(&document).unwrap();
        let entity = &document["@graph"][0];
        assert_eq!(
            (&entity["key"], &entity["name"]),
            (&"#a%20b".into(), &"a b".into())
        );
        assert_eq!(entity["url"], "s3://b/a b");
        assert_eq!(entity["author"][0]["@id"], "#c%20d");
        assert_eq!(entity["size"]["@value"]["@id"], "e f");
    }
}
