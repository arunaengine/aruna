//! Maps a harvested oai_dc record into an RO-Crate JSON-LD document.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;

use chrono::Datelike;
use serde_json::{Map, Value};

use crate::harvest::oai_pmh::parse::OaiRecord;

/// RO-Crate context the metadata registry validates against.
const ROCRATE_CONTEXT: &str = "https://w3id.org/ro/crate/1.2/context";
/// Profile the descriptor must conform to for a checked import to be accepted.
const ROCRATE_PROFILE: &str = "https://w3id.org/ro/crate/1.2";
/// DCMI Elements 1.1 namespace; each element becomes `{DC_ELEMENTS}{element}`.
const DC_ELEMENTS: &str = "http://purl.org/dc/elements/1.1/";
/// Stand-in publication date when neither Dublin Core nor the header carries one.
const UNKNOWN_DATE: &str = "1970-01-01";

/// Map one `oai_dc` record to an RO-Crate JSON-LD document (default, swappable):
/// one `./` Dataset keyed by DCMI term IRIs with repeats as arrays; descriptor,
/// `conformsTo`, `description` and `datePublished` are synthesized when absent.
pub fn dc_to_jsonld(record: &OaiRecord) -> String {
    let mut entity = Map::new();
    entity.insert("@id".to_string(), Value::String("./".to_string()));
    entity.insert("@type".to_string(), Value::String("Dataset".to_string()));

    entity.insert(
        "name".to_string(),
        Value::String(
            first_element(record, "title").unwrap_or_else(|| record.header.identifier.clone()),
        ),
    );
    entity.insert(
        "description".to_string(),
        Value::String(
            first_element(record, "description").unwrap_or_else(|| {
                format!("Harvested OAI-PMH record {}", record.header.identifier)
            }),
        ),
    );
    entity.insert(
        "datePublished".to_string(),
        Value::String(date_published(record)),
    );

    for element in distinct_elements(record) {
        let values: Vec<Value> = record
            .dc
            .iter()
            .filter(|(name, _)| name == &element)
            .map(|(_, value)| Value::String(value.clone()))
            .collect();
        let key = format!("{DC_ELEMENTS}{element}");
        let value = if values.len() == 1 {
            values.into_iter().next().expect("length checked")
        } else {
            Value::Array(values)
        };
        entity.insert(key, value);
    }

    let document = serde_json::json!({
        "@context": ROCRATE_CONTEXT,
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": {"@id": ROCRATE_PROFILE},
                "about": {"@id": "./"}
            },
            Value::Object(entity),
        ],
    });
    document.to_string()
}

fn first_element(record: &OaiRecord, element: &str) -> Option<String> {
    record
        .dc
        .iter()
        .find(|(name, value)| name == element && !value.trim().is_empty())
        .map(|(_, value)| value.clone())
}

/// Exactly one `datePublished` is required and it must parse, so an unparseable
/// Dublin Core `date` falls back to the header datestamp and then to the epoch.
fn date_published(record: &OaiRecord) -> String {
    record
        .dc
        .iter()
        .filter(|(name, _)| name == "date")
        .map(|(_, value)| value.as_str())
        .chain(std::iter::once(record.header.datestamp.as_str()))
        .find_map(crate_date)
        .unwrap_or_else(|| UNKNOWN_DATE.to_string())
}

/// The parser takes more forms than the crate check, such as a space before the time.
fn crate_date(value: &str) -> Option<String> {
    if let Ok(instant) = chrono::DateTime::parse_from_rfc3339(value) {
        return Some(instant.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true));
    }
    // The check wants a whole day, so a year or a month stands for its first one.
    let day = match value.len() {
        4 => format!("{value}-01-01"),
        7 => format!("{value}-01"),
        _ => value.to_string(),
    };
    let date = chrono::NaiveDate::parse_from_str(&day, "%Y-%m-%d").ok()?;
    (0..=9999).contains(&date.year()).then(|| date.to_string())
}

/// Element local names in first-seen order, without duplicates.
fn distinct_elements(record: &OaiRecord) -> Vec<String> {
    let mut seen: Vec<String> = Vec::new();
    for (element, _) in &record.dc {
        if !seen.contains(element) {
            seen.push(element.clone());
        }
    }
    seen
}

/// Canonical Dublin Core element order for a stable oai_dc rendering.
const DC_ELEMENT_ORDER: [&str; 15] = [
    "title",
    "creator",
    "subject",
    "description",
    "publisher",
    "contributor",
    "date",
    "type",
    "format",
    "identifier",
    "source",
    "language",
    "relation",
    "coverage",
    "rights",
];

/// schema.org property (local name) -> Dublin Core element crosswalk.
const SCHEMA_CROSSWALK: [(&str, &str); 15] = [
    ("name", "title"),
    ("description", "description"),
    ("author", "creator"),
    ("creator", "creator"),
    ("contributor", "contributor"),
    ("datePublished", "date"),
    ("dateCreated", "date"),
    ("license", "rights"),
    ("keywords", "subject"),
    ("identifier", "identifier"),
    ("publisher", "publisher"),
    ("inLanguage", "language"),
    ("encodingFormat", "format"),
    ("isPartOf", "relation"),
    ("hasPart", "relation"),
];

/// Map a stored RO-Crate JSON-LD document to `oai_dc` pairs in canonical order
/// (default crosswalk, swappable): DCMI-IRI properties round-trip, schema.org
/// documents down-project lossily, and the result always carries a `title`.
pub fn jsonld_to_dc(jsonld: &str, fallback_title: &str) -> Vec<(String, String)> {
    let mut collected: Vec<(&'static str, Vec<String>)> = DC_ELEMENT_ORDER
        .iter()
        .map(|element| (*element, Vec::new()))
        .collect();

    if let Ok(value) = serde_json::from_str::<Value>(jsonld)
        && let Some(entity) = main_entity(&value)
    {
        collect_dc_elements(entity, &linked_entities(&value), &mut collected);
    }

    if title_slot(&collected).is_empty() {
        push_element(&mut collected, "title", fallback_title.to_string());
    }

    let mut pairs = Vec::new();
    for (element, values) in &collected {
        for value in values {
            if !value.is_empty() {
                pairs.push((element.to_string(), value.clone()));
            }
        }
    }
    pairs
}

fn title_slot<'a>(collected: &'a [(&'static str, Vec<String>)]) -> &'a [String] {
    collected
        .iter()
        .find(|(element, _)| *element == "title")
        .map(|(_, values)| values.as_slice())
        .unwrap_or(&[])
}

fn push_element(collected: &mut [(&'static str, Vec<String>)], element: &str, value: String) {
    if let Some((_, values)) = collected.iter_mut().find(|(name, _)| *name == element) {
        values.push(value);
    }
}

/// The primary node: the RO-Crate root `./` Dataset, else the first non-descriptor
/// entity, else the value itself when it is a single node.
fn main_entity(value: &Value) -> Option<&Value> {
    let Some(graph) = value.get("@graph").and_then(Value::as_array) else {
        return value.is_object().then_some(value);
    };
    graph
        .iter()
        .find(|entity| entity.get("@id").and_then(Value::as_str) == Some("./"))
        .or_else(|| {
            graph.iter().find(|entity| {
                entity.get("@id").and_then(Value::as_str) != Some("ro-crate-metadata.json")
            })
        })
        .or_else(|| graph.first())
}

/// The entities of a flat crate by their `@id`.
fn linked_entities(document: &Value) -> HashMap<&str, &Value> {
    let graph = document.get("@graph").and_then(Value::as_array);
    let entities = graph.into_iter().flatten();
    entities
        .filter_map(|entity| Some((entity.get("@id")?.as_str()?, entity)))
        .collect()
}

fn collect_dc_elements(
    entity: &Value,
    entities: &HashMap<&str, &Value>,
    collected: &mut [(&'static str, Vec<String>)],
) {
    let dcmi_present = DC_ELEMENT_ORDER
        .iter()
        .any(|element| entity.get(format!("{DC_ELEMENTS}{element}")).is_some());

    if dcmi_present {
        for element in DC_ELEMENT_ORDER {
            if let Some(value) = entity.get(format!("{DC_ELEMENTS}{element}")) {
                for named in named_values(entities, element, value) {
                    push_element(collected, element, named);
                }
            }
        }
        return;
    }

    for (schema_local, element) in SCHEMA_CROSSWALK {
        if let Some(value) = schema_property(entity, schema_local) {
            for named in named_values(entities, element, value) {
                push_element(collected, element, named);
            }
        }
    }
    if let Some(value) = entity.get("@type") {
        for extracted in extract_values(value) {
            push_element(collected, "type", extracted);
        }
    }
}

/// The values of `element`, where a reference gives the name of its entity and a text stays.
fn named_values(entities: &HashMap<&str, &Value>, element: &str, value: &Value) -> Vec<String> {
    match value {
        Value::Array(items) => (items.iter())
            .flat_map(|item| named_values(entities, element, item))
            .collect(),
        Value::Object(object) if !object.contains_key("name") && !object.contains_key("@value") => {
            let id = object.get("@id").and_then(Value::as_str);
            let name = id.and_then(|id| linked_name(entities, element, id));
            name.map_or_else(|| extract_values(value), |name| vec![name])
        }
        _ => extract_values(value),
    }
}

/// The name of a person, publisher or license that `id` links to. A license keeps its web
/// address, which catalogues recognize.
fn linked_name(entities: &HashMap<&str, &Value>, element: &str, id: &str) -> Option<String> {
    let named = matches!(element, "creator" | "publisher" | "contributor")
        || (element == "rights" && url::Url::parse(id).is_err());
    // An export writes the id of a file of the crate with a leading `./`.
    let entity = (entities
        .get(id)
        .or_else(|| entities.get(format!("./{id}").as_str())))
    .filter(|_| named)?;
    let names = extract_values(schema_property(entity, "name")?);
    names.into_iter().find(|name| !name.trim().is_empty())
}

/// Look up a schema.org property by bare, prefixed, or full-IRI key form.
fn schema_property<'a>(entity: &'a Value, local: &str) -> Option<&'a Value> {
    for key in [
        local.to_string(),
        format!("schema:{local}"),
        format!("http://schema.org/{local}"),
        format!("https://schema.org/{local}"),
    ] {
        if let Some(value) = entity.get(&key) {
            return Some(value);
        }
    }
    None
}

/// Flatten a JSON-LD value into scalar strings, following `name`/`@value`/`@id`
/// for object references and expanding arrays.
fn extract_values(value: &Value) -> Vec<String> {
    match value {
        Value::String(text) => vec![text.clone()],
        Value::Bool(flag) => vec![flag.to_string()],
        Value::Number(number) => vec![number.to_string()],
        Value::Array(items) => items.iter().flat_map(extract_values).collect(),
        Value::Object(object) => object
            .get("name")
            .or_else(|| object.get("@value"))
            .or_else(|| object.get("@id"))
            .map(extract_values)
            .unwrap_or_default(),
        Value::Null => Vec::new(),
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;
    use crate::harvest::oai_pmh::parse::OaiHeader;

    fn record() -> OaiRecord {
        OaiRecord {
            header: OaiHeader {
                identifier: "oai:example.org:1".to_string(),
                datestamp: "2026-01-02".to_string(),
                deleted: false,
                sets: Vec::new(),
            },
            dc: vec![
                ("title".to_string(), "A dataset".to_string()),
                ("creator".to_string(), "Alice".to_string()),
                ("creator".to_string(), "Bob".to_string()),
            ],
        }
    }

    fn root(jsonld: &str) -> Value {
        let value: Value = serde_json::from_str(jsonld).unwrap();
        value["@graph"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entity| entity["@id"] == "./")
            .unwrap()
            .clone()
    }

    fn descriptor(jsonld: &str) -> Value {
        let value: Value = serde_json::from_str(jsonld).unwrap();
        value["@graph"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entity| entity["@id"] == "ro-crate-metadata.json")
            .unwrap()
            .clone()
    }

    // elements map to DCMI IRIs and repeats become arrays
    #[test]
    fn elements_become_iris() {
        let entity = root(&dc_to_jsonld(&record()));

        assert_eq!(entity["@type"], "Dataset");
        assert_eq!(entity["name"], "A dataset");
        assert_eq!(entity["http://purl.org/dc/elements/1.1/title"], "A dataset");
        assert_eq!(
            entity["http://purl.org/dc/elements/1.1/creator"],
            serde_json::json!(["Alice", "Bob"])
        );
    }

    #[test]
    fn descriptor_points_root() {
        let jsonld = dc_to_jsonld(&record());
        let entity = descriptor(&jsonld);
        assert_eq!(entity["@type"], "CreativeWork");
        assert_eq!(entity["about"]["@id"], "./");
        assert_eq!(entity["conformsTo"]["@id"], ROCRATE_PROFILE);
    }

    #[test]
    fn mandatory_properties_present() {
        let mut record = record();
        record.dc.clear();
        let entity = root(&dc_to_jsonld(&record));
        assert_eq!(entity["name"], "oai:example.org:1");
        assert!(
            entity["description"]
                .as_str()
                .unwrap()
                .contains("oai:example.org:1")
        );
        assert_eq!(entity["datePublished"], "2026-01-02");
    }

    #[test]
    fn unparseable_dates_fallback() {
        let mut record = record();
        record
            .dc
            .push(("date".to_string(), "circa 1900".to_string()));
        assert_eq!(root(&dc_to_jsonld(&record))["datePublished"], "2026-01-02");

        record.header.datestamp = "whenever".to_string();
        assert_eq!(root(&dc_to_jsonld(&record))["datePublished"], UNKNOWN_DATE);
    }

    // a Dublin Core date wins over the record datestamp
    #[test]
    fn dc_date_wins() {
        let mut record = record();
        record
            .dc
            .push(("date".to_string(), "2020-05-06".to_string()));
        assert_eq!(root(&dc_to_jsonld(&record))["datePublished"], "2020-05-06");
    }

    // A year or a month alone is kept as its first day, not replaced by the date of the header.
    #[test]
    fn partial_dates_kept() {
        for (date, published) in [("2019", "2019-01-01"), ("1955-03", "1955-03-01")] {
            let mut record = record();
            record.dc.push(("date".to_string(), date.to_string()));
            assert_eq!(root(&dc_to_jsonld(&record))["datePublished"], published);
        }
    }

    // Dates before 1970 stay as datePublished and pass the crate check.
    #[test]
    fn pre_epoch_dates() {
        for date in ["1955-03-01", "1955-03-01T10:00:00Z"] {
            let mut record = record();
            record.dc.push(("date".to_string(), date.to_string()));
            let jsonld = dc_to_jsonld(&record);
            let checked = craqle::validate_rocrate_jsonld(&jsonld);
            assert!(checked.is_ok(), "{date}: {checked:?}");
            assert_eq!(root(&jsonld)["datePublished"], date);
        }
    }

    // a date with a space or without leading zeros is stored in a form the crate check takes
    #[test]
    fn loose_dates_pass() {
        for (date, published) in [
            ("2020-05-06 10:00:00+00:00", "2020-05-06T10:00:00Z"),
            ("2020-05-06T10:00:00+02:00", "2020-05-06T10:00:00+02:00"),
            ("2020-5-6", "2020-05-06"),
        ] {
            let mut record = record();
            record.dc.push(("date".to_string(), date.to_string()));
            let jsonld = dc_to_jsonld(&record);
            let checked = craqle::validate_rocrate_jsonld(&jsonld);
            assert!(checked.is_ok(), "{date}: {checked:?}");
            assert_eq!(root(&jsonld)["datePublished"], published);
        }
    }

    #[test]
    fn harvested_document_roundtrips() {
        let jsonld = dc_to_jsonld(&record());
        let pairs = jsonld_to_dc(&jsonld, "urn:fallback");
        assert!(pairs.contains(&("title".to_string(), "A dataset".to_string())));
        assert_eq!(
            pairs
                .iter()
                .filter(|(element, _)| element == "creator")
                .count(),
            2
        );
    }

    // a native schema.org document projects down to Dublin Core
    #[test]
    fn native_projects_down() {
        let jsonld = serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [{
                "@id": "./",
                "@type": "Dataset",
                "name": "Native crate",
                "author": [{ "@id": "#alice", "name": "Alice" }, "Bob"],
                "datePublished": "2026-01-02",
                "license": { "@id": "https://spdx.org/licenses/CC0-1.0" },
                "keywords": "genomics"
            }]
        })
        .to_string();

        let pairs = jsonld_to_dc(&jsonld, "urn:fallback");
        assert!(pairs.contains(&("title".to_string(), "Native crate".to_string())));
        assert!(pairs.contains(&("creator".to_string(), "Alice".to_string())));
        assert!(pairs.contains(&("creator".to_string(), "Bob".to_string())));
        assert!(pairs.contains(&("date".to_string(), "2026-01-02".to_string())));
        assert!(pairs.contains(&(
            "rights".to_string(),
            "https://spdx.org/licenses/CC0-1.0".to_string()
        )));
        assert!(pairs.contains(&("subject".to_string(), "genomics".to_string())));
        assert!(pairs.contains(&("type".to_string(), "Dataset".to_string())));
    }

    // An export keeps people and publishers in entities of their own.
    #[test]
    fn linked_names_used() {
        let jsonld = serde_json::json!({
            "@graph": [
                {
                    "@id": "./",
                    "@type": "Dataset",
                    "name": "Flat crate",
                    "author": [{ "@id": "#alice" }, { "@id": "https://orcid.org/0000-0002-1825-0097" }],
                    "creator": { "@id": "#unnamed" },
                    "publisher": { "@id": "https://ror.org/033eqas34" },
                    "license": [
                        { "@id": "#terms" },
                        { "@id": "https://spdx.org/licenses/CC0-1.0" },
                        { "@id": "urn:license:own" },
                        { "@id": "LICENSE" }
                    ],
                    "identifier": { "@id": "https://doi.org/10.1234/five" }
                },
                { "@id": "#alice", "@type": "Person", "name": "Alice" },
                { "@id": "https://orcid.org/0000-0002-1825-0097", "name": ["Bob", "Robert"] },
                { "@id": "#unnamed", "@type": "Person", "name": { "@id": "#unnamed" } },
                { "@id": "https://ror.org/033eqas34", "name": "University" },
                { "@id": "#terms", "name": "Data use terms" },
                { "@id": "https://spdx.org/licenses/CC0-1.0", "name": "CC0 1.0" },
                { "@id": "urn:license:own", "name": "Own license" },
                { "@id": "./LICENSE", "name": "License file" },
                { "@id": "https://doi.org/10.1234/five", "name": "DOI" }
            ]
        })
        .to_string();

        let pairs = jsonld_to_dc(&jsonld, "urn:fallback");
        let of = |wanted: &str| -> Vec<&str> {
            let named = pairs.iter().filter(|(element, _)| element == wanted);
            named.map(|(_, value)| value.as_str()).collect()
        };
        assert_eq!(of("creator"), ["Alice", "Bob", "#unnamed"]);
        assert_eq!(of("publisher"), ["University"]);
        // Web addresses of licenses and identifiers stay, they say more than a name.
        assert_eq!(
            of("rights"),
            [
                "Data use terms",
                "https://spdx.org/licenses/CC0-1.0",
                "urn:license:own",
                "License file"
            ]
        );
        assert_eq!(of("identifier"), ["https://doi.org/10.1234/five"]);

        // The same holds for a crate that names Dublin Core elements itself.
        let creator = format!("{DC_ELEMENTS}creator");
        let jsonld = serde_json::json!({
            "@graph": [
                { "@id": "./", creator: [{ "@id": "#alice" }, "Carol"] },
                { "@id": "#alice", "name": "Alice" },
                { "@id": "./Carol", "@type": "File", "name": "Interview transcript" }
            ]
        });
        let pairs = jsonld_to_dc(&jsonld.to_string(), "urn:fallback");
        let creators = pairs.iter().filter(|(element, _)| element == "creator");
        let creators: Vec<&str> = creators.map(|(_, value)| value.as_str()).collect();
        assert_eq!(creators, ["Alice", "Carol"]);
    }

    // Linked contributor entities resolve to their names in both schema.org and DCMI crates.
    #[test]
    fn contributor_uses_name() {
        let jsonld = serde_json::json!({
            "@graph": [
                {
                    "@id": "./",
                    "@type": "Dataset",
                    "name": "Flat crate",
                    "contributor": [
                        { "@id": "#carol" },
                        { "@id": "https://orcid.org/0000-0002-1825-0097" }
                    ]
                },
                { "@id": "#carol", "@type": "Person", "name": "Carol" },
                { "@id": "https://orcid.org/0000-0002-1825-0097", "name": "Bob" }
            ]
        });
        let pairs = jsonld_to_dc(&jsonld.to_string(), "urn:fallback");
        let names: Vec<&str> = pairs
            .iter()
            .filter(|(element, _)| element == "contributor")
            .map(|(_, value)| value.as_str())
            .collect();
        assert_eq!(names, ["Carol", "Bob"]);

        let contributor = format!("{DC_ELEMENTS}contributor");
        let dcmi = serde_json::json!({
            "@graph": [
                { "@id": "./", contributor: { "@id": "#carol" } },
                { "@id": "#carol", "@type": "Person", "name": "Carol" }
            ]
        });
        let pairs = jsonld_to_dc(&dcmi.to_string(), "urn:fallback");
        let names: Vec<&str> = pairs
            .iter()
            .filter(|(element, _)| element == "contributor")
            .map(|(_, value)| value.as_str())
            .collect();
        assert_eq!(names, ["Carol"]);
    }

    // malformed JSON-LD still yields a title
    #[test]
    fn malformed_yields_title() {
        let pairs = jsonld_to_dc("not json", "urn:fallback");
        assert_eq!(
            pairs,
            vec![("title".to_string(), "urn:fallback".to_string())]
        );
    }

    #[test]
    fn canonical_order_stable() {
        let jsonld = serde_json::json!({
            "@graph": [{ "@id": "./", "@type": "Dataset", "license": "CC0", "name": "N" }]
        })
        .to_string();
        let pairs = jsonld_to_dc(&jsonld, "urn:fallback");
        let elements: Vec<&str> = pairs.iter().map(|(element, _)| element.as_str()).collect();
        // title precedes type precedes rights in canonical DC order.
        assert_eq!(elements, vec!["title", "type", "rights"]);
    }
}
