//! Tests datasets: fields read from the entity, a save of only what changed at the revision read,
//! a conflict, file entities, listings, creates named by their path, and the dataset subject.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::bindings::aruna::plugin::types::{Invocation, Trigger};
use crate::host::fake::{Fake, install};
use crate::{WatchEvent, handle, objects};

fn seeded() -> Fake {
    let fake = install(&[("raw/reads.fq", b"ACGT", "v1")]);
    let entity = json!({ "@id": "./", "@type": "Dataset", "name": "Run 7", "keywords": "pcr, gel",
        "license": { "@id": "CC-BY-4.0" }, "identifier": { "doi": "10.1/x" }, "publisher": "Lab" });
    fake.dataset("D1", entity);
    fake
}

#[test]
fn fields_and_save() {
    let fake = seeded();
    let mut dataset = get("D1").unwrap();
    assert_eq!(
        (dataset.name.as_str(), dataset.revision.as_str()),
        ("Run 7", "1")
    );
    assert_eq!(dataset.keywords, ["pcr", "gel"]);
    assert_eq!(dataset.license.as_deref(), Some("CC-BY-4.0"));
    assert_eq!(dataset.identifiers["doi"], "10.1/x");
    assert_eq!(dataset.get("publisher"), Some(json!("Lab")));
    assert_eq!(
        dataset.save().unwrap(),
        Vec::<String>::new(),
        "nothing changed, no call"
    );
    dataset.identifiers.insert("catalog".into(), "c-1".into());
    dataset.remove("publisher");
    dataset.description = "gels".into();
    let mut changed = dataset.save().unwrap();
    changed.sort();
    assert_eq!(changed, ["description", "identifiers", "publisher"]);
    let patch = r#"{"description":"gels","identifier":{"catalog":"c-1"},"publisher":null}"#;
    assert_eq!(fake.calls().last().unwrap(), &format!("patch D1 {patch} 1"));
    assert_eq!(dataset.revision, "2");
    // A change made meanwhile: the stale copy conflicts.
    let mut stale = get("D1").unwrap();
    dataset.name = "Run 8".into();
    dataset.save().unwrap();
    stale.name = "Run 9".into();
    assert!(matches!(stale.save(), Err(Error::Conflict(_))));
    stale.reload().unwrap();
    assert_eq!(stale.name, "Run 8");
}

#[test]
fn get_matches_entity() {
    let _fake = seeded();
    let mut dataset = get("D1").unwrap();
    dataset.set("homepage", "https://example.org");
    let names = [
        "name",
        "description",
        "keywords",
        "license",
        "identifier",
        "publisher",
        "homepage",
        "absent",
    ];
    for name in names {
        assert_eq!(
            dataset.get(name),
            dataset.entity().get(name).cloned(),
            "{name}"
        );
    }
    assert_eq!(
        dataset.get("description"),
        None,
        "an empty field reads as absent"
    );
    assert_eq!(dataset.get("license"), Some(json!("CC-BY-4.0")));
}

#[test]
fn merge_cases() {
    // The host's own merge patch is tested against the same cases.
    let cases: Vec<(Value, Value, Value)> =
        serde_json::from_str(include_str!("../merge_cases.json")).unwrap();
    for (target, patch, merged) in cases {
        let mut result = target.clone();
        aruna_plugin_contract::calls::merge_into(&mut result, patch.clone());
        assert_eq!(result, merged, "{target} {patch}");
        if let (Value::Object(old), Value::Object(new)) = (&target, &merged) {
            let mut again = target.clone();
            aruna_plugin_contract::calls::merge_into(
                &mut again,
                Value::Object(merge_patch(old, new)),
            );
            assert_eq!(
                &again, &merged,
                "a save's patch turns {target} into {merged}"
            );
        }
    }
}

#[test]
fn removes_nested() {
    let fake = seeded();
    let mut dataset = get("D1").unwrap();
    dataset.identifiers.insert("catalog".into(), "c1".into());
    dataset.save().unwrap();
    dataset.identifiers.remove("doi");
    assert_eq!(dataset.save().unwrap(), ["identifiers"]);
    let patch = r#"{"identifier":{"doi":null}}"#;
    assert_eq!(fake.calls().last().unwrap(), &format!("patch D1 {patch} 2"));
    let stored = get("D1").unwrap().identifiers;
    assert_eq!(stored, BTreeMap::from([("catalog".into(), json!("c1"))]));
}

#[test]
fn clears_fields() {
    let fake = seeded();
    let mut dataset = get("D1").unwrap();
    dataset.keywords.clear();
    dataset.license = None;
    assert_eq!(dataset.save().unwrap(), ["keywords", "license"]);
    let patch = r#"{"keywords":null,"license":null}"#;
    assert_eq!(fake.calls().last().unwrap(), &format!("patch D1 {patch} 1"));
    assert!(get("D1").unwrap().keywords.is_empty());
}

#[test]
fn file_entities() {
    let fake = seeded();
    let mut dataset = get("D1").unwrap();
    let object = objects::get("raw/reads.fq").unwrap();
    dataset.add_file(&object, Some("reads/x")).unwrap();
    dataset.add_file(&object, None).unwrap();
    let files: Vec<Value> = dataset.files().map(Result::unwrap).collect();
    let expected = json!({ "@id": "reads/x", "@type": "File", "name": "reads.fq",
        "contentSize": 4, "contentUrl": "s3://raw/reads.fq" });
    assert_eq!(files[0], expected);
    assert_eq!(files[1]["@id"], "s3://raw/reads.fq");
    dataset.remove_file("reads/x").unwrap();
    assert_eq!(dataset.revision, "4");
    assert_eq!(dataset.files().count(), 1);
    assert_eq!(
        dataset.ro_crate().unwrap()["hasPart"],
        json!([{ "@id": "s3://raw/reads.fq" }])
    );
    assert!(fake.calls().iter().any(|call| call == "get D1 true"));
}

#[test]
fn list_and_create() {
    let fake = seeded();
    for n in 2..5 {
        fake.dataset(&format!("D{n}"), json!({ "name": format!("Run {n}") }));
    }
    let names: Vec<String> = list().map(|dataset| dataset.unwrap().name).collect();
    assert_eq!(names, ["Run 7", "Run 2", "Run 3", "Run 4"]);
    let fields = json!({ "name": "Zenodo 1", "identifiers": { "zenodo": "1" } });
    let created = create("zenodo/1", fields.clone()).unwrap();
    assert_eq!(created.identifiers["zenodo"], "1");
    assert_eq!(create("zenodo/1", fields).unwrap().id, created.id);
    assert!(matches!(
        create("x", json!([1])),
        Err(Error::InvalidCall(_))
    ));
}

#[test]
fn creates_again() {
    let fake = seeded();
    create("runs/8", json!({ "name": "Original" })).unwrap();
    let mut again = create("runs/8", json!({ "name": "Changed" })).unwrap();
    assert_eq!(
        again.name, "Original",
        "a repeat answers the stored dataset"
    );
    again.name = "Changed".into();
    assert_eq!(again.save().unwrap(), ["name"]);
    assert_eq!(
        fake.calls().last().unwrap(),
        r#"patch D-runs/8 {"name":"Changed"} 1"#
    );
}

#[test]
fn dataset_subject() {
    seeded();
    let event = WatchEvent {
        kind: "dataset_created".into(),
        path: "/r/g/x/meta/D1".into(),
        resource: "D1".into(),
        revision: "1".into(),
    };
    let invocation = |trigger| Invocation {
        run: "run-1".into(),
        install: "i".into(),
        group: "g".into(),
        settings: "{}".into(),
        trigger,
    };
    let name = |dataset: Dataset| Ok(dataset.name);
    assert_eq!(
        handle(invocation(Trigger::Event(event)), name),
        Ok(Some(r#""Run 7""#.into()))
    );
    let form = |form: crate::Form| Ok(form.dataset("dataset")?.license);
    let manual = invocation(Trigger::Manual(r#"{"dataset": "D1"}"#.into()));
    assert_eq!(handle(manual, form), Ok(Some(r#""CC-BY-4.0""#.into())));
}
