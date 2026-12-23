//! Searches named RDF subjects in readable, projected source datasets.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::metadata::{MetadataError, MetadataQueryResults};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::GroupId;
use craqle::EncodedTerm;
use oxrdf::{Literal, NamedNode, Term};

#[derive(Clone, Debug, PartialEq)]
pub enum EntityScope {
    Group(GroupId),
    Public,
}

impl EntityScope {
    pub(super) fn allows(&self, record: &MetadataRegistryRecord) -> bool {
        !record.document_path.starts_with("profiles/")
            && match self {
                Self::Group(group) => record.group_id == *group,
                Self::Public => record.public,
            }
    }
}

pub fn entity_query(
    kind: Option<&str>,
    text: &str,
    after: Option<(String, String)>,
    limit: usize,
) -> Result<String, MetadataError> {
    let kind = kind
        .map(NamedNode::new)
        .transpose()
        .map_err(|error| MetadataError::InvalidInput(error.to_string()))?
        .map(|iri| format!("?s a {iri} ."))
        .unwrap_or_default();
    let query = Literal::new_simple_literal(text.trim().to_lowercase());
    let position = after
        .map(|(graph, subject)| {
            let graph = Literal::new_simple_literal(graph);
            let subject = Literal::new_simple_literal(subject);
            format!("FILTER(STR(?g) > {graph} || (STR(?g) = {graph} && STR(?s) > {subject}))")
        })
        .unwrap_or_default();
    Ok(format!(
        r#"SELECT ?g ?s (MIN(STR(?label)) AS ?title) (GROUP_CONCAT(DISTINCT STR(?type); SEPARATOR=" ") AS ?types)
WHERE {{
    GRAPH ?g {{
        {kind}
        ?s a ?type .
        FILTER(isIRI(?type))
        FILTER(isIRI(?s))
        OPTIONAL {{ ?s <http://schema.org/name>|<https://schema.org/name> ?label }}
        FILTER(CONTAINS(LCASE(STR(?s)), {query}) || CONTAINS(LCASE(COALESCE(STR(?label), "")), {query}))
    }}
    FILTER(?s != ?g)
    FILTER NOT EXISTS {{ GRAPH ?g {{ ?g a <https://w3id.org/aruna/terms/EntityRegistry> }} }}
    {position}
}}
GROUP BY ?g ?s ORDER BY STR(?g) STR(?s) LIMIT {limit}"#
    ))
}

#[derive(Debug)]
pub struct EntitySummary {
    pub graph: String,
    pub subject: String,
    pub title: Option<String>,
    pub types: Vec<String>,
}

pub fn entity_rows(results: MetadataQueryResults) -> Result<Vec<EntitySummary>, MetadataError> {
    let MetadataQueryResults::Solutions(rows) = results else {
        return Err(MetadataError::Backend(
            "expected entity search solutions".into(),
        ));
    };
    let iri = |row: &BTreeMap<String, String>, key: &str| match row
        .get(key)
        .and_then(|raw| EncodedTerm(raw.clone()).to_term())
    {
        Some(Term::NamedNode(iri)) => Ok(iri.into_string()),
        _ => Err(MetadataError::Backend(
            "expected an entity search IRI".into(),
        )),
    };
    rows.into_iter()
        .map(|row| {
            let literal = |key: &str| match row
                .get(key)
                .and_then(|raw| EncodedTerm(raw.clone()).to_term())
            {
                Some(Term::Literal(value)) => Some(value.value().to_owned()),
                _ => None,
            };
            Ok(EntitySummary {
                graph: iri(&row, "g")?,
                subject: iri(&row, "s")?,
                title: literal("title"),
                types: literal("types")
                    .unwrap_or_default()
                    .split_ascii_whitespace()
                    .map(str::to_owned)
                    .collect(),
            })
        })
        .collect()
}
