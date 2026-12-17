//! Parses and returns bucket CORS rules and matches them to add allow headers per request.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::cors::{S3_PREFLIGHT_VARY, append_vary_headers};
use aruna_core::structs::storage::blob::{BucketCorsConfiguration, BucketCorsRule};
use http::header::{self, HeaderName, HeaderValue};
use http::{Method, StatusCode};
use s3s::HttpResponse;
use s3s::dto::{CORSConfiguration, CORSRule, GetBucketCorsOutput};
use s3s::{S3Error, s3_error};

const WILDCARD: &str = "*";
const VALID_CORS_METHODS: &[&str] = &["GET", "PUT", "HEAD", "POST", "DELETE"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MatchedCorsRule {
    pub allow_origin: String,
    pub allow_methods: Vec<String>,
    pub allow_headers: Vec<String>,
    pub expose_headers: Vec<String>,
    pub max_age_seconds: Option<i32>,
}

pub(crate) fn parse_bucket_cors(
    input: CORSConfiguration,
) -> Result<BucketCorsConfiguration, S3Error> {
    if input.cors_rules.is_empty() {
        return Err(s3_error!(
            MalformedXML,
            "CORS configuration must contain at least one rule"
        ));
    }

    let rules = input
        .cors_rules
        .into_iter()
        .map(parse_cors_rule)
        .collect::<Result<Vec<_>, _>>()?;

    Ok(BucketCorsConfiguration { rules })
}

pub(crate) fn map_bucket_cors(config: BucketCorsConfiguration) -> GetBucketCorsOutput {
    let cors_rules = config.rules.into_iter().map(map_cors_rule).collect();

    GetBucketCorsOutput {
        cors_rules: Some(cors_rules),
    }
}

pub(crate) fn match_preflight_rule(
    config: &BucketCorsConfiguration,
    origin: &str,
    requested_method: &str,
    requested_headers: &[String],
) -> Option<MatchedCorsRule> {
    config.rules.iter().find_map(|rule| {
        if !origin_matches(rule, origin)
            || !method_matches(rule, requested_method)
            || !headers_match(rule, requested_headers)
        {
            return None;
        }

        Some(MatchedCorsRule {
            allow_origin: matched_origin(rule, origin),
            allow_methods: rule.allowed_methods.clone(),
            allow_headers: matched_allowed_headers(rule, requested_headers),
            expose_headers: rule.expose_headers.clone(),
            max_age_seconds: rule.max_age_seconds,
        })
    })
}

pub(crate) fn match_actual_rule(
    config: &BucketCorsConfiguration,
    origin: &str,
    method: &Method,
) -> Option<MatchedCorsRule> {
    let method = method.as_str();

    config.rules.iter().find_map(|rule| {
        if !origin_matches(rule, origin) || !method_matches(rule, method) {
            return None;
        }

        Some(MatchedCorsRule {
            allow_origin: matched_origin(rule, origin),
            allow_methods: rule.allowed_methods.clone(),
            allow_headers: rule.allowed_headers.clone(),
            expose_headers: rule.expose_headers.clone(),
            max_age_seconds: rule.max_age_seconds,
        })
    })
}

pub(crate) fn parse_requested_headers(raw_headers: &str) -> Vec<String> {
    raw_headers
        .split(',')
        .map(str::trim)
        .filter(|header| !header.is_empty())
        .map(str::to_ascii_lowercase)
        .collect()
}

fn parse_cors_rule(rule: CORSRule) -> Result<BucketCorsRule, S3Error> {
    if rule.allowed_methods.is_empty() || rule.allowed_origins.is_empty() {
        return Err(s3_error!(
            MalformedXML,
            "Each CORS rule must contain allowed methods and origins"
        ));
    }
    if rule
        .max_age_seconds
        .is_some_and(|max_age_seconds| max_age_seconds < 0)
    {
        return Err(s3_error!(
            MalformedXML,
            "CORS max age seconds must not be negative"
        ));
    }

    let allowed_methods = rule
        .allowed_methods
        .into_iter()
        .map(normalize_method)
        .collect::<Result<Vec<_>, _>>()?;
    let allowed_origins = rule
        .allowed_origins
        .into_iter()
        .map(|origin| normalize_non_empty(origin, "CORS allowed origin"))
        .collect::<Result<Vec<_>, _>>()?;

    Ok(BucketCorsRule {
        id: rule.id,
        allowed_origins,
        allowed_methods,
        allowed_headers: normalize_optional_values(rule.allowed_headers, "CORS allowed header")?,
        expose_headers: normalize_optional_values(rule.expose_headers, "CORS expose header")?,
        max_age_seconds: rule.max_age_seconds,
    })
}

fn map_cors_rule(rule: BucketCorsRule) -> CORSRule {
    CORSRule {
        allowed_headers: (!rule.allowed_headers.is_empty())
            .then_some(rule.allowed_headers.into_iter().collect()),
        allowed_methods: rule.allowed_methods.into_iter().collect(),
        allowed_origins: rule.allowed_origins.into_iter().collect(),
        expose_headers: (!rule.expose_headers.is_empty())
            .then_some(rule.expose_headers.into_iter().collect()),
        id: rule.id,
        max_age_seconds: rule.max_age_seconds,
    }
}

fn normalize_method(method: String) -> Result<String, S3Error> {
    let method = normalize_non_empty(method, "CORS allowed method")?.to_ascii_uppercase();
    if VALID_CORS_METHODS.contains(&method.as_str()) {
        Ok(method)
    } else {
        Err(s3_error!(MalformedXML, "Invalid CORS method `{method}`"))
    }
}

fn normalize_optional_values(
    values: Option<Vec<String>>,
    field_name: &'static str,
) -> Result<Vec<String>, S3Error> {
    values
        .unwrap_or_default()
        .into_iter()
        .map(|value| normalize_non_empty(value, field_name))
        .collect()
}

fn normalize_non_empty(value: String, field_name: &'static str) -> Result<String, S3Error> {
    let value = value.trim().to_string();
    if value.is_empty() {
        Err(s3_error!(MalformedXML, "{field_name} must not be empty"))
    } else {
        Ok(value)
    }
}

fn origin_matches(rule: &BucketCorsRule, origin: &str) -> bool {
    rule.allowed_origins
        .iter()
        .any(|allowed| pattern_matches(allowed, origin, false))
}

fn method_matches(rule: &BucketCorsRule, method: &str) -> bool {
    rule.allowed_methods
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(method))
}

fn headers_match(rule: &BucketCorsRule, requested_headers: &[String]) -> bool {
    requested_headers
        .iter()
        .all(|requested| header_allowed(rule, requested))
}

fn header_allowed(rule: &BucketCorsRule, requested_header: &str) -> bool {
    if rule.allowed_headers.is_empty() {
        return false;
    }

    rule.allowed_headers
        .iter()
        .any(|allowed| pattern_matches(allowed, requested_header, true))
}

fn matched_allowed_headers(rule: &BucketCorsRule, requested_headers: &[String]) -> Vec<String> {
    if requested_headers.is_empty() {
        return rule.allowed_headers.clone();
    }

    requested_headers.to_vec()
}

fn matched_origin(rule: &BucketCorsRule, origin: &str) -> String {
    if rule
        .allowed_origins
        .iter()
        .any(|allowed| allowed == WILDCARD)
    {
        WILDCARD.to_string()
    } else {
        origin.to_string()
    }
}

fn pattern_matches(pattern: &str, value: &str, case_insensitive: bool) -> bool {
    if case_insensitive {
        return wildcard_match(&pattern.to_ascii_lowercase(), &value.to_ascii_lowercase());
    }
    wildcard_match(pattern, value)
}

fn wildcard_match(pattern: &str, value: &str) -> bool {
    if pattern == WILDCARD {
        return true;
    }

    match pattern.split_once(WILDCARD) {
        Some((prefix, suffix)) => {
            value.starts_with(prefix)
                && value.ends_with(suffix)
                && value.len() >= prefix.len() + suffix.len()
        }
        None => pattern == value,
    }
}

pub(crate) fn build_preflight_response(matched_rule: MatchedCorsRule) -> HttpResponse {
    let mut response = HttpResponse::new(s3s::Body::empty());
    *response.status_mut() = StatusCode::NO_CONTENT;
    append_cors_allowance(&mut response, &matched_rule);
    if !matched_rule.allow_headers.is_empty() {
        append_header(
            &mut response,
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            &matched_rule.allow_headers.join(", "),
        );
    }
    if let Some(max_age_seconds) = matched_rule.max_age_seconds {
        append_header(
            &mut response,
            header::ACCESS_CONTROL_MAX_AGE,
            &max_age_seconds.to_string(),
        );
    }
    append_vary_headers(response.headers_mut(), S3_PREFLIGHT_VARY);
    response
}

pub(crate) fn forbidden_preflight_response() -> HttpResponse {
    let mut response = HttpResponse::new(s3s::Body::empty());
    *response.status_mut() = StatusCode::FORBIDDEN;
    append_vary_headers(response.headers_mut(), S3_PREFLIGHT_VARY);
    response
}

pub(crate) fn inject_cors_headers(response: &mut HttpResponse, matched_rule: MatchedCorsRule) {
    append_cors_allowance(response, &matched_rule);
    if !matched_rule.expose_headers.is_empty() {
        append_header(
            response,
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            &matched_rule.expose_headers.join(", "),
        );
    }
    append_vary_headers(response.headers_mut(), &[header::ORIGIN]);
}

fn append_cors_allowance(response: &mut HttpResponse, matched_rule: &MatchedCorsRule) {
    append_header(
        response,
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        &matched_rule.allow_origin,
    );
    append_header(
        response,
        header::ACCESS_CONTROL_ALLOW_METHODS,
        &matched_rule.allow_methods.join(", "),
    );
}

fn append_header<T>(response: &mut http::Response<T>, name: HeaderName, value: &str) {
    if let Ok(value) = HeaderValue::from_str(value) {
        response.headers_mut().insert(name, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::header::VARY;

    #[test]
    fn cors_configuration_roundtrips() {
        let dto = CORSConfiguration {
            cors_rules: vec![CORSRule {
                allowed_headers: Some(vec!["content-type".to_string(), "x-amz-meta-*".to_string()]),
                allowed_methods: vec!["GET".to_string(), "PUT".to_string()],
                allowed_origins: vec!["https://example.org".to_string()],
                expose_headers: Some(vec!["etag".to_string()]),
                id: Some("rule-1".to_string()),
                max_age_seconds: Some(60),
            }],
        };

        let core = parse_bucket_cors(dto.clone()).unwrap();
        assert_eq!(core.rules.len(), 1);
        assert_eq!(core.rules[0].allowed_methods, vec!["GET", "PUT"]);
        assert_eq!(core.rules[0].allowed_origins, vec!["https://example.org"]);

        let output = map_bucket_cors(core);
        let roundtrip = CORSConfiguration {
            cors_rules: output.cors_rules.unwrap(),
        };
        assert_eq!(roundtrip, dto);
    }

    #[test]
    fn invalid_cors_rejected() {
        let err = parse_bucket_cors(CORSConfiguration { cors_rules: vec![] }).unwrap_err();
        assert_eq!(err.code(), &s3s::S3ErrorCode::MalformedXML);

        let err = parse_bucket_cors(CORSConfiguration {
            cors_rules: vec![CORSRule {
                allowed_headers: None,
                allowed_methods: vec!["OPTIONS".to_string()],
                allowed_origins: vec!["https://example.org".to_string()],
                expose_headers: None,
                id: None,
                max_age_seconds: None,
            }],
        })
        .unwrap_err();
        assert_eq!(err.code(), &s3s::S3ErrorCode::MalformedXML);
    }

    #[test]
    fn preflight_matches_headers() {
        let config = BucketCorsConfiguration {
            rules: vec![BucketCorsRule {
                id: None,
                allowed_origins: vec!["https://*.example.org".to_string()],
                allowed_methods: vec!["GET".to_string(), "PUT".to_string()],
                allowed_headers: vec!["content-type".to_string(), "x-amz-meta-*".to_string()],
                expose_headers: vec![],
                max_age_seconds: Some(300),
            }],
        };

        let matched = match_preflight_rule(
            &config,
            "https://bucket.example.org",
            "PUT",
            &parse_requested_headers("Content-Type, X-Amz-Meta-Test"),
        )
        .unwrap();

        assert_eq!(matched.allow_origin, "https://bucket.example.org");
        assert_eq!(
            matched.allow_headers,
            vec!["content-type", "x-amz-meta-test"]
        );
        assert_eq!(matched.max_age_seconds, Some(300));
    }

    #[test]
    fn actual_matches_wildcard() {
        let config = BucketCorsConfiguration {
            rules: vec![BucketCorsRule {
                id: None,
                allowed_origins: vec!["*".to_string()],
                allowed_methods: vec!["GET".to_string()],
                allowed_headers: vec![],
                expose_headers: vec!["etag".to_string()],
                max_age_seconds: None,
            }],
        };

        let matched = match_actual_rule(&config, "https://example.org", &Method::GET).unwrap();

        assert_eq!(matched.allow_origin, "*");
        assert_eq!(matched.expose_headers, vec!["etag"]);
    }

    #[test]
    fn preflight_rejects_header() {
        let config = BucketCorsConfiguration {
            rules: vec![BucketCorsRule {
                id: None,
                allowed_origins: vec!["https://example.org".to_string()],
                allowed_methods: vec!["PUT".to_string()],
                allowed_headers: vec!["content-type".to_string()],
                expose_headers: vec![],
                max_age_seconds: None,
            }],
        };

        let matched = match_preflight_rule(
            &config,
            "https://example.org",
            "PUT",
            &parse_requested_headers("x-custom-header"),
        );

        assert!(matched.is_none());
    }

    fn matched_rule() -> MatchedCorsRule {
        MatchedCorsRule {
            allow_origin: "https://example.org".to_string(),
            allow_methods: vec!["GET".to_string(), "PUT".to_string()],
            allow_headers: vec!["content-type".to_string(), "x-test".to_string()],
            expose_headers: vec!["etag".to_string()],
            max_age_seconds: Some(60),
        }
    }

    #[test]
    fn preflight_success_headers() {
        let response = build_preflight_response(matched_rule());

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            response.headers()["access-control-allow-origin"],
            "https://example.org"
        );
        assert_eq!(
            response.headers()["access-control-allow-methods"],
            "GET, PUT"
        );
        assert_eq!(
            response.headers()["access-control-allow-headers"],
            "content-type, x-test"
        );
        assert_eq!(response.headers()["access-control-max-age"], "60");
        assert_eq!(
            response.headers()[VARY],
            "origin, access-control-request-method, access-control-request-headers"
        );
    }

    #[test]
    fn preflight_failure_headers() {
        let response = forbidden_preflight_response();

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert!(
            response
                .headers()
                .get("access-control-allow-origin")
                .is_none()
        );
        assert_eq!(
            response.headers()[VARY],
            "origin, access-control-request-method, access-control-request-headers"
        );
    }

    #[test]
    fn cors_preserves_vary() {
        let mut response = HttpResponse::new(s3s::Body::empty());
        *response.status_mut() = StatusCode::OK;
        response
            .headers_mut()
            .insert(VARY, HeaderValue::from_static("Accept-Encoding"));

        inject_cors_headers(&mut response, matched_rule());

        assert_eq!(
            response.headers()["access-control-allow-origin"],
            "https://example.org"
        );
        assert_eq!(response.headers()["access-control-expose-headers"], "etag");
        assert_eq!(response.headers()[VARY], "Accept-Encoding, origin");
    }

    proptest::proptest! {
        #![proptest_config(crate::tests::seeded(512))]

        // An exact allowed origin matches only itself: another case, a trailing dot, a port,
        // text added at either end or a shorter value never matches.
        #[test]
        fn origins_match_exactly(
            host in "[a-z][a-z0-9-]{0,10}(\\.[a-z]{2,6}){1,2}",
            change in 0u8..6,
            extra in "[a-z0-9.:]{1,6}",
        ) {
            let allowed = format!("https://{host}");
            let candidate = match change {
                0 => allowed.to_ascii_uppercase(),
                1 => format!("{allowed}."),
                2 => format!("{allowed}:8443"),
                3 => format!("{allowed}{extra}"),
                4 => format!("{extra}{allowed}"),
                _ => allowed[..allowed.len() - 1].to_string(),
            };
            proptest::prop_assert!(pattern_matches(&allowed, &allowed, false));
            proptest::prop_assert!(!pattern_matches(&allowed, &candidate, false), "{}", candidate);
        }

        // `https://*.<domain>` admits a subdomain of the domain and nothing else: not the
        // domain itself, another scheme, a missing dot or a longer suffix.
        #[test]
        fn wildcard_subdomains_only(
            domain in "[a-z]{1,8}\\.[a-z]{2,4}",
            label in "[a-z0-9]{1,8}(\\.[a-z0-9]{1,8})?",
            tail in "\\.[a-z]{2,4}[0-9]",
        ) {
            let rule = format!("https://*.{domain}");
            let admitted = format!("https://{label}.{domain}");
            proptest::prop_assert!(pattern_matches(&rule, &admitted, false));
            for refused in [
                format!("https://{domain}"),
                format!("http://{label}.{domain}"),
                format!("https://{label}{domain}"),
                format!("https://{label}.{domain}{tail}"),
            ] {
                proptest::prop_assert!(!pattern_matches(&rule, &refused, false), "{}", refused);
            }
        }

        // An allowed header name matches in any case, but never a longer or shorter name.
        #[test]
        fn header_names_exact(
            name in "x-[a-z]{1,10}(-[a-z]{1,8}){0,2}",
            upper in proptest::prelude::any::<u32>(),
            extra in "[a-z0-9-]{1,4}",
        ) {
            let cased: String = name
                .chars()
                .enumerate()
                .map(|(index, character)| {
                    if upper & (1 << (index % 32)) != 0 {
                        character.to_ascii_uppercase()
                    } else {
                        character
                    }
                })
                .collect();
            proptest::prop_assert!(pattern_matches(&name, &cased, true));
            let longer = format!("{name}{extra}");
            proptest::prop_assert!(!pattern_matches(&name, &longer, true));
            proptest::prop_assert!(!pattern_matches(&name, &name[..name.len() - 1], true));
        }
    }
}
