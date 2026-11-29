//! Pure Git Smart HTTP v1 pkt-line codec: ref parsing, revision resolution, upload-pack request
//! building, and side-band packfile demuxing.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use aruna_core::outbound::GitFetchError;

/// Maximum bytes accepted for the demuxed packfile stream.
pub(crate) const MAX_PACK_BYTES: usize = 32 * 1024 * 1024;
/// Maximum shallow boundary OIDs accepted from one `deepen 1` response.
const MAX_SHALLOW_OIDS: usize = 16;

#[derive(Debug, Default)]
pub(crate) struct AdvertisedRefs {
    pub(crate) refs: BTreeMap<String, String>,
    pub(crate) head_symref: Option<String>,
    pub(crate) capabilities: BTreeSet<String>,
    pub(crate) object_format: Option<String>,
}

enum PktLine<'a> {
    Flush,
    Data(&'a [u8]),
}

fn read_pkt_line(input: &[u8]) -> Result<Option<(PktLine<'_>, &[u8])>, GitFetchError> {
    if input.is_empty() {
        return Ok(None);
    }
    if input.len() < 4 {
        return Err(GitFetchError::Invalid(
            "truncated Git pkt-line header".into(),
        ));
    }
    let header = std::str::from_utf8(&input[..4])
        .map_err(|_| GitFetchError::Invalid("non-ASCII Git pkt-line header".into()))?;
    let length = usize::from_str_radix(header, 16)
        .map_err(|_| GitFetchError::Invalid("invalid Git pkt-line length".into()))?;
    if length == 0 {
        return Ok(Some((PktLine::Flush, &input[4..])));
    }
    if length < 4 || length > input.len() {
        return Err(GitFetchError::Invalid("invalid Git pkt-line frame".into()));
    }
    Ok(Some((PktLine::Data(&input[4..length]), &input[length..])))
}

fn expected_oid_width(object_format: Option<&str>) -> usize {
    match object_format {
        Some("sha256") => 64,
        _ => 40,
    }
}

fn is_any_oid(text: &str) -> bool {
    matches!(text.len(), 40 | 64) && text.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub(crate) fn valid_oid(text: &str, object_format: Option<&str>) -> bool {
    text.len() == expected_oid_width(object_format)
        && text.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub(crate) fn parse_refs(body: &[u8]) -> Result<AdvertisedRefs, GitFetchError> {
    let mut out = AdvertisedRefs::default();
    let mut rest = body;
    let mut first = true;
    while let Some((line, next)) = read_pkt_line(rest)? {
        rest = next;
        let PktLine::Data(raw) = line else {
            continue;
        };
        if first && raw.starts_with(b"# service=git-upload-pack") {
            first = false;
            continue;
        }
        first = false;
        let (head, tail) = match raw.iter().position(|byte| *byte == 0) {
            Some(nul_index) => (&raw[..nul_index], Some(&raw[nul_index + 1..])),
            None => (raw, None),
        };
        if let Some(capabilities_raw) = tail {
            let capabilities_text = String::from_utf8_lossy(capabilities_raw);
            for capability in capabilities_text.split_whitespace() {
                if let Some(target) = capability.strip_prefix("symref=HEAD:") {
                    out.head_symref = Some(target.to_owned());
                }
                if let Some(format) = capability.strip_prefix("object-format=") {
                    if !matches!(format, "sha1" | "sha256") {
                        return Err(GitFetchError::Invalid(format!(
                            "unsupported Git object format `{format}`"
                        )));
                    }
                    out.object_format = Some(format.to_owned());
                }
                let name = capability.split('=').next().unwrap_or(capability);
                out.capabilities.insert(name.to_owned());
            }
        }
        let line_text = std::str::from_utf8(head)
            .map_err(|_| GitFetchError::Invalid("non-UTF-8 ref advertisement".into()))?
            .trim_end_matches(['\r', '\n']);
        let Some((oid, refname)) = line_text.split_once(' ') else {
            continue;
        };
        if valid_oid(oid, out.object_format.as_deref())
            && !refname.is_empty()
            && refname != "capabilities^{}"
        {
            out.refs
                .insert(refname.to_owned(), oid.to_ascii_lowercase());
        }
    }
    if out.refs.is_empty() {
        return Err(GitFetchError::Invalid(
            "Git repository advertises no refs or does not support Smart HTTP".into(),
        ));
    }
    Ok(out)
}

pub(crate) fn resolve_oid(
    advertised: &AdvertisedRefs,
    revision: Option<&str>,
) -> Result<String, GitFetchError> {
    let Some(revision) = revision else {
        if let Some(oid) = advertised.refs.get("HEAD") {
            return Ok(oid.clone());
        }
        if let Some(target) = &advertised.head_symref
            && let Some(oid) = advertised.refs.get(target)
        {
            return Ok(oid.clone());
        }
        for default in ["refs/heads/main", "refs/heads/master"] {
            if let Some(oid) = advertised.refs.get(default) {
                return Ok(oid.clone());
            }
        }
        return Err(GitFetchError::Invalid(
            "Git repository has no default HEAD revision".into(),
        ));
    };
    if is_any_oid(revision) {
        if !valid_oid(revision, advertised.object_format.as_deref()) {
            return Err(GitFetchError::Invalid(format!(
                "Git revision `{revision}` does not match repository object format"
            )));
        }
        let lower = revision.to_ascii_lowercase();
        let advertised_oid = advertised.refs.values().any(|oid| oid == &lower);
        let direct_sha = advertised.capabilities.contains("allow-tip-sha1-in-want")
            || advertised
                .capabilities
                .contains("allow-reachable-sha1-in-want");
        if advertised_oid || direct_sha {
            return Ok(lower);
        }
        return Err(GitFetchError::Invalid(format!(
            "Git revision `{revision}` was not found"
        )));
    }
    if revision.starts_with("refs/") || revision == "HEAD" {
        let peeled_revision = format!("{revision}^{{}}");
        for candidate in [peeled_revision.as_str(), revision] {
            if let Some(oid) = advertised.refs.get(candidate) {
                return Ok(oid.clone());
            }
        }
        return Err(GitFetchError::Invalid(format!(
            "Git revision `{revision}` was not found"
        )));
    }
    let peeled_tag = format!("refs/tags/{revision}^{{}}");
    let tag_ref = format!("refs/tags/{revision}");
    let head_ref = format!("refs/heads/{revision}");
    for candidate in [peeled_tag.as_str(), tag_ref.as_str(), head_ref.as_str()] {
        if let Some(oid) = advertised.refs.get(candidate) {
            return Ok(oid.clone());
        }
    }
    Err(GitFetchError::Invalid(format!(
        "Git revision `{revision}` was not found"
    )))
}

pub(crate) fn encode_pkt(payload: &str) -> Vec<u8> {
    let frame_length = payload.len() + 4;
    let mut out = format!("{frame_length:04x}").into_bytes();
    out.extend_from_slice(payload.as_bytes());
    out
}

pub(crate) fn upload_body(oid: &str, advertised: &AdvertisedRefs) -> (Vec<u8>, bool) {
    let server_capabilities = &advertised.capabilities;
    let mut capabilities = Vec::new();
    let mut sideband = false;
    if let Some(format) = advertised.object_format.as_deref() {
        capabilities.push(format!("object-format={format}"));
    }
    if server_capabilities.contains("side-band-64k") {
        capabilities.push("side-band-64k".to_owned());
        sideband = true;
    } else if server_capabilities.contains("side-band") {
        capabilities.push("side-band".to_owned());
        sideband = true;
    }
    if server_capabilities.contains("ofs-delta") {
        capabilities.push("ofs-delta".to_owned());
    }
    if server_capabilities.contains("no-progress") {
        capabilities.push("no-progress".to_owned());
    }
    let want = match capabilities.is_empty() {
        true => format!("want {oid}\n"),
        false => format!("want {oid} {}\n", capabilities.join(" ")),
    };
    let mut body = encode_pkt(&want);
    if server_capabilities.contains("shallow") {
        body.extend_from_slice(&encode_pkt("deepen 1\n"));
    }
    body.extend_from_slice(b"0000");
    body.extend_from_slice(&encode_pkt("done\n"));
    (body, sideband)
}

pub(crate) struct DemuxedPack {
    pub(crate) pack: Vec<u8>,
    pub(crate) shallows: Vec<String>,
}

pub(crate) fn demux_pack(
    response: &[u8],
    sideband: bool,
    object_format: Option<&str>,
) -> Result<DemuxedPack, GitFetchError> {
    let mut rest = response;
    let mut pack = Vec::new();
    let mut shallows = Vec::new();
    while !rest.is_empty() {
        if !sideband && rest.starts_with(b"PACK") {
            if rest.len() > MAX_PACK_BYTES {
                return Err(GitFetchError::Invalid(format!(
                    "Git packfile exceeds limit of {MAX_PACK_BYTES} bytes"
                )));
            }
            pack.extend_from_slice(rest);
            break;
        }
        let Some((line, next)) = read_pkt_line(rest)? else {
            break;
        };
        rest = next;
        let PktLine::Data(payload) = line else {
            continue;
        };
        if let Some(raw_oid) = payload.strip_prefix(b"shallow ") {
            let oid = std::str::from_utf8(raw_oid)
                .map_err(|_| GitFetchError::Invalid("non-UTF-8 shallow OID".into()))?
                .trim_end_matches(['\r', '\n']);
            if !valid_oid(oid, object_format) || shallows.len() >= MAX_SHALLOW_OIDS {
                return Err(GitFetchError::Invalid(
                    "invalid shallow OID in Git response".into(),
                ));
            }
            shallows.push(oid.to_ascii_lowercase());
            continue;
        }
        if payload == b"NAK\n" || payload.starts_with(b"unshallow ") {
            continue;
        }
        if !sideband {
            continue;
        }
        let Some((&band, data)) = payload.split_first() else {
            continue;
        };
        match band {
            1 => {
                if pack.len() + data.len() > MAX_PACK_BYTES {
                    return Err(GitFetchError::Invalid(format!(
                        "Git packfile exceeds limit of {MAX_PACK_BYTES} bytes"
                    )));
                }
                pack.extend_from_slice(data);
            }
            2 => {}
            3 => {
                let message = String::from_utf8_lossy(data).trim().to_owned();
                return Err(GitFetchError::Invalid(format!(
                    "Git server error: {message}"
                )));
            }
            _ => {
                return Err(GitFetchError::Invalid(
                    "unexpected side-band channel in Git response".into(),
                ));
            }
        }
    }
    if !pack.starts_with(b"PACK") {
        return Err(GitFetchError::Invalid(
            "Git server did not return a valid packfile".into(),
        ));
    }
    Ok(DemuxedPack { pack, shallows })
}
