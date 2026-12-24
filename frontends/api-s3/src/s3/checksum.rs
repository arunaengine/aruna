//! Parses and verifies S3 checksum headers and puts computed digests on the responses.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::checksum::Hasher;
use aruna_core::structs::checksum::{ChecksumAlgorithm, ExpectedChecksum};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use futures_util::Stream;
use http::HeaderMap;
use s3s::dto::{
    ChecksumMode, ChecksumType, CompleteMultipartUploadOutput, CopyObjectResult, CopyPartResult,
    GetObjectOutput, HeadObjectOutput, PutObjectOutput, StreamingBlob, UploadPartOutput,
};
use s3s::{S3Error, S3Result, TrailingHeaders, s3_error};
use std::collections::HashMap;
use std::pin::Pin;
use std::task::Poll;

const CONTENT_MD5: &str = "content-md5";
const CHECKSUM_ALGORITHM: &str = "x-amz-checksum-algorithm";
const SDK_CHECKSUM_ALGORITHM: &str = "x-amz-sdk-checksum-algorithm";
const CHECKSUM_CRC32: &str = "x-amz-checksum-crc32";
const CHECKSUM_CRC32C: &str = "x-amz-checksum-crc32c";
const CHECKSUM_CRC64NVME: &str = "x-amz-checksum-crc64nvme";
const CHECKSUM_SHA1: &str = "x-amz-checksum-sha1";
const CHECKSUM_SHA256: &str = "x-amz-checksum-sha256";
const CHECKSUM_MODE: &str = "x-amz-checksum-mode";
const CHECKSUM_TYPE: &str = "x-amz-checksum-type";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UploadChecksumRequest {
    pub expected: Vec<ExpectedChecksum>,
    pub response_algorithm: Option<ChecksumAlgorithm>,
    pub checksum_type: ChecksumType,
    pub checksum_type_declared: bool,
    pub composite_part_count: Option<usize>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct EncodedChecksums {
    pub checksum_crc32: Option<String>,
    pub checksum_crc32c: Option<String>,
    pub checksum_crc64nvme: Option<String>,
    pub checksum_sha1: Option<String>,
    pub checksum_sha256: Option<String>,
    pub checksum_type: Option<ChecksumType>,
}

pub trait ApplyChecksums {
    fn apply_checksums(&mut self, checksums: EncodedChecksums);
}

/// Implements [`ApplyChecksums`] for outputs with the five digest fields, and the checksum type
/// for those listed after `;`.
macro_rules! apply_checksums {
    ($($plain:ty),*; $($typed:ty),*) => {
        $(impl ApplyChecksums for $plain {
            fn apply_checksums(&mut self, checksums: EncodedChecksums) {
                self.checksum_crc32 = checksums.checksum_crc32;
                self.checksum_crc32c = checksums.checksum_crc32c;
                self.checksum_crc64nvme = checksums.checksum_crc64nvme;
                self.checksum_sha1 = checksums.checksum_sha1;
                self.checksum_sha256 = checksums.checksum_sha256;
            }
        })*
        $(impl ApplyChecksums for $typed {
            fn apply_checksums(&mut self, checksums: EncodedChecksums) {
                self.checksum_crc32 = checksums.checksum_crc32;
                self.checksum_crc32c = checksums.checksum_crc32c;
                self.checksum_crc64nvme = checksums.checksum_crc64nvme;
                self.checksum_sha1 = checksums.checksum_sha1;
                self.checksum_sha256 = checksums.checksum_sha256;
                self.checksum_type = checksums.checksum_type;
            }
        })*
    };
}

apply_checksums!(
    UploadPartOutput, CopyPartResult;
    PutObjectOutput, HeadObjectOutput, GetObjectOutput, CompleteMultipartUploadOutput,
    CopyObjectResult
);

pub enum ChecksumSelection {
    Requested(Option<ChecksumAlgorithm>),
    AllStored,
}

pub fn parse_upload_checksum(
    headers: &HeaderMap,
    trailer: Option<ChecksumAlgorithm>,
) -> S3Result<UploadChecksumRequest> {
    parse_checksum_request(headers, true, trailer)
}

pub fn parse_completion_checksum(headers: &HeaderMap) -> S3Result<UploadChecksumRequest> {
    parse_checksum_request(headers, false, None)
}

fn parse_checksum_request(
    headers: &HeaderMap,
    include_content_md5: bool,
    trailer: Option<ChecksumAlgorithm>,
) -> S3Result<UploadChecksumRequest> {
    let (checksum_type, checksum_type_declared) =
        parse_checksum_type(headers, !include_content_md5)?;
    let composite = checksum_type.as_str() == ChecksumType::COMPOSITE;
    let (expected, composite_part_count) =
        parse_expected_checksums(headers, composite, include_content_md5)?;
    let declared = parse_declared_algorithm(headers)?;
    if declared.is_some() && expected.is_empty() && trailer.is_none() {
        return Err(s3_error!(
            InvalidRequest,
            "A declared checksum algorithm requires a matching checksum header or trailer"
        ));
    }

    if let Some(algorithm) = declared
        && !expected
            .iter()
            .any(|checksum| checksum.algorithm == algorithm)
        && trailer != Some(algorithm)
    {
        return Err(s3_error!(
            BadDigest,
            "Declared checksum algorithm does not match provided checksum header"
        ));
    }

    Ok(UploadChecksumRequest {
        response_algorithm: declared
            .or(trailer)
            .or_else(|| expected.first().map(|checksum| checksum.algorithm)),
        expected,
        checksum_type,
        checksum_type_declared,
        composite_part_count,
    })
}

pub fn validate_trailing_checksum(
    algorithm: Option<ChecksumAlgorithm>,
    checksum_type: &ChecksumType,
    trailing_headers: Option<&TrailingHeaders>,
    hashes: &HashMap<String, Vec<u8>>,
) -> S3Result<()> {
    let Some(algorithm) = algorithm else {
        return Ok(());
    };
    let trailers = trailing_headers
        .and_then(|headers| headers.read(Clone::clone))
        .ok_or_else(|| s3_error!(InvalidRequest, "Missing checksum trailer"))?;
    validate_trailer_headers(
        algorithm,
        checksum_type.as_str() == ChecksumType::COMPOSITE,
        &trailers,
        hashes,
    )
}

pub(crate) fn validate_trailer_headers(
    algorithm: ChecksumAlgorithm,
    composite: bool,
    trailers: &HeaderMap,
    hashes: &HashMap<String, Vec<u8>>,
) -> S3Result<()> {
    let (expected, _) = parse_expected_checksums(trailers, composite, false)?;
    let expected = expected
        .iter()
        .find(|checksum| checksum.algorithm == algorithm)
        .ok_or_else(|| s3_error!(InvalidRequest, "Missing declared checksum trailer"))?;
    if hashes.get(algorithm.hash_key()) != Some(&expected.digest) {
        return Err(checksum_mismatch_error());
    }
    Ok(())
}

pub fn verify_trailer_stream<F>(
    mut body: StreamingBlob,
    algorithm: ChecksumAlgorithm,
    composite: bool,
    trailing_headers: F,
) -> StreamingBlob
where
    F: Fn() -> Option<HeaderMap> + Send + Sync + 'static,
{
    let mut hasher = Hasher::new();
    let mut complete = false;
    StreamingBlob::wrap::<_, std::io::Error>(futures_util::stream::poll_fn(move |context| {
        if complete {
            return Poll::Ready(None);
        }
        match Pin::new(&mut body).poll_next(context) {
            Poll::Ready(Some(Ok(bytes))) => {
                hasher.update(&bytes);
                Poll::Ready(Some(Ok(bytes)))
            }
            Poll::Ready(Some(Err(error))) => {
                complete = true;
                Poll::Ready(Some(Err(std::io::Error::other(error))))
            }
            Poll::Ready(None) => {
                complete = true;
                let hashes = hasher.to_map();
                let result = trailing_headers()
                    .as_ref()
                    .map(|headers| validate_trailer_headers(algorithm, composite, headers, &hashes))
                    .unwrap_or_else(|| Err(s3_error!(InvalidRequest, "Missing checksum trailer")));
                match result {
                    Ok(()) => Poll::Ready(None),
                    Err(error) => Poll::Ready(Some(Err(std::io::Error::other(error)))),
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }))
}

pub fn validate_part_count(
    request: &UploadChecksumRequest,
    actual_part_count: usize,
) -> S3Result<()> {
    match request.composite_part_count {
        Some(count) if count != actual_part_count => Err(checksum_mismatch_error()),
        _ => Ok(()),
    }
}

pub fn validate_delete_checksum(headers: &HeaderMap, body: &[u8]) -> S3Result<()> {
    let request = parse_upload_checksum(headers, None)?;
    if request.expected.is_empty() {
        return Err(s3_error!(
            MissingSecurityHeader,
            "Missing required Content-MD5 or checksum header"
        ));
    }

    let hashes = Hasher::new_with_bytes(body).finalize();
    for expected in request.expected {
        let actual: &[u8] = match expected.algorithm {
            ChecksumAlgorithm::Md5 => &hashes.md5,
            ChecksumAlgorithm::Sha1 => &hashes.sha1,
            ChecksumAlgorithm::Sha256 => &hashes.sha256,
            ChecksumAlgorithm::Crc32 => &hashes.crc32,
            ChecksumAlgorithm::Crc32c => &hashes.crc32c,
            ChecksumAlgorithm::Crc64Nvme => &hashes.crc64nvme,
        };
        if expected.digest != actual {
            return Err(checksum_mismatch_error());
        }
    }

    Ok(())
}

pub fn checksum_mode_enabled(headers: &HeaderMap) -> bool {
    headers
        .get(CHECKSUM_MODE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case(ChecksumMode::ENABLED))
}

pub fn encode_checksums(
    hashes: &HashMap<String, Vec<u8>>,
    selection: ChecksumSelection,
    checksum_type: ChecksumType,
    part_count: Option<usize>,
) -> EncodedChecksums {
    let composite = checksum_type.as_str() == ChecksumType::COMPOSITE;
    let mut encoded = EncodedChecksums {
        checksum_type: Some(checksum_type),
        ..Default::default()
    };

    match selection {
        ChecksumSelection::Requested(Some(algorithm)) => {
            set_algorithm(&mut encoded, hashes, algorithm);
        }
        ChecksumSelection::Requested(None) => {
            encoded.checksum_type = None;
        }
        ChecksumSelection::AllStored => {
            for algorithm in [
                ChecksumAlgorithm::Crc32,
                ChecksumAlgorithm::Crc32c,
                ChecksumAlgorithm::Crc64Nvme,
                ChecksumAlgorithm::Sha1,
                ChecksumAlgorithm::Sha256,
            ] {
                set_algorithm(&mut encoded, hashes, algorithm);
            }
        }
    }

    // AWS returns composite checksums as "<base64>-<partCount>".
    if composite && let Some(part_count) = part_count {
        let suffix = format!("-{part_count}");
        for value in [
            &mut encoded.checksum_crc32,
            &mut encoded.checksum_crc32c,
            &mut encoded.checksum_crc64nvme,
            &mut encoded.checksum_sha1,
            &mut encoded.checksum_sha256,
        ]
        .into_iter()
        .filter_map(|value| value.as_mut())
        {
            value.push_str(&suffix);
        }
    }

    encoded
}

fn parse_expected_checksums(
    headers: &HeaderMap,
    composite: bool,
    include_content_md5: bool,
) -> S3Result<(Vec<ExpectedChecksum>, Option<usize>)> {
    let mut expected = Vec::new();
    let mut part_count = None;

    for (name, algorithm) in [
        (CONTENT_MD5, ChecksumAlgorithm::Md5),
        (CHECKSUM_CRC32, ChecksumAlgorithm::Crc32),
        (CHECKSUM_CRC32C, ChecksumAlgorithm::Crc32c),
        (CHECKSUM_CRC64NVME, ChecksumAlgorithm::Crc64Nvme),
        (CHECKSUM_SHA1, ChecksumAlgorithm::Sha1),
        (CHECKSUM_SHA256, ChecksumAlgorithm::Sha256),
    ] {
        if algorithm == ChecksumAlgorithm::Md5 && !include_content_md5 {
            continue;
        }
        if let Some(value) = header_str(headers, name)? {
            let (value, parsed_count) = if composite && algorithm != ChecksumAlgorithm::Md5 {
                split_part_count(algorithm, value)?
            } else {
                (value, None)
            };
            if let (Some(existing), Some(parsed)) = (part_count, parsed_count)
                && existing != parsed
            {
                return Err(checksum_mismatch_error());
            }
            part_count = parsed_count.or(part_count);
            expected.push(ExpectedChecksum {
                algorithm,
                digest: decode_digest(algorithm, value)?,
            });
        }
    }

    Ok((expected, part_count))
}

// AWS clients send composite checksums as "<base64>-<partCount>"; '-' is not in
// the base64 alphabet, so it can only introduce the part-count suffix.
fn split_part_count(algorithm: ChecksumAlgorithm, value: &str) -> S3Result<(&str, Option<usize>)> {
    let Some((digest, count)) = value.rsplit_once('-') else {
        return Ok((value, None));
    };
    if count.is_empty() || !count.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(s3_error!(
            InvalidDigest,
            "The {} checksum you specified is not valid.",
            algorithm.hash_key()
        ));
    }
    let count = count.parse::<usize>().map_err(|_| {
        s3_error!(
            InvalidDigest,
            "The {} checksum you specified is not valid.",
            algorithm.hash_key()
        )
    })?;
    Ok((digest, Some(count)))
}

fn parse_declared_algorithm(headers: &HeaderMap) -> S3Result<Option<ChecksumAlgorithm>> {
    let sdk_algorithm = header_str(headers, SDK_CHECKSUM_ALGORITHM)?;
    let algorithm = header_str(headers, CHECKSUM_ALGORITHM)?;

    let Some(value) = sdk_algorithm.or(algorithm) else {
        return Ok(None);
    };

    let parsed = match value {
        "CRC32" => ChecksumAlgorithm::Crc32,
        "CRC32C" => ChecksumAlgorithm::Crc32c,
        "CRC64NVME" => ChecksumAlgorithm::Crc64Nvme,
        "SHA1" => ChecksumAlgorithm::Sha1,
        "SHA256" => ChecksumAlgorithm::Sha256,
        _ => return Err(s3_error!(InvalidRequest, "Unsupported checksum algorithm")),
    };

    Ok(Some(parsed))
}

/// The checksum type a request names. Only a composite SHA checksum of a completion carries a
/// number of parts, so there the number names the type.
fn parse_checksum_type(headers: &HeaderMap, completion: bool) -> S3Result<(ChecksumType, bool)> {
    let Some(value) = header_str(headers, CHECKSUM_TYPE)? else {
        let counted = |name| {
            header_str(headers, name).map(|value| value.is_some_and(|value| value.contains('-')))
        };
        if completion && (counted(CHECKSUM_SHA1)? || counted(CHECKSUM_SHA256)?) {
            return Ok((ChecksumType::from_static(ChecksumType::COMPOSITE), true));
        }
        return Ok((ChecksumType::from_static(ChecksumType::FULL_OBJECT), false));
    };

    match value {
        ChecksumType::FULL_OBJECT => {
            Ok((ChecksumType::from_static(ChecksumType::FULL_OBJECT), true))
        }
        ChecksumType::COMPOSITE => Ok((ChecksumType::from_static(ChecksumType::COMPOSITE), true)),
        _ => Err(s3_error!(InvalidRequest, "Unsupported checksum type")),
    }
}

fn decode_digest(algorithm: ChecksumAlgorithm, value: &str) -> S3Result<Vec<u8>> {
    let decoded = STANDARD.decode(value).map_err(|_| {
        s3_error!(
            InvalidRequest,
            "The {} checksum you specified is not valid base64 encoded",
            algorithm.hash_key()
        )
    })?;

    if decoded.len() != algorithm.digest_len() {
        return Err(s3_error!(
            InvalidDigest,
            "The {} checksum you specified is not valid.",
            algorithm.hash_key()
        ));
    }

    Ok(decoded)
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> S3Result<Option<&'a str>> {
    // `get` reads only the first value, so a repeated header would leave the others unchecked.
    if headers.get_all(name).iter().nth(1).is_some() {
        return Err(s3_error!(
            InvalidRequest,
            "Repeated checksum header: {name}"
        ));
    }
    headers
        .get(name)
        .map(|value| {
            value
                .to_str()
                .map_err(|_| s3_error!(InvalidRequest, "Invalid checksum header"))
        })
        .transpose()
}

fn set_algorithm(
    output: &mut EncodedChecksums,
    hashes: &HashMap<String, Vec<u8>>,
    algorithm: ChecksumAlgorithm,
) {
    let Some(encoded) = hashes
        .get(algorithm.hash_key())
        .map(|value| STANDARD.encode(value))
    else {
        return;
    };

    match algorithm {
        ChecksumAlgorithm::Crc32 => output.checksum_crc32 = Some(encoded),
        ChecksumAlgorithm::Crc32c => output.checksum_crc32c = Some(encoded),
        ChecksumAlgorithm::Crc64Nvme => output.checksum_crc64nvme = Some(encoded),
        ChecksumAlgorithm::Sha1 => output.checksum_sha1 = Some(encoded),
        ChecksumAlgorithm::Sha256 => output.checksum_sha256 = Some(encoded),
        ChecksumAlgorithm::Md5 => {}
    }
}

pub fn checksum_mismatch_error() -> S3Error {
    s3_error!(
        BadDigest,
        "The checksum you specified did not match what we received."
    )
}

#[cfg(test)]
mod tests {
    use super::{
        ApplyChecksums, CHECKSUM_ALGORITHM, CHECKSUM_CRC32, CHECKSUM_CRC32C, CHECKSUM_CRC64NVME,
        CHECKSUM_MODE, CHECKSUM_SHA1, CHECKSUM_SHA256, CHECKSUM_TYPE, CONTENT_MD5,
        ChecksumSelection, SDK_CHECKSUM_ALGORITHM, checksum_mode_enabled, decode_digest,
        encode_checksums, parse_completion_checksum, parse_declared_algorithm,
        parse_upload_checksum, split_part_count, validate_delete_checksum, validate_part_count,
        validate_trailer_headers, verify_trailer_stream,
    };
    use aruna_core::structs::checksum::Hasher;
    use aruna_core::structs::checksum::{ChecksumAlgorithm, HASH_CRC32};
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use futures_util::{StreamExt, stream};
    use http::HeaderMap;
    use hyper::body::Bytes;
    use s3s::dto::{ChecksumType, PutObjectOutput, StreamingBlob};
    use std::collections::HashMap;

    #[test]
    fn parses_upload_checksums() {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_MD5, "XrY7u+Ae7tCTyyK7j1rNww==".parse().unwrap());
        headers.insert(CHECKSUM_CRC32, "y/Q5Jg==".parse().unwrap());
        headers.insert(SDK_CHECKSUM_ALGORITHM, "CRC32".parse().unwrap());

        let request = parse_upload_checksum(&headers, None).unwrap();

        assert_eq!(request.expected.len(), 2);
        assert_eq!(request.response_algorithm, Some(ChecksumAlgorithm::Crc32));
        assert_eq!(request.checksum_type.as_str(), ChecksumType::FULL_OBJECT);
        assert!(!request.checksum_type_declared);
    }

    #[test]
    fn validates_delete_checksum() {
        let body = b"<Delete><Object><Key>key</Key></Object></Delete>";
        let mut headers = HeaderMap::new();
        headers.insert(
            CHECKSUM_CRC32,
            STANDARD
                .encode(Hasher::new_with_bytes(body).finalize().crc32)
                .parse()
                .unwrap(),
        );

        validate_delete_checksum(&headers, body).unwrap();

        headers.insert(CHECKSUM_CRC32, "AAAAAA==".parse().unwrap());
        assert_eq!(
            validate_delete_checksum(&headers, body)
                .unwrap_err()
                .code()
                .as_str(),
            "BadDigest"
        );
        assert_eq!(
            validate_delete_checksum(&HeaderMap::new(), body)
                .unwrap_err()
                .code()
                .as_str(),
            "MissingSecurityHeader"
        );
    }

    #[test]
    fn checksum_type_defaults() {
        let request = parse_upload_checksum(&HeaderMap::new(), None).unwrap();

        assert_eq!(request.checksum_type.as_str(), ChecksumType::FULL_OBJECT);
        assert!(!request.checksum_type_declared);
    }

    #[test]
    fn parses_checksum_type() {
        let mut headers = HeaderMap::new();
        headers.insert(CHECKSUM_TYPE, "COMPOSITE".parse().unwrap());

        let request = parse_upload_checksum(&headers, None).unwrap();

        assert_eq!(request.checksum_type.as_str(), ChecksumType::COMPOSITE);
        assert!(request.checksum_type_declared);
    }

    #[test]
    fn content_md5_excluded() {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_MD5, "XrY7u+Ae7tCTyyK7j1rNww==".parse().unwrap());

        let request = parse_completion_checksum(&headers).unwrap();

        assert!(request.expected.is_empty());
        assert_eq!(request.response_algorithm, None);
        assert_eq!(request.checksum_type.as_str(), ChecksumType::FULL_OBJECT);
    }

    #[test]
    fn missing_inline_rejected() {
        let mut headers = HeaderMap::new();
        headers.insert(SDK_CHECKSUM_ALGORITHM, "CRC32".parse().unwrap());

        let err = parse_upload_checksum(&headers, None).unwrap_err();

        assert_eq!(err.code().as_str(), "InvalidRequest");
    }

    #[test]
    fn validates_checksum_trailer() {
        let mut headers = HeaderMap::new();
        headers.insert(SDK_CHECKSUM_ALGORITHM, "CRC32".parse().unwrap());
        let request = parse_upload_checksum(&headers, Some(ChecksumAlgorithm::Crc32)).unwrap();
        assert!(request.expected.is_empty());
        assert_eq!(request.response_algorithm, Some(ChecksumAlgorithm::Crc32));

        let mut trailers = HeaderMap::new();
        trailers.insert(CHECKSUM_CRC32, "y/Q5Jg==".parse().unwrap());
        let hashes = HashMap::from([(HASH_CRC32.to_string(), vec![0xcb, 0xf4, 0x39, 0x26])]);
        validate_trailer_headers(ChecksumAlgorithm::Crc32, false, &trailers, &hashes).unwrap();

        trailers.insert(CHECKSUM_CRC32, "AAAAAA==".parse().unwrap());
        assert_eq!(
            validate_trailer_headers(ChecksumAlgorithm::Crc32, false, &trailers, &hashes)
                .unwrap_err()
                .code()
                .as_str(),
            "BadDigest"
        );
    }

    #[tokio::test]
    async fn trailer_rejects_early() {
        let body = StreamingBlob::wrap(stream::iter([Ok::<_, std::io::Error>(
            Bytes::from_static(b"123456789"),
        )]));
        let mut trailers = HeaderMap::new();
        trailers.insert(CHECKSUM_CRC32, "AAAAAA==".parse().unwrap());
        let mut body = verify_trailer_stream(body, ChecksumAlgorithm::Crc32, false, move || {
            Some(trailers.clone())
        });

        assert_eq!(
            body.next().await.unwrap().unwrap(),
            Bytes::from_static(b"123456789")
        );
        assert!(body.next().await.unwrap().is_err());
        assert!(body.next().await.is_none());
    }

    #[test]
    fn rejects_malformed_md5() {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_MD5, "nope".parse().unwrap());

        let err = parse_upload_checksum(&headers, None).unwrap_err();

        assert_eq!(err.code().as_str(), "InvalidDigest");
    }

    #[test]
    fn headers_enable_checksum() {
        let mut headers = HeaderMap::new();
        headers.insert(CHECKSUM_MODE, "ENABLED".parse().unwrap());

        assert!(checksum_mode_enabled(&headers));
    }

    #[test]
    fn trait_applies_checksums() {
        let mut hashes = HashMap::new();
        hashes.insert(HASH_CRC32.to_string(), vec![0xcb, 0xf4, 0x39, 0x26]);

        let checksums = encode_checksums(
            &hashes,
            ChecksumSelection::Requested(Some(ChecksumAlgorithm::Crc32)),
            ChecksumType::from_static(ChecksumType::FULL_OBJECT),
            None,
        );

        let mut output = PutObjectOutput::default();
        output.apply_checksums(checksums);

        assert_eq!(output.checksum_crc32.as_deref(), Some("y/Q5Jg=="));
        assert_eq!(
            output.checksum_type.as_ref().map(|value| value.as_str()),
            Some(ChecksumType::FULL_OBJECT)
        );
    }

    #[test]
    fn composite_suffix_applied() {
        let mut hashes = HashMap::new();
        hashes.insert(HASH_CRC32.to_string(), vec![0xcb, 0xf4, 0x39, 0x26]);

        let composite = encode_checksums(
            &hashes,
            ChecksumSelection::AllStored,
            ChecksumType::from_static(ChecksumType::COMPOSITE),
            Some(3),
        );
        assert_eq!(composite.checksum_crc32.as_deref(), Some("y/Q5Jg==-3"));

        let full_object = encode_checksums(
            &hashes,
            ChecksumSelection::AllStored,
            ChecksumType::from_static(ChecksumType::FULL_OBJECT),
            Some(3),
        );
        assert_eq!(full_object.checksum_crc32.as_deref(), Some("y/Q5Jg=="));

        let no_count = encode_checksums(
            &hashes,
            ChecksumSelection::AllStored,
            ChecksumType::from_static(ChecksumType::COMPOSITE),
            None,
        );
        assert_eq!(no_count.checksum_crc32.as_deref(), Some("y/Q5Jg=="));
    }

    #[test]
    fn parses_suffixed_checksum() {
        let mut headers = HeaderMap::new();
        headers.insert(CHECKSUM_TYPE, "COMPOSITE".parse().unwrap());
        headers.insert(CHECKSUM_CRC32, "y/Q5Jg==-2".parse().unwrap());

        let request = parse_upload_checksum(&headers, None).unwrap();

        assert_eq!(request.expected.len(), 1);
        assert_eq!(request.expected[0].digest, vec![0xcb, 0xf4, 0x39, 0x26]);
        assert_eq!(request.composite_part_count, Some(2));
        assert!(validate_part_count(&request, 2).is_ok());
        assert_eq!(
            validate_part_count(&request, 3)
                .unwrap_err()
                .code()
                .as_str(),
            "BadDigest"
        );
    }

    #[test]
    fn accepts_unsuffixed_checksum() {
        let mut headers = HeaderMap::new();
        headers.insert(CHECKSUM_TYPE, "COMPOSITE".parse().unwrap());
        headers.insert(CHECKSUM_CRC32, "y/Q5Jg==".parse().unwrap());

        let request = parse_upload_checksum(&headers, None).unwrap();

        assert_eq!(request.expected[0].digest, vec![0xcb, 0xf4, 0x39, 0x26]);
        assert_eq!(request.composite_part_count, None);
        assert!(validate_part_count(&request, 7).is_ok());
    }

    #[test]
    fn malformed_count_rejected() {
        let mut headers = HeaderMap::new();
        headers.insert(CHECKSUM_TYPE, "COMPOSITE".parse().unwrap());
        headers.insert(CHECKSUM_CRC32, "y/Q5Jg==-x".parse().unwrap());

        let err = parse_upload_checksum(&headers, None).unwrap_err();

        assert_eq!(err.code().as_str(), "InvalidDigest");
    }

    #[test]
    fn invalid_suffix_rejected() {
        let mut headers = HeaderMap::new();
        headers.insert(CHECKSUM_CRC32, "y/Q5Jg==-2".parse().unwrap());

        let err = parse_upload_checksum(&headers, None).unwrap_err();

        assert_eq!(err.code().as_str(), "InvalidRequest");
    }

    #[test]
    fn completion_infers_composite() {
        // Only a composite SHA checksum of a completion names a number of parts, so it needs no
        // type; without a number, for a CRC and for an upload the type stays unnamed.
        let digest = STANDARD.encode([7u8; 32]);
        let with = |name: &'static str, value: String| {
            let mut headers = HeaderMap::new();
            headers.insert(name, value.parse().unwrap());
            headers
        };
        let counted = with(CHECKSUM_SHA256, format!("{digest}-2"));
        let request = parse_completion_checksum(&counted).unwrap();
        assert_eq!(request.expected[0].digest, vec![7u8; 32]);
        assert_eq!(request.checksum_type.as_str(), ChecksumType::COMPOSITE);
        assert!(request.checksum_type_declared);
        assert!(validate_part_count(&request, 2).is_ok());
        assert!(validate_part_count(&request, 3).is_err());

        let plain = parse_completion_checksum(&with(CHECKSUM_SHA256, digest)).unwrap();
        assert_eq!(plain.checksum_type.as_str(), ChecksumType::FULL_OBJECT);
        assert!(!plain.checksum_type_declared);
        let crc = with(CHECKSUM_CRC32, "y/Q5Jg==-2".to_string());
        assert!(parse_completion_checksum(&crc).is_err());
        assert!(parse_upload_checksum(&counted, None).is_err());
    }

    /// The headers a body digest can travel in, with their algorithms.
    const CHECKSUM_HEADERS: [(&str, ChecksumAlgorithm); 6] = [
        (CONTENT_MD5, ChecksumAlgorithm::Md5),
        (CHECKSUM_CRC32, ChecksumAlgorithm::Crc32),
        (CHECKSUM_CRC32C, ChecksumAlgorithm::Crc32c),
        (CHECKSUM_CRC64NVME, ChecksumAlgorithm::Crc64Nvme),
        (CHECKSUM_SHA1, ChecksumAlgorithm::Sha1),
        (CHECKSUM_SHA256, ChecksumAlgorithm::Sha256),
    ];

    fn digest_of(body: &[u8], algorithm: ChecksumAlgorithm) -> Vec<u8> {
        Hasher::new_with_bytes(body).to_map()[algorithm.hash_key()].clone()
    }

    // A repeated checksum header is refused even when its first value is the right digest.
    #[test]
    fn repeated_header_refused() {
        let body = b"delete these objects";
        let mut headers = HeaderMap::new();
        let right = STANDARD.encode(digest_of(body, ChecksumAlgorithm::Crc32));
        headers.append(CHECKSUM_CRC32, right.parse().unwrap());
        headers.append(CHECKSUM_CRC32, "AAAAAA==".parse().unwrap());
        let error = validate_delete_checksum(&headers, body).unwrap_err();
        assert_eq!(error.code().as_str(), "InvalidRequest");
    }

    proptest::proptest! {
        #![proptest_config(crate::tests::seeded(256))]

        // A right digest of the body passes and any other digest of the right length is
        // BadDigest, for every algorithm, Content-MD5 included.
        #[test]
        fn delete_checksum_exact(
            body in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..256),
            choice in 0usize..6,
            at in proptest::prelude::any::<proptest::sample::Index>(),
            mask in 1u8..=u8::MAX,
            wrong in proptest::prelude::any::<bool>(),
        ) {
            let (name, algorithm) = CHECKSUM_HEADERS[choice];
            let mut digest = digest_of(&body, algorithm);
            if wrong {
                let index = at.index(digest.len());
                digest[index] ^= mask;
            }
            let mut headers = HeaderMap::new();
            headers.insert(name, STANDARD.encode(&digest).parse().unwrap());
            let result = validate_delete_checksum(&headers, &body);
            if wrong {
                let error = result.unwrap_err();
                proptest::prop_assert_eq!(error.code().as_str(), "BadDigest");
            } else {
                proptest::prop_assert!(result.is_ok());
            }
        }

        // A repeated checksum header is InvalidRequest, whichever of its two values is right.
        #[test]
        fn repeated_checksum_refused(
            body in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..64),
            choice in 0usize..6,
            right_first in proptest::prelude::any::<bool>(),
        ) {
            let (name, algorithm) = CHECKSUM_HEADERS[choice];
            let right = digest_of(&body, algorithm);
            let mut other = right.clone();
            other[0] ^= 0x01;
            let (first, second) = if right_first { (right, other) } else { (other, right) };
            let mut headers = HeaderMap::new();
            headers.append(name, STANDARD.encode(first).parse().unwrap());
            headers.append(name, STANDARD.encode(second).parse().unwrap());
            let error = validate_delete_checksum(&headers, &body).unwrap_err();
            proptest::prop_assert_eq!(error.code().as_str(), "InvalidRequest");
        }

        // A digest decodes only from the canonical base64 of the algorithm's length: an edited
        // value decodes back to that canonical form or is InvalidRequest or InvalidDigest.
        #[test]
        fn digests_canonical(
            choice in 0usize..6,
            raw in proptest::collection::vec(proptest::prelude::any::<u8>(), 40),
            exact in proptest::prelude::any::<bool>(),
            other in 0usize..40,
            kind in 0u8..5,
            at in proptest::prelude::any::<proptest::sample::Index>(),
            fill in proptest::sample::select(vec!['=', 'A', '/', '+', '-', '_', ' ']),
        ) {
            let algorithm = CHECKSUM_HEADERS[choice].1;
            let length = if exact { algorithm.digest_len() } else { other };
            let digest = raw[..length].to_vec();
            let encoded = STANDARD.encode(&digest);
            match decode_digest(algorithm, &encoded) {
                Ok(decoded) => proptest::prop_assert_eq!(&decoded, &digest),
                Err(error) => {
                    proptest::prop_assert_ne!(length, algorithm.digest_len());
                    proptest::prop_assert_eq!(error.code().as_str(), "InvalidDigest");
                }
            }
            let mut chars: Vec<char> = encoded.chars().collect();
            match kind {
                0 if !chars.is_empty() => {
                    let index = at.index(chars.len());
                    chars[index] = fill;
                }
                1 if !chars.is_empty() => chars.truncate(at.index(chars.len())),
                2 => chars.push(fill),
                3 => chars.retain(|character| *character != '='),
                _ => chars.insert(at.index(chars.len() + 1), fill),
            }
            let edited: String = chars.into_iter().collect();
            match decode_digest(algorithm, &edited) {
                Ok(decoded) => {
                    proptest::prop_assert_eq!(decoded.len(), algorithm.digest_len());
                    proptest::prop_assert_eq!(STANDARD.encode(&decoded), edited);
                }
                Err(error) => {
                    let code = error.code().as_str();
                    proptest::prop_assert!(code == "InvalidRequest" || code == "InvalidDigest");
                }
            }
        }

        // Only the exact upper-case algorithm names are declared; another case or any other
        // name is InvalidRequest, in either algorithm header.
        #[test]
        fn algorithm_names_exact(
            choice in 0usize..5,
            lower in proptest::prelude::any::<u16>(),
            unknown in "[A-Za-z0-9]{0,10}",
            sdk in proptest::prelude::any::<bool>(),
        ) {
            let algorithms = [
                ChecksumAlgorithm::Crc32,
                ChecksumAlgorithm::Crc32c,
                ChecksumAlgorithm::Crc64Nvme,
                ChecksumAlgorithm::Sha1,
                ChecksumAlgorithm::Sha256,
            ];
            let algorithm = algorithms[choice];
            let exact = algorithm.s3_name();
            let name: String = exact
                .chars()
                .enumerate()
                .map(|(index, character)| {
                    if lower & (1 << (index % 16)) != 0 {
                        character.to_ascii_lowercase()
                    } else {
                        character
                    }
                })
                .collect();
            let header = if sdk { SDK_CHECKSUM_ALGORITHM } else { CHECKSUM_ALGORITHM };
            let listed = algorithms.into_iter().find(|candidate| candidate.s3_name() == unknown);
            let cases = [
                (name.as_str(), (name == exact).then_some(algorithm)),
                (unknown.as_str(), listed),
            ];
            for (value, expected) in cases {
                let mut headers = HeaderMap::new();
                headers.insert(header, value.parse().unwrap());
                let result = parse_declared_algorithm(&headers);
                match expected {
                    Some(algorithm) => {
                        proptest::prop_assert_eq!(result.ok(), Some(Some(algorithm)));
                    }
                    None => {
                        let code = result.err().map(|error| error.code().as_str().to_string());
                        proptest::prop_assert_eq!(code.as_deref(), Some("InvalidRequest"));
                    }
                }
            }
        }

        // A trailer carrying only another algorithm than the declared one is refused, and the
        // declared trailer passes only with the right digest.
        #[test]
        fn trailer_algorithm_bound(
            body in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..128),
            declared in 1usize..6,
            other in 1usize..6,
            wrong in proptest::prelude::any::<bool>(),
        ) {
            let mut hasher = Hasher::new();
            hasher.update(&body);
            let hashes = hasher.to_map();
            let (declared_name, declared_algorithm) = CHECKSUM_HEADERS[declared];
            let (other_name, other_algorithm) = CHECKSUM_HEADERS[other];
            let mut trailers = HeaderMap::new();
            let other_digest = STANDARD.encode(digest_of(&body, other_algorithm));
            trailers.insert(other_name, other_digest.parse().unwrap());
            let alone = validate_trailer_headers(declared_algorithm, false, &trailers, &hashes);
            if declared == other {
                proptest::prop_assert!(alone.is_ok());
            } else {
                let error = alone.unwrap_err();
                proptest::prop_assert_eq!(error.code().as_str(), "InvalidRequest");
                let mut digest = digest_of(&body, declared_algorithm);
                if wrong {
                    digest[0] ^= 0x01;
                }
                trailers.insert(declared_name, STANDARD.encode(&digest).parse().unwrap());
                let result =
                    validate_trailer_headers(declared_algorithm, false, &trailers, &hashes);
                if wrong {
                    let error = result.unwrap_err();
                    proptest::prop_assert_eq!(error.code().as_str(), "BadDigest");
                } else {
                    proptest::prop_assert!(result.is_ok());
                }
            }
        }

        // A composite part count is the digits after the last '-': it parses to its value, and
        // an empty or overflowing count is InvalidDigest.
        #[test]
        fn part_counts_bounded(
            digest in "[A-Za-z0-9+/=-]{0,12}",
            count in "[0-9]{0,24}",
            raw in ".{0,24}",
        ) {
            let _ = split_part_count(ChecksumAlgorithm::Crc32, &raw);
            let value = format!("{digest}-{count}");
            let split = split_part_count(ChecksumAlgorithm::Crc32, &value);
            match count.parse::<usize>() {
                Ok(expected) => {
                    let (rest, parsed) = split.unwrap();
                    proptest::prop_assert_eq!(rest, digest.as_str());
                    proptest::prop_assert_eq!(parsed, Some(expected));
                }
                Err(_) => {
                    let error = split.unwrap_err();
                    proptest::prop_assert_eq!(error.code().as_str(), "InvalidDigest");
                }
            }
        }
    }
}
