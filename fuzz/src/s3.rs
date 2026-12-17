//! Requests with security tokens and checksum headers that seed the s3 fuzz targets, in the
//! target input form: a target line, header lines, an empty line and the body.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

/// The seed corpora of the s3 targets, by target name.
pub fn seeds() -> Vec<(&'static str, Vec<Vec<u8>>)> {
    let signature = "0".repeat(64);
    let scope = "20261215/us-east-1/s3/aws4_request";
    let presigned = format!(
        "/bucket/key?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=ASIAFUZZ%2F{}\
         &X-Amz-Security-Token=token&X-Amz-Signature={signature}\n\n",
        scope.replace('/', "%2F")
    );
    let signed = format!(
        "/bucket/key\nauthorization: AWS4-HMAC-SHA256 Credential=KEYFUZZ/{scope}, \
         SignedHeaders=host;x-amz-security-token, Signature={signature}\n\
         x-amz-security-token: token\n\n"
    );
    let legacy =
        "/bucket/key?AWSAccessKeyId=ASIAFUZZ&Signature=abc\nx-amz-security-token: token\n\n";
    // Digests of the empty body: MD5, SHA-256 and CRC32, which is zero.
    let full = "/bucket/key\ncontent-md5: 1B2M2Y8AsgTpgAmY7PhCfg==\n\
                x-amz-checksum-sha256: 47DEQpj8HBSa+/TImW+5JCeuQeRBMjXEAoQAxMs9TJM=\n\
                x-amz-sdk-checksum-algorithm: SHA256\n\n";
    let composite = "/bucket/key\nx-amz-checksum-type: COMPOSITE\n\
                     x-amz-checksum-crc32: AAAAAA==-2\n\nbody";
    vec![
        (
            "s3_query",
            vec![presigned.into_bytes(), signed.into_bytes(), legacy.into()],
        ),
        ("s3_checksum", vec![full.into(), composite.into()]),
    ]
}
