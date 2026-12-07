//! Serves the S3 bucket encryption configuration: encrypted buckets report `AES256`, and
//! `AES256` enables node-managed encryption with group admin rights.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::ArunaS3Service;
use crate::routes::storage::encryption::{EncryptionRequest, enable_bucket, too_large};
use crate::s3::auth::map_authorize_error;
use crate::s3::error::IntoS3Error;
use aruna_core::bucket_read::GetBucketOperation;
use aruna_core::errors::BlobError;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::placement::policy::document::group_admin_path;
use aruna_core::structs::storage::blob::UserAccess;
use aruna_core::structs::storage::encryption::{BucketKeyError, EncryptionMode};
use aruna_ops_data::replication::plaintext::EncryptionCheckOperation;
use aruna_ops_data::s3::bucket::encryption::EnableError;
use aruna_ops_data::transfer::key_status::KeyStatusOperation;
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use aruna_runner::driver::drive;
use s3s::dto::{
    ServerSideEncryption, ServerSideEncryptionByDefault, ServerSideEncryptionConfiguration,
    ServerSideEncryptionRule,
};
use s3s::{S3Error, S3ErrorCode, S3Result, s3_error};

impl ArunaS3Service {
    pub(super) async fn bucket_encrypted(&self, bucket: &str) -> S3Result<bool> {
        drive(EncryptionCheckOperation::new(bucket, false), &self.state)
            .await
            .map_err(|error| s3_error!(InternalError, "{}", error))
    }

    pub(super) async fn encryption_config(
        &self,
        bucket: &str,
    ) -> S3Result<ServerSideEncryptionConfiguration> {
        drive(GetBucketOperation::new(bucket.to_string()), &self.state)
            .await
            .map_err(IntoS3Error::into_s3_error)?;
        match self.bucket_encrypted(bucket).await? {
            true => Ok(aes_config()),
            false => Err(config_missing()),
        }
    }

    /// Enables `node_managed` for exactly `AES256`; an encrypted bucket keeps its mode.
    pub(super) async fn enable_encryption(
        &self,
        bucket: &str,
        config: &ServerSideEncryptionConfiguration,
        user_access: &UserAccess,
        extras: PolicyRequestExtras,
    ) -> S3Result<()> {
        requested_aes(config)?;
        let info = drive(GetBucketOperation::new(bucket.to_string()), &self.state)
            .await
            .map_err(IntoS3Error::into_s3_error)?;
        let auth = AuthContext {
            user_id: user_access.user_identity,
            realm_id: self.realm_id,
            path_restrictions: user_access.path_restrictions.clone(),
            session: None,
        };
        let path = group_admin_path(self.realm_id, info.group_id);
        drive(
            AuthorizeOperation::new(self.realm_id, &auth, &path, &Permission::WRITE, extras),
            &self.state,
        )
        .await
        .map_err(map_authorize_error)?;
        let operation = KeyStatusOperation::new(bucket.to_string(), self.realm_id, info.group_id);
        let snapshot = drive(operation, &self.state)
            .await
            .map_err(|error| s3_error!(InternalError, "{}", error))?;
        if snapshot.settings.is_encrypted() {
            return Ok(());
        }
        let request = EncryptionRequest {
            mode: EncryptionMode::NodeManaged,
            cipher: None,
            block_keys: None,
            max_unlock_ms: None,
            expected_generation: snapshot.settings.storage_generation,
        };
        let target = (self.realm_id, self.node_id, info.group_id);
        enable_bucket(
            &self.state,
            target,
            auth.user_id,
            bucket,
            &snapshot,
            &request,
            &self.rocrate_limits,
        )
        .await
        .map_err(enable_error)
    }
}

fn aes_config() -> ServerSideEncryptionConfiguration {
    let rule = ServerSideEncryptionRule {
        apply_server_side_encryption_by_default: Some(ServerSideEncryptionByDefault {
            sse_algorithm: ServerSideEncryption::from_static(ServerSideEncryption::AES256),
            kms_master_key_id: None,
        }),
        ..Default::default()
    };
    ServerSideEncryptionConfiguration { rules: vec![rule] }
}

fn config_missing() -> S3Error {
    let mut error = S3Error::with_message(
        S3ErrorCode::ServerSideEncryptionConfigurationNotFoundError,
        "The server side encryption configuration was not found",
    );
    error.set_status_code(http::StatusCode::NOT_FOUND);
    error
}

/// Only one rule with `AES256` and no KMS key or bucket key setting describes Aruna encryption.
fn requested_aes(config: &ServerSideEncryptionConfiguration) -> S3Result<()> {
    let [rule] = config.rules.as_slice() else {
        return Err(s3_error!(
            MalformedXML,
            "Exactly one encryption rule is supported"
        ));
    };
    let Some(default) = rule.apply_server_side_encryption_by_default.as_ref() else {
        return Err(s3_error!(
            MalformedXML,
            "The rule names no default encryption"
        ));
    };
    let aes = default.sse_algorithm.as_str() == ServerSideEncryption::AES256;
    if !aes || default.kms_master_key_id.is_some() || rule.bucket_key_enabled == Some(true) {
        return Err(s3_error!(
            NotImplemented,
            "Only AES256 server-side encryption is supported"
        ));
    }
    Ok(())
}

fn enable_error(error: EnableError) -> S3Error {
    match error {
        EnableError::OpenUploads => s3_error!(
            OperationAborted,
            "Complete or abort the open multipart uploads before enabling encryption"
        ),
        EnableError::TransitionRunning => s3_error!(
            OperationAborted,
            "The bucket's stored copies are still moving to a new encryption; retry later"
        ),
        EnableError::PlainStages => s3_error!(
            OperationAborted,
            "Publish or delete the bucket's plaintext file server stages before enabling encryption"
        ),
        EnableError::RecoveryUnmet => s3_error!(
            InvalidRequest,
            "The bucket key holders do not meet the recovery rule"
        ),
        EnableError::Key(BucketKeyError::StaleGeneration { .. })
        | EnableError::AlreadyEncrypted => {
            s3_error!(
                OperationAborted,
                "The bucket encryption changed during the request"
            )
        }
        EnableError::NotAdmin => s3_error!(AccessDenied, "The caller is no group admin"),
        EnableError::TableBucket => {
            s3_error!(InvalidRequest, "A table bucket cannot be vault locked")
        }
        EnableError::Mapped => s3_error!(
            InvalidRequest,
            "{}",
            aruna_ops_data::s3::imports::MAPPED_REASON
        ),
        EnableError::Blob(BlobError::SizeLimitExceeded { limit }) => {
            s3_error!(InvalidRequest, "{}", too_large(limit))
        }
        other => s3_error!(InternalError, "{}", other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(algorithm: &'static str, kms: Option<&str>) -> ServerSideEncryptionConfiguration {
        ServerSideEncryptionConfiguration {
            rules: vec![ServerSideEncryptionRule {
                apply_server_side_encryption_by_default: Some(ServerSideEncryptionByDefault {
                    sse_algorithm: ServerSideEncryption::from_static(algorithm),
                    kms_master_key_id: kms.map(str::to_string),
                }),
                ..Default::default()
            }],
        }
    }

    #[test]
    fn accepts_only_aes() {
        assert!(requested_aes(&config(ServerSideEncryption::AES256, None)).is_ok());
        assert!(requested_aes(&aes_config()).is_ok());
        let kms = requested_aes(&config(ServerSideEncryption::AWS_KMS, Some("key")));
        assert_eq!(kms.unwrap_err().code(), &S3ErrorCode::NotImplemented);
        let keyed = requested_aes(&config(ServerSideEncryption::AES256, Some("key")));
        assert_eq!(keyed.unwrap_err().code(), &S3ErrorCode::NotImplemented);
        let empty = ServerSideEncryptionConfiguration { rules: Vec::new() };
        assert_eq!(
            requested_aes(&empty).unwrap_err().code(),
            &S3ErrorCode::MalformedXML
        );
    }

    #[test]
    fn plain_bucket_missing() {
        let error = config_missing();
        assert_eq!(
            error.code(),
            &S3ErrorCode::ServerSideEncryptionConfigurationNotFoundError
        );
        assert_eq!(error.status_code(), Some(http::StatusCode::NOT_FOUND));
    }

    #[test]
    fn running_transition_aborts() {
        let error = enable_error(EnableError::TransitionRunning);
        assert_eq!(error.code(), &S3ErrorCode::OperationAborted);
    }

    #[test]
    fn plain_stages_abort() {
        let error = enable_error(EnableError::PlainStages);
        assert_eq!(error.code(), &S3ErrorCode::OperationAborted);
        assert_eq!(error.status_code(), Some(http::StatusCode::CONFLICT));
    }

    #[test]
    fn oversized_object_invalid() {
        let limit = 1u64 << 40;
        let error = enable_error(EnableError::Blob(BlobError::SizeLimitExceeded { limit }));
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert!(error.message().unwrap().contains("1099511627776 byte"));
    }
}
