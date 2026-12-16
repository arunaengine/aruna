//! Maps NFSv4.1 operations and status codes to the bounded labels of the NFS metrics.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::metrics::{NfsMetrics, StatusClass};

use crate::compound::OpResult;
use crate::types::{NfsOp4, NfsStat4};

/// Counts one operation of a COMPOUND, and a CREATE_SESSION also as a created or refused
/// session.
pub(crate) fn record_operation(metrics: &NfsMetrics, operation: NfsOp4, status: StatusClass) {
    metrics.record_operation(operation_label(operation), status);
    if operation == NfsOp4::CreateSession {
        metrics.record_session(status == StatusClass::Success);
    }
}

pub(crate) fn result_class(result: &OpResult) -> StatusClass {
    match result {
        Ok(()) => StatusClass::Success,
        Err(error) => status_class(error.status),
    }
}

/// DELAY asks the client to try again: the principal has no work slot, or a step such as the
/// publication of a closed file is still pending. RETRY_UNCACHED_REP answers a repeated request
/// whose reply was not cached; the request itself was valid.
fn status_class(status: NfsStat4) -> StatusClass {
    match status {
        NfsStat4::Ok => StatusClass::Success,
        NfsStat4::Access
        | NfsStat4::NotOwner
        | NfsStat4::WrongSecurity
        | NfsStat4::WrongCredential => StatusClass::AccessDenied,
        NfsStat4::ServerFault | NfsStat4::Io | NfsStat4::NoSpace | NfsStat4::Resource => {
            StatusClass::ServerError
        }
        NfsStat4::Delay | NfsStat4::RetryUncached => StatusClass::RetryLater,
        _ => StatusClass::ClientError,
    }
}

/// The RFC 8881 operation name without its `OP_` prefix, in lower case.
fn operation_label(operation: NfsOp4) -> &'static str {
    match operation {
        NfsOp4::Access => "access",
        NfsOp4::Close => "close",
        NfsOp4::Commit => "commit",
        NfsOp4::Create => "create",
        NfsOp4::Delegpurge => "delegpurge",
        NfsOp4::Delegreturn => "delegreturn",
        NfsOp4::Getattr => "getattr",
        NfsOp4::Getfh => "getfh",
        NfsOp4::Link => "link",
        NfsOp4::Lock => "lock",
        NfsOp4::Lockt => "lockt",
        NfsOp4::Locku => "locku",
        NfsOp4::Lookup => "lookup",
        NfsOp4::Lookupp => "lookupp",
        NfsOp4::Nverify => "nverify",
        NfsOp4::Open => "open",
        NfsOp4::Openattr => "openattr",
        NfsOp4::OpenConfirm => "open_confirm",
        NfsOp4::OpenDowngrade => "open_downgrade",
        NfsOp4::Putfh => "putfh",
        NfsOp4::Putpubfh => "putpubfh",
        NfsOp4::Putrootfh => "putrootfh",
        NfsOp4::Read => "read",
        NfsOp4::Readdir => "readdir",
        NfsOp4::Readlink => "readlink",
        NfsOp4::Remove => "remove",
        NfsOp4::Rename => "rename",
        NfsOp4::Renew => "renew",
        NfsOp4::Restorefh => "restorefh",
        NfsOp4::Savefh => "savefh",
        NfsOp4::Secinfo => "secinfo",
        NfsOp4::Setattr => "setattr",
        NfsOp4::Setclientid => "setclientid",
        NfsOp4::SetclientidConfirm => "setclientid_confirm",
        NfsOp4::Verify => "verify",
        NfsOp4::Write => "write",
        NfsOp4::ReleaseLockowner => "release_lockowner",
        NfsOp4::BackchannelCtl => "backchannel_ctl",
        NfsOp4::BindConnection => "bind_conn_to_session",
        NfsOp4::ExchangeId => "exchange_id",
        NfsOp4::CreateSession => "create_session",
        NfsOp4::DestroySession => "destroy_session",
        NfsOp4::FreeStateid => "free_stateid",
        NfsOp4::GetDirDelegation => "get_dir_delegation",
        NfsOp4::Getdeviceinfo => "getdeviceinfo",
        NfsOp4::Getdevicelist => "getdevicelist",
        NfsOp4::Layoutcommit => "layoutcommit",
        NfsOp4::Layoutget => "layoutget",
        NfsOp4::Layoutreturn => "layoutreturn",
        NfsOp4::SecinfoNoName => "secinfo_no_name",
        NfsOp4::Sequence => "sequence",
        NfsOp4::SetSsv => "set_ssv",
        NfsOp4::TestStateid => "test_stateid",
        NfsOp4::WantDelegation => "want_delegation",
        NfsOp4::DestroyClientid => "destroy_clientid",
        NfsOp4::ReclaimComplete => "reclaim_complete",
        NfsOp4::Illegal => "illegal",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::metrics::NodeMetrics;
    use std::time::Duration;

    fn has_line(body: &str, line: &str) -> bool {
        body.lines().any(|row| row == line)
    }

    #[test]
    fn status_classes() {
        assert_eq!(result_class(&Ok(())), StatusClass::Success);
        let class = |status: NfsStat4| result_class(&Err(status.into()));
        assert_eq!(class(NfsStat4::Access), StatusClass::AccessDenied);
        assert_eq!(class(NfsStat4::Delay), StatusClass::RetryLater);
        assert_eq!(class(NfsStat4::ServerFault), StatusClass::ServerError);
        assert_eq!(class(NfsStat4::NoEntry), StatusClass::ClientError);
        assert_eq!(
            operation_label(NfsOp4::BindConnection),
            "bind_conn_to_session"
        );
    }

    // Durations are passed in, so the sum is a fixed number.
    #[test]
    fn compounds_and_connections() {
        let node = NodeMetrics::new();
        let metrics = NfsMetrics::default();
        metrics.register(&node);
        metrics.record_compound(Duration::from_millis(250));
        metrics.record_compound(Duration::from_millis(500));
        record_operation(&metrics, NfsOp4::CreateSession, StatusClass::ClientError);
        let slot = metrics.open_connection();

        let body = node.render();
        for line in [
            "aruna_nfs_compound_duration_seconds_sum 0.75",
            "aruna_nfs_compound_duration_seconds_count 2",
            "aruna_nfs_compound_duration_seconds_bucket{le=\"0.25\"} 1",
            "aruna_nfs_operations_total{operation=\"create_session\",status=\"client_error\"} 1",
            "aruna_nfs_sessions_total{outcome=\"refused\"} 1",
            "aruna_nfs_connections 1",
        ] {
            assert!(has_line(&body, line), "missing {line} in {body}");
        }
        drop(slot);
        assert!(has_line(&node.render(), "aruna_nfs_connections 0"));
    }
}
