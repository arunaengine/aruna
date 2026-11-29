//! Native SMB and NFS file-sharing settings and staging/TLS validation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::net::SocketAddr;
use std::path::PathBuf;

use super::SettingsEnv;
use super::env::{
    invalid_config_value, optional_nonempty_env, positive_u32_env, positive_u64_env, socket_env,
    toggle_env,
};
use crate::SetupError;

/// Native SMB and NFS file sharing and its local write staging, from the `ARUNA_VFS_*` keys.
/// Both listeners stay off unless their address is set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VfsSettings {
    pub smb_listen_addr: Option<SocketAddr>,
    /// Serves the embedded SMB server over the authenticated REST WebSocket tunnel.
    pub smb_tunnel: bool,
    pub nfs_listen_addr: Option<SocketAddr>,
    pub nfs_certificate: Option<PathBuf>,
    pub nfs_key: Option<PathBuf>,
    /// Serves NFS without TLS for local development, allowed only on a loopback address.
    pub nfs_loopback_cleartext: bool,
    /// Folder of staged writes; `<DATABASE_DIR>/vfs-stage` once a listener is on.
    pub stage_dir: Option<PathBuf>,
    /// Most staged bytes on this node, and per group.
    pub node_stage_bytes: u64,
    pub group_stage_bytes: u64,
    /// How long an acknowledged stage kept outside the namespace stays for recovery.
    pub stage_retention_secs: u64,
    /// How long the reason a handle went stale is kept.
    pub tombstone_retention_secs: u64,
    pub nfs_lease_secs: u64,
    /// Most connections of one peer, and most outstanding operations of one principal, each
    /// across all its connections.
    pub peer_connections: u32,
    pub principal_operations: u32,
}

impl Default for VfsSettings {
    fn default() -> Self {
        Self {
            smb_listen_addr: None,
            smb_tunnel: false,
            nfs_listen_addr: None,
            nfs_certificate: None,
            nfs_key: None,
            nfs_loopback_cleartext: false,
            stage_dir: None,
            node_stage_bytes: 4 << 30,
            group_stage_bytes: 1 << 30,
            stage_retention_secs: 7 * 24 * 60 * 60,
            tombstone_retention_secs: 24 * 60 * 60,
            nfs_lease_secs: 90,
            peer_connections: 16,
            principal_operations: 1_024,
        }
    }
}

impl VfsSettings {
    /// Whether an SMB listener, SMB WebSocket tunnel or NFS listener is on.
    pub fn enabled(&self) -> bool {
        self.smb_listen_addr.is_some() || self.smb_tunnel || self.nfs_listen_addr.is_some()
    }

    /// Checks the values together: every limit is positive, a group fits in the node stage,
    /// and NFS has TLS files unless cleartext is allowed on a loopback address.
    pub fn validate(&self) -> Result<(), SetupError> {
        let limits = [
            ("ARUNA_VFS_NODE_STAGE_BYTES", self.node_stage_bytes),
            ("ARUNA_VFS_GROUP_STAGE_BYTES", self.group_stage_bytes),
            ("ARUNA_VFS_STAGE_RETENTION_SECS", self.stage_retention_secs),
            (
                "ARUNA_VFS_TOMBSTONE_RETENTION_SECS",
                self.tombstone_retention_secs,
            ),
            ("ARUNA_VFS_NFS_LEASE_SECS", self.nfs_lease_secs),
            (
                "ARUNA_VFS_PEER_CONNECTIONS",
                u64::from(self.peer_connections),
            ),
            (
                "ARUNA_VFS_PRINCIPAL_OPERATIONS",
                u64::from(self.principal_operations),
            ),
        ];
        if let Some((key, _)) = limits.into_iter().find(|(_, value)| *value == 0) {
            return Err(invalid_config_value(key, "0", "must be greater than zero"));
        }
        if self.group_stage_bytes > self.node_stage_bytes {
            return Err(invalid_config_value(
                "ARUNA_VFS_GROUP_STAGE_BYTES",
                self.group_stage_bytes.to_string(),
                "must not exceed ARUNA_VFS_NODE_STAGE_BYTES",
            ));
        }
        let cleartext = self.nfs_loopback_cleartext;
        let Some(nfs) = self.nfs_listen_addr else {
            let stray = [
                (
                    "ARUNA_VFS_NFS_CERTIFICATE_PATH",
                    self.nfs_certificate.is_some(),
                ),
                ("ARUNA_VFS_NFS_KEY_PATH", self.nfs_key.is_some()),
                ("ARUNA_VFS_NFS_LOOPBACK_CLEARTEXT", cleartext),
            ];
            return match stray.into_iter().find(|(_, set)| *set) {
                Some((key, _)) => Err(invalid_config_value(
                    key,
                    "set",
                    "needs ARUNA_VFS_NFS_LISTEN_ADDR",
                )),
                None => Ok(()),
            };
        };
        match (&self.nfs_certificate, &self.nfs_key) {
            (Some(_), None) => {
                return Err(SetupError::MissingConfigValue("ARUNA_VFS_NFS_KEY_PATH"));
            }
            (None, Some(_)) => {
                return Err(SetupError::MissingConfigValue(
                    "ARUNA_VFS_NFS_CERTIFICATE_PATH",
                ));
            }
            (None, None) if !cleartext => {
                return Err(SetupError::MissingConfigValue(
                    "ARUNA_VFS_NFS_CERTIFICATE_PATH",
                ));
            }
            _ => {}
        }
        if cleartext && !nfs.ip().is_loopback() {
            return Err(invalid_config_value(
                "ARUNA_VFS_NFS_LISTEN_ADDR",
                nfs.to_string(),
                "cleartext NFS is allowed only on a loopback address",
            ));
        }
        Ok(())
    }
}

/// The `ARUNA_VFS_*` keys, checked together; unset keys keep the defaults.
pub(super) fn vfs_env(
    env: &dyn SettingsEnv,
    storage_path: &str,
) -> Result<VfsSettings, SetupError> {
    let defaults = VfsSettings::default();
    let file = |key| Ok::<_, SetupError>(optional_nonempty_env(env, key)?.map(PathBuf::from));
    let mut vfs = VfsSettings {
        smb_listen_addr: socket_env(env, "ARUNA_VFS_SMB_LISTEN_ADDR")?,
        smb_tunnel: toggle_env(env, "ARUNA_VFS_SMB_TUNNEL")?,
        nfs_listen_addr: socket_env(env, "ARUNA_VFS_NFS_LISTEN_ADDR")?,
        nfs_certificate: file("ARUNA_VFS_NFS_CERTIFICATE_PATH")?,
        nfs_key: file("ARUNA_VFS_NFS_KEY_PATH")?,
        nfs_loopback_cleartext: toggle_env(env, "ARUNA_VFS_NFS_LOOPBACK_CLEARTEXT")?,
        stage_dir: file("ARUNA_VFS_STAGE_DIR")?,
        node_stage_bytes: positive_u64_env(
            env,
            "ARUNA_VFS_NODE_STAGE_BYTES",
            defaults.node_stage_bytes,
        )?,
        group_stage_bytes: positive_u64_env(
            env,
            "ARUNA_VFS_GROUP_STAGE_BYTES",
            defaults.group_stage_bytes,
        )?,
        stage_retention_secs: positive_u64_env(
            env,
            "ARUNA_VFS_STAGE_RETENTION_SECS",
            defaults.stage_retention_secs,
        )?,
        tombstone_retention_secs: positive_u64_env(
            env,
            "ARUNA_VFS_TOMBSTONE_RETENTION_SECS",
            defaults.tombstone_retention_secs,
        )?,
        nfs_lease_secs: positive_u64_env(env, "ARUNA_VFS_NFS_LEASE_SECS", defaults.nfs_lease_secs)?,
        peer_connections: positive_u32_env(
            env,
            "ARUNA_VFS_PEER_CONNECTIONS",
            defaults.peer_connections,
        )?,
        principal_operations: positive_u32_env(
            env,
            "ARUNA_VFS_PRINCIPAL_OPERATIONS",
            defaults.principal_operations,
        )?,
    };
    if vfs.enabled() && vfs.stage_dir.is_none() {
        vfs.stage_dir = Some(PathBuf::from(format!("{storage_path}/vfs-stage")));
    }
    vfs.validate()?;
    Ok(vfs)
}
